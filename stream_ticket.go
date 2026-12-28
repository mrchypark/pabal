package pabal

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
)

const (
	DefaultStreamTicketTTL = 45 * time.Second
	MinStreamTicketTTL     = 5 * time.Second
	MaxStreamTicketTTL     = 5 * time.Minute
	StreamTicketPath       = "/api/v1/chats/stream"
)

var (
	ErrInvalidStreamTicket = errors.New("invalid or expired stream ticket")
	ErrStreamTicketUsed    = errors.New("stream ticket already consumed")
)

type streamTicketClaims struct {
	JTI           string `json:"jti"`
	WorkspaceID   string `json:"ws"`
	RoomID        string `json:"rm"`
	ParticipantID string `json:"pid"`
	ClaimedAt     string `json:"clm,omitempty"`
	SharedOnly    bool   `json:"so,omitempty"`
	LastSeenSeq   int64  `json:"seq,omitempty"`
	IssuedAt      int64  `json:"iat"`
	ExpiresAt     int64  `json:"exp"`
}

// StreamTicketResponse is returned by POST .../stream-ticket.
type StreamTicketResponse struct {
	Ticket    string `json:"ticket"`
	JTI       string `json:"jti"`
	ExpiresAt string `json:"expires_at"`
	ExpiresIn int    `json:"expires_in"`
	StreamURL string `json:"stream_url"`
}

type streamTicketSigner struct {
	secret []byte
	ttl    time.Duration
	prefix string
	nowFn  func() time.Time
}

func newStreamTicketSigner(secret string, ttl time.Duration, streamURLPrefix string) (*streamTicketSigner, error) {
	key := []byte(strings.TrimSpace(secret))
	if len(key) == 0 {
		key = make([]byte, 32)
		if _, err := rand.Read(key); err != nil {
			return nil, fmt.Errorf("generate stream ticket secret: %w", err)
		}
	} else if len(key) < 16 {
		return nil, fmt.Errorf("%w: stream ticket secret must be at least 16 bytes", ErrInvalidInput)
	}
	if ttl <= 0 {
		ttl = DefaultStreamTicketTTL
	} else if ttl < MinStreamTicketTTL {
		ttl = MinStreamTicketTTL
	} else if ttl > MaxStreamTicketTTL {
		ttl = MaxStreamTicketTTL
	}
	prefix := strings.TrimRight(strings.TrimSpace(streamURLPrefix), "/")
	return &streamTicketSigner{
		secret: key,
		ttl:    ttl,
		prefix: prefix,
		nowFn:  func() time.Time { return time.Now().UTC() },
	}, nil
}

func (s *streamTicketSigner) signMAC(encodedPayload string) []byte {
	mac := hmac.New(sha256.New, s.secret)
	_, _ = mac.Write([]byte("pabal:stkt:v1:"))
	_, _ = mac.Write([]byte(encodedPayload))
	return mac.Sum(nil)
}

func (s *streamTicketSigner) issue(workspaceID, roomID, participantID, claimedAt string, sharedOnly bool, lastSeenSeq int64) (StreamTicketResponse, error) {
	if !ValidID(workspaceID) || !ValidID(roomID) || !ValidID(participantID) || lastSeenSeq < 0 {
		return StreamTicketResponse{}, ErrInvalidInput
	}
	jti, err := newRandomID("stkt")
	if err != nil {
		return StreamTicketResponse{}, err
	}
	now := s.nowFn().UTC()
	exp := now.Add(s.ttl)
	claims := streamTicketClaims{
		JTI:           jti,
		WorkspaceID:   workspaceID,
		RoomID:        roomID,
		ParticipantID: participantID,
		ClaimedAt:     claimedAt,
		SharedOnly:    sharedOnly,
		LastSeenSeq:   lastSeenSeq,
		IssuedAt:      now.Unix(),
		ExpiresAt:     exp.Unix(),
	}
	raw, err := marshalJSONFast(claims)
	if err != nil {
		return StreamTicketResponse{}, err
	}
	encPayload := base64.RawURLEncoding.EncodeToString(raw)
	sig := base64.RawURLEncoding.EncodeToString(s.signMAC(encPayload))
	token := encPayload + "." + sig
	streamURL := s.prefix + StreamTicketPath + "?ticket=" + url.QueryEscape(token)
	return StreamTicketResponse{
		Ticket:    token,
		JTI:       jti,
		ExpiresAt: exp.Format(time.RFC3339),
		ExpiresIn: int(s.ttl.Seconds()),
		StreamURL: streamURL,
	}, nil
}

func (s *streamTicketSigner) verify(token string) (streamTicketClaims, error) {
	token = strings.TrimSpace(token)
	encPayload, encSig, ok := strings.Cut(token, ".")
	if !ok || encPayload == "" || encSig == "" || strings.Contains(encSig, ".") {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(encSig)
	if err != nil || len(gotSig) != sha256.Size {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	wantSig := s.signMAC(encPayload)
	if subtle.ConstantTimeCompare(gotSig, wantSig) != 1 {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	raw, err := base64.RawURLEncoding.DecodeString(encPayload)
	if err != nil {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	var claims streamTicketClaims
	if err := unmarshalJSONFast(raw, &claims); err != nil {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	if !ValidID(claims.JTI) || !ValidID(claims.WorkspaceID) || !ValidID(claims.RoomID) || !ValidID(claims.ParticipantID) || claims.LastSeenSeq < 0 {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	nowUnix := s.nowFn().UTC().Unix()
	if claims.ExpiresAt <= nowUnix || claims.IssuedAt > nowUnix+60 {
		return streamTicketClaims{}, ErrInvalidStreamTicket
	}
	return claims, nil
}

// ConsumeStreamTicket atomically marks a stream ticket JTI as consumed in Rhiza
// so a signed ticket can only be redeemed once across all replicas.
func (s *Store) ConsumeStreamTicket(ctx context.Context, claims streamTicketClaims) error {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil {
		return errors.New("store unavailable")
	}
	now := time.Now().UTC()
	nowStr := now.Format(fixedUTCTimeFormat)
	expStr := time.Unix(claims.ExpiresAt, 0).UTC().Format(fixedUTCTimeFormat)
	pruneBefore := now.Add(-2 * time.Minute).Format(fixedUTCTimeFormat)
	res, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("stkt", claims.JTI),
		Statements: []rhiza.SQLStatement{
			{
				SQL:                  `INSERT INTO pabal_chat_stream_tickets(jti, room_id, participant_id, expires_at, consumed_at) SELECT ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM pabal_chat_stream_tickets WHERE jti = ?)`,
				Args:                 []any{claims.JTI, claims.RoomID, claims.ParticipantID, expStr, nowStr, claims.JTI},
				ExpectedRowsAffected: int64Ptr(1),
			},
			{
				SQL:  `DELETE FROM pabal_chat_stream_tickets WHERE expires_at < ?`,
				Args: []any{pruneBefore},
			},
		},
	})
	if err != nil {
		return fmt.Errorf("consume stream ticket: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		if res.ErrorCode == rhiza.MutationErrorCodePreconditionFailed {
			return ErrStreamTicketUsed
		}
		return fmt.Errorf("consume stream ticket rejected (%s)", res.ErrorCode)
	}
	return nil
}

// GetActiveParticipant loads a non-revoked participant in roomID for stream ticket redemption.
func (s *Store) GetActiveParticipant(ctx context.Context, roomID, participantID string) (Participant, error) {
	if !ValidID(roomID) || !ValidID(participantID) {
		return Participant{}, ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT room_id, participant_id, party_id, kind, principal_ref, display_name, role, notification_policy, last_read_seq, revoked_at, claimed_at, created_at FROM pabal_chat_participants WHERE room_id = ? AND participant_id = ? AND revoked_at = '' LIMIT 1`,
		Args:        []any{roomID, participantID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Participant{}, err
	}
	if len(res.Rows) == 0 {
		return Participant{}, ErrForbidden
	}
	return scanParticipantRow(res.Rows[0])
}
