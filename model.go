// Package pabal provides a collaborative real-time chat backend backed by
// Rhiza for replicated SQL/real-time pub-sub, daramjwee for stream-through
// pod-local caching with cross-pod peer reuse, and a pluggable BlobStore for
// immutable cold segment archiving and attachments.
//
// Authentication, authorization, and gateway enforcement are explicitly out of
// scope and delegated to an external authz/gateway layer via Authorizer.
package pabal

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"strings"
	"unicode/utf8"
)

const (
	MaxBodyBytes                    int   = 4000
	MaxAttachmentBytes              int64 = 10 << 20  // 10 MiB
	DefaultRoomAttachmentQuotaBytes int64 = 500 << 20 // 500 MiB
	InviteTokenBytes                int   = 32
	DefaultEventPageLimit           int   = 200
)

var (
	ErrNotFound        = errors.New("chat resource not found")
	ErrForbidden       = errors.New("chat access forbidden")
	ErrConflict        = errors.New("chat state conflict")
	ErrInvalidInput    = errors.New("invalid chat input")
	ErrQuotaExceeded   = errors.New("chat attachment quota exceeded")
	ErrInviteRevoked   = errors.New("chat invite revoked or expired")
	ErrAlreadyDeleted  = errors.New("chat message already deleted")
	ErrMessageArchived = errors.New("chat message is archived and cannot be edited")
	ErrRoomArchived    = errors.New("chat room is archived and read-only")
)

var allowedAttachmentMIMEs = map[string]struct{}{
	"image/png":       {},
	"image/jpeg":      {},
	"image/webp":      {},
	"application/pdf": {},
	"text/plain":      {},
	"audio/mp4":       {},
	"audio/mpeg":      {},
	"audio/wav":       {},
	"audio/ogg":       {},
}

type RoomStatus string

const (
	RoomOpen     RoomStatus = "open"
	RoomClosed   RoomStatus = "closed"
	RoomArchived RoomStatus = "archived"
	RoomDeleted  RoomStatus = "deleted"
)

type RoomScope string

const (
	RoomScopeExternal        RoomScope = "external"
	RoomScopeInternalOpen    RoomScope = "internal_open"
	RoomScopeInternalPrivate RoomScope = "internal_private"
)

// ValidRoomScope reports whether s is a supported chat room scope.
func ValidRoomScope(s RoomScope) bool {
	return s == RoomScopeExternal || s == RoomScopeInternalOpen || s == RoomScopeInternalPrivate
}

// NormalizeRoomScope trims and validates a raw room scope, defaulting empty to external.
func NormalizeRoomScope(raw string) (RoomScope, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return RoomScopeExternal, nil
	}
	s := RoomScope(trimmed)
	if !ValidRoomScope(s) {
		return "", fmt.Errorf("%w: invalid room scope %q", ErrInvalidInput, raw)
	}
	return s, nil
}

// IsInternal reports whether the room is restricted to workspace members.
func (s RoomScope) IsInternal() bool {
	return s == RoomScopeInternalOpen || s == RoomScopeInternalPrivate
}

// AllowsExternalInvites reports whether the room may issue external guest invite links.
func (s RoomScope) AllowsExternalInvites() bool {
	return s == RoomScopeExternal
}

type Visibility string

const (
	VisibilityShared       Visibility = "shared"
	VisibilityPartyPrivate Visibility = "party_private"
)

type ParticipantKind string

const (
	ParticipantMember      ParticipantKind = "member"
	ParticipantGuest       ParticipantKind = "guest"
	ParticipantExternalOrg ParticipantKind = "external_org"
	ParticipantAgent       ParticipantKind = "agent"
)

type ParticipantRole string

const (
	RoleOwner       ParticipantRole = "owner"
	RoleParticipant ParticipantRole = "participant"
)

type NotificationPolicy string

const (
	NotifyAll               NotificationPolicy = "all_messages"
	NotifyMentionsAndShared NotificationPolicy = "mentions_and_shared"
	NotifyDigestOnly        NotificationPolicy = "digest_only"
)

type ExtractedKind string

const (
	ExtractedTodo     ExtractedKind = "todo"
	ExtractedSchedule ExtractedKind = "schedule"
	ExtractedSummary  ExtractedKind = "summary"
	ExtractedAlert    ExtractedKind = "alert"
)

type ExtractedItem struct {
	ID         string        `json:"id"`
	RoomID     string        `json:"room_id"`
	Kind       ExtractedKind `json:"kind"`
	Visibility Visibility    `json:"visibility"`
	PartyID    string        `json:"party_id"`
	Title      string        `json:"title"`
	Body       string        `json:"body,omitempty"`
	DueAt      string        `json:"due_at,omitempty"`
	Status     string        `json:"status"`
	CreatedAt  string        `json:"created_at"`
}

type EventKind string

const (
	KindPost      EventKind = "post"
	KindEdit      EventKind = "edit"
	KindDelete    EventKind = "delete"
	KindAttach    EventKind = "attach"
	KindJoin      EventKind = "join"
	KindRevoke    EventKind = "revoke"
	KindClaim     EventKind = "claim"
	KindReact     EventKind = "react"
	KindPin       EventKind = "pin"
	KindArchive   EventKind = "archive"
	KindUnarchive EventKind = "unarchive"
)

type Room struct {
	ID                   string             `json:"id"`
	WorkspaceID          string             `json:"workspace_id"`
	Title                string             `json:"title"`
	Status               RoomStatus         `json:"status"`
	Scope                RoomScope          `json:"scope"`
	LastSeq              int64              `json:"last_seq"`
	EvictedThroughSeq    int64              `json:"evicted_through_seq,omitempty"`
	SessionEpoch         int64              `json:"session_epoch,omitempty"`
	UnreadCount          int64              `json:"unread_count,omitempty"`
	ParticipantCount     int                `json:"participant_count,omitempty"`
	NotificationPolicy   NotificationPolicy `json:"notification_policy,omitempty"`
	AttachmentBytesTotal int64              `json:"attachment_bytes_total"`
	ArchivedAt           string             `json:"archived_at,omitempty"`
	DeletedAt            string             `json:"deleted_at,omitempty"`
	CreatedBy            string             `json:"created_by"`
	CreatedAt            string             `json:"created_at"`
}

type Invite struct {
	InviteID  string `json:"invite_id"`
	RoomID    string `json:"room_id"`
	ExpiresAt string `json:"expires_at"`
	RevokedAt string `json:"revoked_at,omitempty"`
	CreatedBy string `json:"created_by"`
	CreatedAt string `json:"created_at"`
}

type Participant struct {
	RoomID             string             `json:"room_id"`
	ParticipantID      string             `json:"participant_id"`
	PartyID            string             `json:"party_id"`
	Kind               ParticipantKind    `json:"kind"`
	PrincipalRef       string             `json:"principal_ref,omitempty"`
	DisplayName        string             `json:"display_name"`
	Role               ParticipantRole    `json:"role"`
	NotificationPolicy NotificationPolicy `json:"notification_policy,omitempty"`
	LastReadSeq        int64              `json:"last_read_seq,omitempty"`
	RevokedAt          string             `json:"revoked_at,omitempty"`
	ClaimedAt          string             `json:"claimed_at,omitempty"`
	CreatedAt          string             `json:"created_at"`
}

type ChatEvent struct {
	RoomID          string     `json:"room_id"`
	Seq             int64      `json:"seq"`
	EventID         string     `json:"event_id"`
	MessageID       string     `json:"message_id,omitempty"`
	ParentMessageID string     `json:"parent_message_id,omitempty"`
	ParticipantID   string     `json:"participant_id"`
	Kind            EventKind  `json:"kind"`
	Visibility      Visibility `json:"visibility"`
	PayloadJSON     string     `json:"payload_json"`
	CreatedAt       string     `json:"created_at"`
}

type ReactionCount struct {
	Emoji    string `json:"emoji"`
	Count    int    `json:"count"`
	Selected bool   `json:"selected,omitempty"`
}

type PinnedMessage struct {
	RoomID    string `json:"room_id"`
	MessageID string `json:"message_id"`
	Author    string `json:"author"`
	Body      string `json:"body"`
	PinnedBy  string `json:"pinned_by"`
	CreatedAt string `json:"created_at"`
}

type MessageView struct {
	RoomID            string          `json:"room_id"`
	MessageID         string          `json:"message_id"`
	ParentMessageID   string          `json:"parent_message_id,omitempty"`
	ParentPreview     string          `json:"parent_preview,omitempty"`
	ParticipantID     string          `json:"participant_id"`
	ParticipantName   string          `json:"participant_name,omitempty"`
	ParticipantKind   ParticipantKind `json:"participant_kind,omitempty"`
	Visibility        Visibility      `json:"visibility"`
	Body              string          `json:"body,omitempty"`
	BodyBytes         int             `json:"body_bytes,omitempty"`
	BodyTruncated     bool            `json:"body_truncated,omitempty"`
	AttachmentAssetID string          `json:"attachment_asset_id,omitempty"`
	AttachmentSHA256  string          `json:"attachment_sha256,omitempty"`
	AttachmentName    string          `json:"attachment_name,omitempty"`
	AttachmentMIME    string          `json:"attachment_mime,omitempty"`
	AttachmentSize    int64           `json:"attachment_size,omitempty"`
	Reactions         []ReactionCount `json:"reactions,omitempty"`
	Pinned            bool            `json:"pinned,omitempty"`
	ReadByCount       int             `json:"read_by_count,omitempty"`
	EditedAt          string          `json:"edited_at,omitempty"`
	DeletedAt         string          `json:"deleted_at,omitempty"`
	CreatedSeq        int64           `json:"created_seq,omitempty"`
	LastSeq           int64           `json:"last_seq"`
	CreatedAt         string          `json:"created_at"`
}

type ReactionPayload struct {
	Emoji string `json:"emoji"`
	Added bool   `json:"added"`
}

type PinPayload struct {
	Pinned bool `json:"pinned"`
}

type TextPayload struct {
	Body string `json:"body"`
}

type DeletePayload struct {
	Reason string `json:"reason"`
}

type AttachPayload struct {
	AssetID string `json:"asset_id"`
	SHA256  string `json:"sha256"`
	Name    string `json:"name"`
	MIME    string `json:"mime"`
	Size    int64  `json:"size"`
}

type LifecyclePayload struct {
	InviteID            string `json:"invite_id,omitempty"`
	TargetParticipantID string `json:"target_participant_id,omitempty"`
	ClaimedPrincipal    string `json:"claimed_principal,omitempty"`
}

// SealedSegment records an immutable cold archive segment stored in BlobStore.
type SealedSegment struct {
	RoomID        string `json:"room_id"`
	SegmentID     string `json:"segment_id"`
	SeqStart      int64  `json:"seq_start"`
	SeqEnd        int64  `json:"seq_end"`
	SealedAssetID string `json:"sealed_asset_id"`
	EventCount    int    `json:"event_count"`
	BloomB64      string `json:"bloom_b64,omitempty"`
	CreatedAt     string `json:"created_at"`
}

// ParticipantProfile exposes room-visible participant profile fields without secrets.
type ParticipantProfile struct {
	ParticipantID string          `json:"participant_id"`
	DisplayName   string          `json:"display_name"`
	Kind          ParticipantKind `json:"kind"`
	Role          ParticipantRole `json:"role"`
	PartyID       string          `json:"party_id"`
	PrincipalRef  string          `json:"principal_ref,omitempty"`
	Claimed       bool            `json:"claimed"`
	JoinedAt      string          `json:"joined_at"`
}

// ValidID reports whether an identifier is safe for URL segments and SQL keys.
// Equivalent to ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$ without regexp overhead.
func ValidID(id string) bool {
	n := len(id)
	if n == 0 || n > 128 {
		return false
	}
	c0 := id[0]
	if !((c0 >= 'A' && c0 <= 'Z') || (c0 >= 'a' && c0 <= 'z') || (c0 >= '0' && c0 <= '9')) {
		return false
	}
	for i := 1; i < n; i++ {
		c := id[i]
		if !((c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// ValidateTitle checks room title constraints.
func ValidateTitle(title string) (string, error) {
	trimmed := strings.TrimSpace(title)
	if trimmed == "" || len(trimmed) > 200 || !utf8.ValidString(trimmed) {
		return "", fmt.Errorf("%w: title must be 1..200 UTF-8 bytes", ErrInvalidInput)
	}
	return trimmed, nil
}

// ValidateBody checks message body UTF-8 validity and byte length.
func ValidateBody(body string) (string, error) {
	trimmed := strings.TrimSpace(body)
	if trimmed == "" || len(trimmed) > MaxBodyBytes || !utf8.ValidString(trimmed) {
		return "", fmt.Errorf("%w: body must be 1..%d UTF-8 bytes", ErrInvalidInput, MaxBodyBytes)
	}
	return trimmed, nil
}

// NormalizeMIME strips parameters and validates against the attachment allowlist.
func NormalizeMIME(rawMIME string) (string, error) {
	mediaType, _, err := mime.ParseMediaType(strings.TrimSpace(rawMIME))
	if err != nil {
		return "", fmt.Errorf("%w: invalid MIME type", ErrInvalidInput)
	}
	mediaType = strings.ToLower(mediaType)
	if _, ok := allowedAttachmentMIMEs[mediaType]; !ok {
		return "", fmt.Errorf("%w: unsupported attachment MIME %q", ErrInvalidInput, mediaType)
	}
	return mediaType, nil
}

// ValidateAttachment checks attachment size and MIME allowlist.
func ValidateAttachment(rawMIME string, size int64) (string, error) {
	if size <= 0 || size > MaxAttachmentBytes {
		return "", fmt.Errorf("%w: attachment size must be 1..%d bytes", ErrInvalidInput, MaxAttachmentBytes)
	}
	return NormalizeMIME(rawMIME)
}

// HostPartyID returns the deterministic party ID shared by host workspace members.
func HostPartyID(workspaceID string) string {
	return "party_host_" + workspaceID
}

// NewCSPRNGToken returns a random hex token and its SHA-256 hex digest.
func NewCSPRNGToken() (token string, tokenHash string, err error) {
	buf := make([]byte, InviteTokenBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", "", fmt.Errorf("generate token: %w", err)
	}
	token = hex.EncodeToString(buf)
	return token, HashToken(token), nil
}

// HashToken returns the lowercase hex SHA-256 digest of a bearer/cookie token.
func HashToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

// ValidNotificationPolicy checks whether policy is a supported notification setting.
func ValidNotificationPolicy(policy NotificationPolicy) bool {
	switch policy {
	case NotifyAll, NotifyMentionsAndShared, NotifyDigestOnly:
		return true
	default:
		return false
	}
}

// ShouldNotifyEvent returns whether a live event should trigger an alert for receiver.
func ShouldNotifyEvent(policy NotificationPolicy, ev ChatEvent, receiverParticipantID, receiverDisplayName string) bool {
	if ev.ParticipantID != "" && ev.ParticipantID == receiverParticipantID {
		return false
	}
	if ev.Kind != KindPost && ev.Kind != KindEdit && ev.Kind != KindAttach && ev.Kind != KindJoin {
		return false
	}
	if policy == "" {
		policy = NotifyAll
	}
	switch policy {
	case NotifyDigestOnly:
		return false
	case NotifyAll:
		return true
	case NotifyMentionsAndShared:
		if ev.Kind != KindPost && ev.Kind != KindEdit {
			return false
		}
		var payload TextPayload
		if err := unmarshalJSONFast([]byte(ev.PayloadJSON), &payload); err != nil {
			return false
		}
		lower := strings.ToLower(payload.Body)
		if strings.Contains(lower, "@all") || strings.Contains(lower, "@everyone") {
			return true
		}
		name := strings.TrimSpace(strings.ToLower(receiverDisplayName))
		return name != "" && strings.Contains(lower, "@"+name)
	default:
		return false
	}
}
