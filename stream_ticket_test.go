package pabal

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestStreamTicketIssueRedeemReplayAndExpiry(t *testing.T) {
	srv, _, _ := newTestServer(t)
	srv.ticketSigner.prefix = "https://stream.example.com"
	ctx := context.Background()

	room, _, _, err := srv.Store.CreateRoomWithScope(ctx, "ws1", "Ticket Room", RoomScopeInternalPrivate, "owner", "Owner", nil)
	if err != nil {
		t.Fatalf("CreateRoomWithScope: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant: %v", err)
	}
	ev1, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "first message")
	if err != nil {
		t.Fatalf("PostMessage 1: %v", err)
	}
	if _, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "second message"); err != nil {
		t.Fatalf("PostMessage 2: %v", err)
	}

	h := srv.Handler(true)

	// 1. Non-member on internal_private room cannot issue a stream ticket (403).
	unauthReq := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+room.ID+"/stream-ticket", strings.NewReader(`{}`))
	unauthReq.Header.Set("X-Pabal-Subject", "intruder")
	unauthRec := httptest.NewRecorder()
	h.ServeHTTP(unauthRec, unauthReq)
	if unauthRec.Code != http.StatusForbidden {
		t.Fatalf("non-member stream-ticket got %d, want 403", unauthRec.Code)
	}

	// 2. Authorized member issues ticket bound to last_seen_seq = ev1.Seq.
	issueReq := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+room.ID+"/stream-ticket", strings.NewReader(`{"last_seen_seq":1}`))
	issueReq.Header.Set("X-Pabal-Subject", "owner")
	issueRec := httptest.NewRecorder()
	h.ServeHTTP(issueRec, issueReq)
	if issueRec.Code != http.StatusCreated {
		t.Fatalf("issue stream-ticket got %d: %s", issueRec.Code, issueRec.Body.String())
	}
	var ticketResp StreamTicketResponse
	if err := json.Unmarshal(issueRec.Body.Bytes(), &ticketResp); err != nil {
		t.Fatalf("unmarshal ticketResp: %v", err)
	}
	if ticketResp.Ticket == "" || ticketResp.JTI == "" || !strings.HasPrefix(ticketResp.StreamURL, "https://stream.example.com/api/v1/chats/stream?ticket=") {
		t.Fatalf("unexpected ticket response: %+v", ticketResp)
	}

	// 3. Redeem ticket directly on /api/v1/chats/stream WITHOUT any X-Pabal-Subject header.
	streamCtx, cancel := context.WithCancel(context.Background())
	flushed := make(chan struct{}, 1)
	streamRec := &flushNotifyRecorder{ResponseRecorder: httptest.NewRecorder(), flushed: flushed}
	streamReq := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+ticketResp.Ticket, nil).WithContext(streamCtx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(streamRec, streamReq)
	}()
	<-flushed
	cancel()
	<-done

	if streamRec.Code != http.StatusOK {
		t.Fatalf("stream redeem got %d: %s", streamRec.Code, streamRec.Body.String())
	}
	if !strings.Contains(streamRec.Header().Get("Cache-Control"), "no-store") {
		t.Fatalf("expected no-store in SSE Cache-Control, got %q", streamRec.Header().Get("Cache-Control"))
	}
	if streamRec.Header().Get("Referrer-Policy") != "no-referrer" {
		t.Fatalf("expected Referrer-Policy=no-referrer, got %q", streamRec.Header().Get("Referrer-Policy"))
	}
	body := streamRec.Body.String()
	if strings.Contains(body, "first message") {
		t.Fatalf("expected seq <= %d to be skipped, got %q", ev1.Seq, body)
	}
	if !strings.Contains(body, "second message") {
		t.Fatalf("expected second message in SSE stream, got %q", body)
	}

	// 4. Replaying the same single-use ticket must return 401 Unauthorized.
	replayReq := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+ticketResp.Ticket, nil)
	replayRec := httptest.NewRecorder()
	h.ServeHTTP(replayRec, replayReq)
	if replayRec.Code != http.StatusUnauthorized {
		t.Fatalf("replayed ticket got %d, want 401", replayRec.Code)
	}

	// 5. Tampered ticket must return 401 Unauthorized.
	tampered := ticketResp.Ticket[:len(ticketResp.Ticket)-2] + "AA"
	tamperReq := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+tampered, nil)
	tamperRec := httptest.NewRecorder()
	h.ServeHTTP(tamperRec, tamperReq)
	if tamperRec.Code != http.StatusUnauthorized {
		t.Fatalf("tampered ticket got %d, want 401", tamperRec.Code)
	}

	// 6. Expired ticket must return 401 Unauthorized.
	now := time.Now().UTC()
	srv.ticketSigner.nowFn = func() time.Time { return now.Add(-10 * time.Minute) }
	oldTicket, err := srv.ticketSigner.issue("ws1", room.ID, owner.ParticipantID, owner.ClaimedAt, false, 0)
	if err != nil {
		t.Fatalf("issue old ticket: %v", err)
	}
	srv.ticketSigner.nowFn = func() time.Time { return now }
	expReq := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+oldTicket.Ticket, nil)
	expRec := httptest.NewRecorder()
	h.ServeHTTP(expRec, expReq)
	if expRec.Code != http.StatusUnauthorized {
		t.Fatalf("expired ticket got %d, want 401", expRec.Code)
	}
}

func TestStreamTicketGuestRevocationAndRoomDelete(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ctx := context.Background()
	h := srv.Handler(true)

	room, _, invTok, err := srv.Store.CreateRoom(ctx, "ws1", "Guest Ticket Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	_, guestPart, guestTok, _, err := srv.Store.JoinGuest(ctx, invTok, "Guest1")
	if err != nil {
		t.Fatalf("JoinGuest: %v", err)
	}

	// Guest issues stream ticket.
	issueReq := httptest.NewRequest(http.MethodPost, "/api/v1/chats/guest/"+room.ID+"/stream-ticket", nil)
	issueReq.Header.Set(GuestTokenHeader, guestTok)
	issueRec := httptest.NewRecorder()
	h.ServeHTTP(issueRec, issueReq)
	if issueRec.Code != http.StatusCreated {
		t.Fatalf("guest issue stream-ticket got %d: %s", issueRec.Code, issueRec.Body.String())
	}
	var guestTicket StreamTicketResponse
	if err := json.Unmarshal(issueRec.Body.Bytes(), &guestTicket); err != nil {
		t.Fatalf("unmarshal guestTicket: %v", err)
	}

	// Owner revokes guest BEFORE guest redeems ticket -> redemption must fail with 403.
	if _, err := srv.Store.RevokeInviteOrParticipant(ctx, "ws1", room.ID, "rev-tkt", "", guestPart.ParticipantID, false, "owner"); err != nil {
		t.Fatalf("RevokeInviteOrParticipant: %v", err)
	}
	redeemReq := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+guestTicket.Ticket, nil)
	redeemRec := httptest.NewRecorder()
	h.ServeHTTP(redeemRec, redeemReq)
	if redeemRec.Code != http.StatusForbidden {
		t.Fatalf("revoked guest ticket redeem got %d, want 403", redeemRec.Code)
	}

	// Pre-claim guest ticket must be rejected (403) after ClaimGuestParticipant rotates token.
	_, _, guestTok2, _, err := srv.Store.JoinGuest(ctx, invTok, "Guest2")
	if err != nil {
		t.Fatalf("JoinGuest 2: %v", err)
	}
	preClaimReq := httptest.NewRequest(http.MethodPost, "/api/v1/chats/guest/"+room.ID+"/stream-ticket", nil)
	preClaimReq.Header.Set(GuestTokenHeader, guestTok2)
	preClaimRec := httptest.NewRecorder()
	h.ServeHTTP(preClaimRec, preClaimReq)
	if preClaimRec.Code != http.StatusCreated {
		t.Fatalf("pre-claim issue got %d", preClaimRec.Code)
	}
	var preClaimTicket StreamTicketResponse
	_ = json.Unmarshal(preClaimRec.Body.Bytes(), &preClaimTicket)

	if _, _, err := srv.Store.ClaimGuestParticipant(ctx, room.ID, guestTok2, "claimed_user_1", "Claimed"); err != nil {
		t.Fatalf("ClaimGuestParticipant: %v", err)
	}
	postClaimRedeem := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+preClaimTicket.Ticket, nil)
	postClaimRec := httptest.NewRecorder()
	h.ServeHTTP(postClaimRec, postClaimRedeem)
	if postClaimRec.Code != http.StatusForbidden {
		t.Fatalf("pre-claim ticket after claim got %d, want 403", postClaimRec.Code)
	}

	// Owner issues ticket, then soft-deletes room BEFORE redemption -> must fail with 404.
	ownerIssue := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+room.ID+"/stream-ticket", nil)
	ownerIssue.Header.Set("X-Pabal-Subject", "owner")
	ownerRec := httptest.NewRecorder()
	h.ServeHTTP(ownerRec, ownerIssue)
	if ownerRec.Code != http.StatusCreated {
		t.Fatalf("owner issue stream-ticket got %d", ownerRec.Code)
	}
	var ownerTicket StreamTicketResponse
	_ = json.Unmarshal(ownerRec.Body.Bytes(), &ownerTicket)

	if _, err := srv.Store.SoftDeleteRoom(ctx, "ws1", room.ID, "owner"); err != nil {
		t.Fatalf("SoftDeleteRoom: %v", err)
	}
	delReq := httptest.NewRequest(http.MethodGet, StreamTicketPath+"?ticket="+ownerTicket.Ticket, nil)
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusNotFound {
		t.Fatalf("deleted room ticket redeem got %d, want 404", delRec.Code)
	}
}
