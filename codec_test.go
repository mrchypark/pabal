package pabal

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"unicode/utf8"

	kgzip "github.com/klauspost/compress/gzip"
)

func TestHTTPZstdAndGzipCompressionAndRequestDecompression(t *testing.T) {
	srv, _, _ := newTestServer(t)
	h := srv.Handler(true)

	// Create room
	createBody, _ := json.Marshal(map[string]any{"title": "Compressed Room", "scope": "internal_open"})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats", bytes.NewReader(createBody))
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("create room: %d %s", rec.Code, rec.Body.String())
	}
	var created struct {
		Room Room `json:"room"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &created)
	roomID := created.Room.ID

	// Post a large message using zstd-compressed request body
	largeBody := strings.Repeat("안녕하세요 대용량 채팅 텍스트 본문 테스트입니다. ", 50)
	postRaw, _ := json.Marshal(map[string]any{"op": "post", "body": largeBody})
	postZstd := compressZstdFast(postRaw)
	req = httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/messages", bytes.NewReader(postZstd))
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "zstd")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("zstd post failed: %d %s", rec.Code, rec.Body.String())
	}

	// Post a second large message using gzip-compressed request body
	postGzip, err := compressGzipFast(postRaw)
	if err != nil {
		t.Fatalf("compressGzipFast: %v", err)
	}
	req = httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/messages", bytes.NewReader(postGzip))
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("gzip post failed: %d %s", rec.Code, rec.Body.String())
	}

	// Fetch events with Accept-Encoding: zstd
	eventsPath := "/api/v1/workspaces/ws1/chats/" + roomID + "/events"
	req = httptest.NewRequest(http.MethodGet, eventsPath, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Accept-Encoding", "zstd, gzip")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("get events zstd: %d", rec.Code)
	}
	if got := rec.Header().Get("Content-Encoding"); got != "zstd" {
		t.Fatalf("Content-Encoding=%q, want zstd", got)
	}
	etag := rec.Header().Get("ETag")
	if etag == "" {
		t.Fatal("expected ETag header")
	}
	zstdLen := rec.Body.Len()
	decoded, err := decompressZstd(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decompressZstd: %v", err)
	}
	if zstdLen >= len(decoded)/5 {
		t.Fatalf("expected strong zstd compression: compressed=%d raw=%d", zstdLen, len(decoded))
	}
	var parsed struct {
		Events   []ChatEvent   `json:"events"`
		Messages []MessageView `json:"messages"`
		LastSeq  int64         `json:"last_seq"`
	}
	if err := json.Unmarshal(decoded, &parsed); err != nil {
		t.Fatalf("unmarshal decoded zstd response: %v", err)
	}
	if len(parsed.Events) != 2 || len(parsed.Messages) != 2 || parsed.LastSeq != 2 {
		t.Fatalf("unexpected events=%d messages=%d lastSeq=%d", len(parsed.Events), len(parsed.Messages), parsed.LastSeq)
	}

	// If-None-Match should return 304 Not Modified with 0 bytes
	req = httptest.NewRequest(http.MethodGet, eventsPath, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("If-None-Match", etag)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusNotModified || rec.Body.Len() != 0 {
		t.Fatalf("expected 304 with 0 bytes, got %d len=%d", rec.Code, rec.Body.Len())
	}

	// Fetch events with Accept-Encoding: gzip
	req = httptest.NewRequest(http.MethodGet, eventsPath, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Accept-Encoding", "gzip")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("gzip response: code=%d enc=%q", rec.Code, rec.Header().Get("Content-Encoding"))
	}
	gr, err := kgzip.NewReader(rec.Body)
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	gzDecoded, err := io.ReadAll(gr)
	_ = gr.Close()
	if err != nil || !bytes.Equal(gzDecoded, decoded) {
		t.Fatalf("gzip decoded mismatch: err=%v", err)
	}

	// Fetch with view=messages should omit events
	req = httptest.NewRequest(http.MethodGet, eventsPath+"?view=messages", nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("view=messages: %d", rec.Code)
	}
	var msgOnly map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &msgOnly)
	if _, hasEvents := msgOnly["events"]; hasEvents {
		t.Fatal("view=messages must not include events")
	}
	if _, hasMsgs := msgOnly["messages"]; !hasMsgs {
		t.Fatal("view=messages must include messages")
	}

	// Posting a new message must invalidate ETag/response cache immediately
	req = httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/messages", bytes.NewReader(postRaw))
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Content-Type", "application/json")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("3rd post: %d", rec.Code)
	}
	req = httptest.NewRequest(http.MethodGet, eventsPath, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("If-None-Match", etag)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 after new post, got %d", rec.Code)
	}
	var updated struct {
		LastSeq int64 `json:"last_seq"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &updated)
	if updated.LastSeq != 3 {
		t.Fatalf("expected last_seq=3 after cache invalidation, got %d", updated.LastSeq)
	}
}

func TestLegacyUncompressedAndZstdColdSegments(t *testing.T) {
	ev := ChatEvent{
		RoomID:        "room_1",
		Seq:           1,
		EventID:       "cevt_1",
		MessageID:     "msg_1",
		ParticipantID: "part_1",
		Kind:          KindPost,
		Visibility:    VisibilityShared,
		PayloadJSON:   `{"body":"hello legacy and zstd"}`,
		CreatedAt:     "2026-01-01T00:00:00Z",
	}
	line, _ := json.Marshal(ev)
	rawNDJSON := append(line, '\n')

	// Legacy plain NDJSON still parses
	gotLegacy, err := parseNDJSONEvents(rawNDJSON)
	if err != nil || len(gotLegacy) != 1 || gotLegacy[0].MessageID != "msg_1" {
		t.Fatalf("legacy parse failed: %+v err=%v", gotLegacy, err)
	}

	// Zstd-compressed NDJSON auto-detects and parses
	zstdNDJSON := compressZstdArchive(rawNDJSON)
	if !isZstd(zstdNDJSON) {
		t.Fatal("expected zstd magic header")
	}
	gotZstd, err := parseNDJSONEvents(zstdNDJSON)
	if err != nil || len(gotZstd) != 1 || gotZstd[0].MessageID != "msg_1" {
		t.Fatalf("zstd parse failed: %+v err=%v", gotZstd, err)
	}

	// Corrupt zstd payload must return an error (never silently cache empty)
	corruptZstd := append([]byte(nil), zstdMagic...)
	corruptZstd = append(corruptZstd, 0xFF, 0xFF, 0x00, 0x01)
	if _, err := parseNDJSONEvents(corruptZstd); err == nil {
		t.Fatal("expected error on corrupt zstd segment")
	}
}

func TestSSEStreamZstdCompression(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "SSE Zstd Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	_, _ = srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, strings.Repeat("streamed payload ", 30))

	h := srv.Handler(true)
	reqCtx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/stream", nil).WithContext(reqCtx)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Accept-Encoding", "zstd")

	flushed := make(chan struct{}, 1)
	rec := &flushNotifyRecorder{ResponseRecorder: httptest.NewRecorder(), flushed: flushed}
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.ServeHTTP(rec, req)
	}()
	<-flushed
	cancel()
	<-done

	if rec.Header().Get("Content-Encoding") != "zstd" {
		t.Fatalf("expected zstd SSE encoding, got %q", rec.Header().Get("Content-Encoding"))
	}
	plain, err := decompressZstd(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decompressZstd SSE: %v", err)
	}
	if !strings.Contains(string(plain), "event: chat_event") || !strings.Contains(string(plain), "streamed payload") {
		t.Fatalf("unexpected SSE content: %q", string(plain))
	}
}

type flushNotifyRecorder struct {
	*httptest.ResponseRecorder
	flushed chan struct{}
}

func (f *flushNotifyRecorder) Flush() {
	f.ResponseRecorder.Flush()
	select {
	case f.flushed <- struct{}{}:
	default:
	}
}

func TestCompactFormatBodyPreviewAndSingleMessageFetch(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Compact Preview Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	fullBody := strings.Repeat("한글 대용량 본문 텍스트 ", 100)
	ev, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, fullBody)
	if err != nil {
		t.Fatalf("PostMessage: %v", err)
	}

	h := srv.Handler(true)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/events?format=compact&max_body_bytes=64", nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Accept-Encoding", "zstd")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("compact preview: %d %s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Content-Encoding") != "zstd" {
		t.Fatalf("expected zstd Content-Encoding for compact preview, got %q", rec.Header().Get("Content-Encoding"))
	}
	plain, err := decompressZstd(rec.Body.Bytes())
	if err != nil {
		t.Fatalf("decompressZstd: %v", err)
	}
	var compact compactEventsPayload
	if err := json.Unmarshal(plain, &compact); err != nil {
		t.Fatalf("unmarshal compact: %v", err)
	}
	if len(compact.Participants) != 1 || len(compact.Messages) != 1 {
		t.Fatalf("unexpected compact payload: %+v", compact)
	}
	m := compact.Messages[0]
	if !m.Truncated || m.BodyBytes != len(strings.TrimSpace(fullBody)) || len(m.Body) > 64 || !utf8.ValidString(m.Body) {
		t.Fatalf("expected valid UTF-8 truncated preview <= 64 bytes, got len=%d bodyBytes=%d tr=%v", len(m.Body), m.BodyBytes, m.Truncated)
	}

	// Fetch full message on demand
	reqFull := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/messages/"+ev.MessageID, nil)
	reqFull.Header.Set("X-Pabal-Subject", "owner")
	reqFull.Header.Set("Accept-Encoding", "zstd")
	recFull := httptest.NewRecorder()
	h.ServeHTTP(recFull, reqFull)
	if recFull.Code != http.StatusOK {
		t.Fatalf("get single message: %d %s", recFull.Code, recFull.Body.String())
	}
	if recFull.Header().Get("Content-Encoding") != "zstd" {
		t.Fatalf("expected zstd Content-Encoding for single message, got %q", recFull.Header().Get("Content-Encoding"))
	}
	fullBytes, err := decompressZstd(recFull.Body.Bytes())
	if err != nil {
		t.Fatalf("decompressZstd single msg: %v", err)
	}
	var gotSingle struct {
		Message MessageView `json:"message"`
	}
	if err := json.Unmarshal(fullBytes, &gotSingle); err != nil {
		t.Fatalf("unmarshal single message: %v", err)
	}
	if gotSingle.Message.Body != strings.TrimSpace(fullBody) {
		t.Fatalf("single message body mismatch: got len=%d want len=%d", len(gotSingle.Message.Body), len(strings.TrimSpace(fullBody)))
	}
}

func TestMetaCacheInvalidationOnRevokeDeleteAndNotify(t *testing.T) {
	srv, _, blobs := newTestServer(t)
	ctx := context.Background()
	h := srv.Handler(true)

	room, _, invTok, err := srv.Store.CreateRoom(ctx, "ws1", "Guest MetaCache Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	_, guestPart, guestTok, _, err := srv.Store.JoinGuest(ctx, invTok, "Guest Alice")
	if err != nil {
		t.Fatalf("JoinGuest: %v", err)
	}
	m1, err := srv.Store.PostMessage(ctx, room.ID, guestPart.ParticipantID, "guest archived body")
	if err != nil {
		t.Fatalf("PostMessage: %v", err)
	}

	// Warm guest metaCache via /events
	guestEventsPath := "/api/v1/chats/guest/" + room.ID + "/events"
	req := httptest.NewRequest(http.MethodGet, guestEventsPath, nil)
	req.Header.Set(GuestTokenHeader, guestTok)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("guest events before revoke: %d", rec.Code)
	}

	// Revoke guest -> immediate 403 even though metaCache was warmed
	if _, err := srv.Store.RevokeInviteOrParticipant(ctx, "ws1", room.ID, "rev1", "", guestPart.ParticipantID, false, "owner"); err != nil {
		t.Fatalf("RevokeInviteOrParticipant: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, guestEventsPath, nil)
	req.Header.Set(GuestTokenHeader, guestTok)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("revoked guest got %d, want 403", rec.Code)
	}

	// Revoked guest's historical message still keeps display name in enrichMessages
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/events", nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("owner events after guest revoke: %d %s", rec.Code, rec.Body.String())
	}
	var evResp struct {
		Messages []MessageView `json:"messages"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &evResp); err != nil {
		t.Fatalf("unmarshal owner events: %v", err)
	}
	if len(evResp.Messages) != 1 || evResp.Messages[0].ParticipantName != "Guest Alice" {
		t.Fatalf("expected revoked guest display name preserved, got %+v", evResp.Messages)
	}

	// Seal & evict -> GET /messages/{id} still resolves from cold archive
	if _, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", m1.Seq, true); err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/messages/"+m1.MessageID, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("cold GET /messages/{id}: %d %s", rec.Code, rec.Body.String())
	}
	var coldMsg struct {
		Message MessageView `json:"message"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &coldMsg)
	if coldMsg.Message.Body != "guest archived body" || coldMsg.Message.ParticipantName != "Guest Alice" {
		t.Fatalf("unexpected cold message: %+v", coldMsg.Message)
	}

	// UpdateNotificationPolicy must bump roomVer so metaCache refreshes immediately
	beforeVer := srv.Store.RoomVersion(room.ID)
	if err := srv.Store.UpdateNotificationPolicy(ctx, room.ID, owner.ParticipantID, NotifyDigestOnly); err != nil {
		t.Fatalf("UpdateNotificationPolicy: %v", err)
	}
	if srv.Store.RoomVersion(room.ID) <= beforeVer {
		t.Fatal("UpdateNotificationPolicy must bump RoomVersion")
	}
	_, refreshedPart, _, _, err := srv.resolveMemberRoom(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil || refreshedPart.NotificationPolicy != NotifyDigestOnly {
		t.Fatalf("expected refreshed NotificationPolicy=digest_only, got %q err=%v", refreshedPart.NotificationPolicy, err)
	}
}

func TestNegotiateEncodingAndRequestDecompressionEdgeCases(t *testing.T) {
	cases := []struct {
		header string
		want   string
	}{
		{"gzip;q=1.0, zstd;q=0.1", "gzip"},
		{"zstd;q=0, gzip;q=0.5", "gzip"},
		{"x-gzip", "gzip"},
		{"zstd;q=invalid, gzip", "gzip"},
		{"zstd;q=0, gzip;q=0", ""},
		{"zstd, gzip", "zstd"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.Header.Set("Accept-Encoding", tc.header)
		if got := negotiateEncoding(req); got != tc.want {
			t.Fatalf("Accept-Encoding=%q got=%q want=%q", tc.header, got, tc.want)
		}
	}

	// Weak/comma-separated ETag matching
	if !etagMatches(`W/"abc", "def"`, `W/"def"`) || !etagMatches("*", `W/"abc"`) || etagMatches(`"other"`, `W/"abc"`) {
		t.Fatal("unexpected etagMatches behavior")
	}

	// Unsupported Content-Encoding -> 415, malformed gzip -> 400
	srv, _, _ := newTestServer(t)
	h := srv.Handler(true)

	req415 := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats", strings.NewReader(`{}`))
	req415.Header.Set("Content-Encoding", "br")
	rec415 := httptest.NewRecorder()
	h.ServeHTTP(rec415, req415)
	if rec415.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415, got %d", rec415.Code)
	}

	req400 := httptest.NewRequest(http.MethodPost, "/api/v1/workspaces/ws1/chats", strings.NewReader("not-gzip-data"))
	req400.Header.Set("Content-Encoding", "gzip")
	rec400 := httptest.NewRecorder()
	h.ServeHTTP(rec400, req400)
	if rec400.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on malformed gzip, got %d", rec400.Code)
	}
}
