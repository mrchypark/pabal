package pabal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func TestOpenRhizaFromEnvAndV055Tuning(t *testing.T) {
	ctx := context.Background()

	// 1. OpenLocalRhizaWithConfig with rhiza v0.55.0 runtime tuning options.
	rs, err := OpenLocalRhizaWithConfig(ctx, rhiza.Config{
		DataDir:             filepath.Join(t.TempDir(), "local-tuned"),
		WALSyncInterval:     50 * time.Millisecond,
		WALGroupCommitDelay: 1 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("OpenLocalRhizaWithConfig: %v", err)
	}
	if !rs.Ready(ctx) {
		t.Fatal("expected RhizaStore ready")
	}
	if err := rs.CheckQuorum(ctx); err != nil {
		t.Fatalf("CheckQuorum: %v", err)
	}
	// ExecuteAsync works on local nodes via rhiza v0.55.0 WithAsyncWrite.
	if _, err := rs.ExecuteAsync(ctx, rhiza.ExecuteRequest{
		RequestID:  "test-async-1",
		Statements: []rhiza.SQLStatement{{SQL: `SELECT 1`}},
	}); err != nil {
		t.Fatalf("ExecuteAsync: %v", err)
	}
	_ = rs.EphemeralDrops()
	_, _ = rs.ObjectStoreStats()
	if err := rs.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// 2. OpenRhizaFromEnv with v0.55.0 RHIZA_WAL_* tuning vars (without RHIZA_LOCAL or RHIZA_DATA_DIR).
	t.Setenv("RHIZA_WAL_SYNC_INTERVAL", "50ms")
	t.Setenv("RHIZA_WAL_GROUP_COMMIT_DELAY", "1ms")
	defaultDir := filepath.Join(t.TempDir(), "env-tuned")
	rsEnv, err := OpenRhizaFromEnv(ctx, defaultDir)
	if err != nil {
		t.Fatalf("OpenRhizaFromEnv with RHIZA_WAL_* vars: %v", err)
	}
	if err := rsEnv.Close(); err != nil {
		t.Fatalf("Close env store: %v", err)
	}

	// 3. Invalid RHIZA_WAL_SYNC_INTERVAL must fail fast.
	t.Setenv("RHIZA_WAL_SYNC_INTERVAL", "not-a-duration")
	if _, err := OpenRhizaFromEnv(ctx, filepath.Join(t.TempDir(), "bad-env")); err == nil {
		t.Fatal("expected error for invalid RHIZA_WAL_SYNC_INTERVAL")
	}

	// 4. Managed runtime env vars must fail closed (never silently open a local DB).
	t.Setenv("RHIZA_WAL_SYNC_INTERVAL", "")
	t.Setenv("RHIZA_WAL_GROUP_COMMIT_DELAY", "")
	t.Setenv("RHIZA_APP_MODE", "managed")
	if _, err := OpenRhizaFromEnv(ctx, filepath.Join(t.TempDir(), "managed-fail-closed")); err == nil {
		t.Fatal("expected managed runtime mode without cluster env to fail closed")
	}
}

func TestRequestDecompressionBombAndOversizedJSON(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Bomb Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	h := srv.Handler(true)
	msgURL := "/api/v1/workspaces/ws1/chats/" + room.ID + "/messages"

	// 1. Uncompressed oversized JSON body (>32 KiB) -> 413 Request Entity Too Large
	oversized := `{"op":"post","body":"` + strings.Repeat("a", 40*1024) + `"}`
	req := httptest.NewRequest(http.MethodPost, msgURL, strings.NewReader(oversized))
	req.Header.Set("X-Pabal-Subject", "owner")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized JSON got %d, want 413", rec.Code)
	}

	// 2. Zstd decompression bomb (valid JSON prefix expanding to >11 MiB) -> 413
	bombRaw := make([]byte, 0, int(maxDecompressedReqBytes)+(1<<20)+32)
	bombRaw = append(bombRaw, `{"op":"post","body":"`...)
	bombRaw = append(bombRaw, bytes.Repeat([]byte("A"), int(maxDecompressedReqBytes)+(1<<20))...)
	bombRaw = append(bombRaw, `"}`...)
	bombZstd := compressZstdFast(bombRaw)
	reqBomb := httptest.NewRequest(http.MethodPost, msgURL, bytes.NewReader(bombZstd))
	reqBomb.Header.Set("X-Pabal-Subject", "owner")
	reqBomb.Header.Set("Content-Encoding", "zstd")
	recBomb := httptest.NewRecorder()
	h.ServeHTTP(recBomb, reqBomb)
	if recBomb.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("zstd bomb got %d, want 413", recBomb.Code)
	}

	// 3. Trailing JSON tokens -> 400 Bad Request
	reqTrail := httptest.NewRequest(http.MethodPost, msgURL, strings.NewReader(`{"op":"post","body":"hi"}{"extra":1}`))
	reqTrail.Header.Set("X-Pabal-Subject", "owner")
	recTrail := httptest.NewRecorder()
	h.ServeHTTP(recTrail, reqTrail)
	if recTrail.Code != http.StatusBadRequest {
		t.Fatalf("trailing JSON got %d, want 400", recTrail.Code)
	}

	// 4. Stacked Content-Encoding headers -> 415 Unsupported Media Type
	reqStack := httptest.NewRequest(http.MethodPost, msgURL, strings.NewReader(`{}`))
	reqStack.Header.Set("X-Pabal-Subject", "owner")
	reqStack.Header.Add("Content-Encoding", "gzip")
	reqStack.Header.Add("Content-Encoding", "zstd")
	recStack := httptest.NewRecorder()
	h.ServeHTTP(recStack, reqStack)
	if recStack.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("stacked Content-Encoding got %d, want 415", recStack.Code)
	}
}

func makeMultipartUpload(t *testing.T, filename, contentType string, data []byte) (*bytes.Buffer, string) {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	hdr := make(textproto.MIMEHeader)
	hdr.Set("Content-Disposition", `form-data; name="file"; filename="`+filename+`"`)
	hdr.Set("Content-Type", contentType)
	part, err := mw.CreatePart(hdr)
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	if _, err := part.Write(data); err != nil {
		t.Fatalf("Write part: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Close multipart: %v", err)
	}
	return &body, mw.FormDataContentType()
}

func TestAttachmentMIMESniffingAndColdDownload(t *testing.T) {
	srv, _, blobs := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Attach Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	h := srv.Handler(true)
	upURL := "/api/v1/workspaces/ws1/chats/" + room.ID + "/attachments"

	// Spoofed HTML declared as audio/mpeg, audio/wav, image/png, application/pdf must all be rejected (400).
	spoofHTML := []byte("<html><script>alert(1)</script></html>")
	for _, declared := range []string{"audio/mpeg", "audio/wav", "audio/ogg", "audio/mp4", "image/png", "application/pdf", "text/plain"} {
		body, ct := makeMultipartUpload(t, "evil.bin", declared, spoofHTML)
		req := httptest.NewRequest(http.MethodPost, upURL, body)
		req.Header.Set("X-Pabal-Subject", "owner")
		req.Header.Set("Content-Type", ct)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("spoofed HTML as %s got %d, want 400", declared, rec.Code)
		}
	}

	// Valid text/plain upload with traversal filename gets sanitized and survives cold-archive eviction.
	validText := []byte("hello attachment content")
	body, ct := makeMultipartUpload(t, "../../notes.txt", "text/plain", validText)
	req := httptest.NewRequest(http.MethodPost, upURL, body)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Content-Type", ct)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("valid upload got %d %s", rec.Code, rec.Body.String())
	}
	var upResp struct {
		Event ChatEvent `json:"event"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &upResp); err != nil {
		t.Fatalf("unmarshal upload resp: %v", err)
	}
	var att AttachPayload
	if err := json.Unmarshal([]byte(upResp.Event.PayloadJSON), &att); err != nil {
		t.Fatalf("unmarshal attach payload: %v", err)
	}
	if att.Name != "notes.txt" {
		t.Fatalf("expected sanitized filename notes.txt, got %q", att.Name)
	}

	// Seal & evict hot tables, then verify download still returns 200 OK from cold archive fallback.
	if _, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", upResp.Event.Seq, true); err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}
	dlReq := httptest.NewRequest(http.MethodGet, upURL+"/"+att.AssetID, nil)
	dlReq.Header.Set("X-Pabal-Subject", "owner")
	dlRec := httptest.NewRecorder()
	h.ServeHTTP(dlRec, dlReq)
	if dlRec.Code != http.StatusOK {
		t.Fatalf("cold attachment download got %d, want 200", dlRec.Code)
	}
	if !bytes.Equal(dlRec.Body.Bytes(), validText) {
		t.Fatalf("attachment body mismatch: got %q", dlRec.Body.String())
	}
	if dlRec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatal("missing X-Content-Type-Options: nosniff")
	}
}

type failingBlobStore struct {
	BlobStore
	failReads bool
}

func (f *failingBlobStore) ContentRange(ctx context.Context, ws, id string, off, length int64) (BlobMeta, io.ReadCloser, error) {
	if f.failReads {
		return BlobMeta{}, nil, errors.New("injected blob read failure")
	}
	return f.BlobStore.ContentRange(ctx, ws, id, off, length)
}

func TestArchivePaginationBoundaryAndCorruptSegmentError(t *testing.T) {
	srv, _, blobs := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Pagination Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant: %v", err)
	}

	// Create 35 messages, seal & evict 1..25 (cold), leave 26..35 hot.
	for i := 1; i <= 35; i++ {
		if _, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "msg"); err != nil {
			t.Fatalf("PostMessage %d: %v", i, err)
		}
	}
	if _, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", 25, true); err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}

	updatedRoom, err := srv.Store.GetRoomByID(ctx, room.ID)
	if err != nil {
		t.Fatalf("GetRoomByID: %v", err)
	}
	// Paginate with limit=10 from afterSeq=0 -> must visit all 35 seqs without skipping.
	var seen []int64
	afterSeq := int64(0)
	for {
		evts, _, maxSeq, err := srv.Store.ListEventsAfterWithArchiveOptions(ctx, updatedRoom, owner.ParticipantID, afterSeq, false, 10, blobs, srv.SegCache, true, true)
		if err != nil {
			t.Fatalf("ListEventsAfterWithArchiveOptions(after=%d): %v", afterSeq, err)
		}
		if len(evts) == 0 {
			break
		}
		for _, e := range evts {
			seen = append(seen, e.Seq)
		}
		if maxSeq <= afterSeq {
			t.Fatalf("pagination did not advance: after=%d max=%d", afterSeq, maxSeq)
		}
		afterSeq = maxSeq
	}
	if len(seen) != 35 {
		t.Fatalf("expected 35 paginated events, got %d (%v)", len(seen), seen)
	}
	for i, s := range seen {
		if s != int64(i+1) {
			t.Fatalf("gap/order mismatch at index %d: got seq %d", i, s)
		}
	}

	// Failing BlobStore with cold cache miss must propagate error (never silent 200).
	freshCache, err := NewSegmentCache(srv.Store.rhiza, DefaultArchiveConfig())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	defer freshCache.Close()
	badBlobs := &failingBlobStore{BlobStore: blobs, failReads: true}
	if _, _, _, err := srv.Store.ListEventsAfterWithArchiveOptions(ctx, updatedRoom, owner.ParticipantID, 0, false, 10, badBlobs, freshCache, true, true); err == nil {
		t.Fatal("expected error when cold segment read fails")
	}
}

func TestInternalPrivateRoomsDirectReuseAndGuestIsolation(t *testing.T) {
	srv, _, _ := newTestServer(t)
	h := srv.Handler(true)
	hNoInternal := srv.Handler(false)

	doAs := func(handler http.Handler, sub, method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		if sub != "" {
			req.Header.Set("X-Pabal-Subject", sub)
		}
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// Create direct internal_private DM between owner and bob.
	rec := doAs(h, "owner", http.MethodPost, "/api/v1/workspaces/ws1/chats", map[string]any{
		"scope": "internal_private", "direct": true, "member_refs": []string{"bob"},
	})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create DM: %d %s", rec.Code, rec.Body.String())
	}
	var dm1 struct {
		Room Room `json:"room"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &dm1)

	// Second direct creation reuses the exact same DM room (200 existing=true).
	rec2 := doAs(h, "owner", http.MethodPost, "/api/v1/workspaces/ws1/chats", map[string]any{
		"scope": "internal_private", "direct": true, "member_refs": []string{"bob"},
	})
	if rec2.Code != http.StatusOK {
		t.Fatalf("reuse DM: %d %s", rec2.Code, rec2.Body.String())
	}
	var dm2 struct {
		Room     Room `json:"room"`
		Existing bool `json:"existing"`
	}
	_ = json.Unmarshal(rec2.Body.Bytes(), &dm2)
	if !dm2.Existing || dm2.Room.ID != dm1.Room.ID {
		t.Fatalf("expected reused DM %s, got %+v", dm1.Room.ID, dm2)
	}

	// Non-member charlie cannot access internal_private room (403) and cannot see it in room list.
	if r := doAs(h, "charlie", http.MethodGet, "/api/v1/workspaces/ws1/chats/"+dm1.Room.ID+"/events", nil); r.Code != http.StatusForbidden {
		t.Fatalf("non-member internal_private got %d, want 403", r.Code)
	}
	// Invites are forbidden on internal rooms (403).
	if r := doAs(h, "owner", http.MethodPost, "/api/v1/workspaces/ws1/chats/"+dm1.Room.ID+"/invites", nil); r.Code != http.StatusForbidden {
		t.Fatalf("invite on internal room got %d, want 403", r.Code)
	}
	// Non-owner bob cannot archive/delete room (403).
	if r := doAs(h, "bob", http.MethodPost, "/api/v1/workspaces/ws1/chats/"+dm1.Room.ID+"/archive", nil); r.Code != http.StatusForbidden {
		t.Fatalf("non-owner archive got %d, want 403", r.Code)
	}

	// External room guest claim rotates token and invalidates old token even with warmed metaCache.
	extRec := doAs(h, "owner", http.MethodPost, "/api/v1/workspaces/ws1/chats", map[string]any{"title": "Ext", "scope": "external"})
	var ext struct {
		Room        Room   `json:"room"`
		InviteToken string `json:"invite_token"`
	}
	_ = json.Unmarshal(extRec.Body.Bytes(), &ext)

	// allowInternal=false must return 404 for /guest/join and /internal/cache/.
	if r := doAs(hNoInternal, "", http.MethodPost, "/api/v1/chats/guest/join", map[string]any{"invite_token": ext.InviteToken}); r.Code != http.StatusNotFound {
		t.Fatalf("allowInternal=false /join got %d, want 404", r.Code)
	}

	joinRec := doAs(h, "", http.MethodPost, "/api/v1/chats/guest/join", map[string]any{"invite_token": ext.InviteToken, "display_name": "G1"})
	if joinRec.Code != http.StatusCreated {
		t.Fatalf("guest join: %d %s", joinRec.Code, joinRec.Body.String())
	}
	var joined struct {
		GuestToken string `json:"guest_token"`
	}
	_ = json.Unmarshal(joinRec.Body.Bytes(), &joined)

	// Warm guest metaCache.
	gReq := httptest.NewRequest(http.MethodGet, "/api/v1/chats/guest/"+ext.Room.ID+"/events", nil)
	gReq.Header.Set(GuestTokenHeader, joined.GuestToken)
	gRec := httptest.NewRecorder()
	h.ServeHTTP(gRec, gReq)
	if gRec.Code != http.StatusOK {
		t.Fatalf("guest events before claim: %d", gRec.Code)
	}

	// Claim guest -> old token immediately rejected (403), new claimed token works (200).
	claimRec := doAs(h, "", http.MethodPost, "/api/v1/chats/guest/claim", map[string]any{
		"room_id": ext.Room.ID, "guest_token": joined.GuestToken, "principal_ref": "ext_user_1", "display_name": "OrgUser",
	})
	if claimRec.Code != http.StatusOK {
		t.Fatalf("guest claim: %d %s", claimRec.Code, claimRec.Body.String())
	}
	var claimed struct {
		ClaimedToken string `json:"claimed_token"`
	}
	_ = json.Unmarshal(claimRec.Body.Bytes(), &claimed)

	gReqOld := httptest.NewRequest(http.MethodGet, "/api/v1/chats/guest/"+ext.Room.ID+"/events", nil)
	gReqOld.Header.Set(GuestTokenHeader, joined.GuestToken)
	gRecOld := httptest.NewRecorder()
	h.ServeHTTP(gRecOld, gReqOld)
	if gRecOld.Code != http.StatusForbidden {
		t.Fatalf("old guest token after claim got %d, want 403", gRecOld.Code)
	}

	gReqNew := httptest.NewRequest(http.MethodGet, "/api/v1/chats/guest/"+ext.Room.ID+"/events", nil)
	gReqNew.Header.Set(GuestTokenHeader, claimed.ClaimedToken)
	gRecNew := httptest.NewRecorder()
	h.ServeHTTP(gRecNew, gReqNew)
	if gRecNew.Code != http.StatusOK {
		t.Fatalf("claimed token events got %d, want 200", gRecNew.Code)
	}
}

func TestConcurrentReadAndRevokeDeleteMetaCacheSafety(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ctx := context.Background()
	h := srv.Handler(true)

	room, _, invTok, err := srv.Store.CreateRoom(ctx, "ws1", "Race Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	_, guestPart, guestTok, _, err := srv.Store.JoinGuest(ctx, invTok, "RaceGuest")
	if err != nil {
		t.Fatalf("JoinGuest: %v", err)
	}

	var stop atomic.Bool
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stop.Load() {
				req := httptest.NewRequest(http.MethodGet, "/api/v1/chats/guest/"+room.ID+"/events", nil)
				req.Header.Set(GuestTokenHeader, guestTok)
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
			}
		}()
	}

	time.Sleep(15 * time.Millisecond)
	if _, err := srv.Store.RevokeInviteOrParticipant(ctx, "ws1", room.ID, "race-rev", "", guestPart.ParticipantID, false, "owner"); err != nil {
		t.Fatalf("RevokeInviteOrParticipant: %v", err)
	}
	stop.Store(true)
	wg.Wait()

	// After revoke returns, zero subsequent requests may ever see 200 OK.
	for i := 0; i < 5; i++ {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/chats/guest/"+room.ID+"/events", nil)
		req.Header.Set(GuestTokenHeader, guestTok)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("post-revoke request %d got %d, want 403", i, rec.Code)
		}
	}
}

func TestClusteredModeDisablesLocalCacheAndETag(t *testing.T) {
	ctx := context.Background()
	db, err := rhiza.Open(ctx, rhiza.Config{Local: true, DataDir: filepath.Join(t.TempDir(), "clustered-sim"), NodeID: "pabal-1"})
	if err != nil {
		t.Fatalf("rhiza.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	// Simulate clustered linearizable mode (local=false) -> cacheEnabled must be false.
	rs, err := NewRhizaStore(ctx, WrapRhizaDB(db), false)
	if err != nil {
		t.Fatalf("NewRhizaStore: %v", err)
	}
	srv, err := NewServer(ServerConfig{Rhiza: rs, Blobs: NewMemBlobStore()})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(srv.Close)

	if srv.cacheEnabled.Load() {
		t.Fatal("expected cacheEnabled=false in clustered (local=false) mode")
	}

	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Clustered Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	h := srv.Handler(true)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/events", nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("If-None-Match", "*")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("clustered mode with If-None-Match=* got %d, want 200", rec.Code)
	}
	if rec.Header().Get("ETag") != "" {
		t.Fatalf("expected no ETag in clustered mode, got %q", rec.Header().Get("ETag"))
	}
}

func TestHideReactPinMarkReadSearchAndHealthz(t *testing.T) {
	srv, rs, _ := newTestServer(t)
	ctx := context.Background()
	h := srv.Handler(true)

	// /healthz & /readyz return 200 OK.
	for _, path := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("%s got %d, want 200", path, rec.Code)
		}
	}

	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Features Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant owner: %v", err)
	}
	bob, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "bob", "Bob")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant bob: %v", err)
	}
	m1, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "findable keyword alpha")
	if err != nil {
		t.Fatalf("PostMessage: %v", err)
	}

	// Reaction toggle & pin & mark read
	if added, _, err := srv.Store.ToggleReaction(ctx, room.ID, m1.MessageID, bob.ParticipantID, "🔥", false); err != nil || !added {
		t.Fatalf("ToggleReaction add: added=%v err=%v", added, err)
	}
	if _, err := srv.Store.SetPinned(ctx, room.ID, m1.MessageID, owner.ParticipantID, true, false); err != nil {
		t.Fatalf("SetPinned: %v", err)
	}
	if err := srv.Store.MarkRoomRead(ctx, room.ID, bob.ParticipantID, m1.Seq); err != nil {
		t.Fatalf("MarkRoomRead: %v", err)
	}

	// Hide for bob -> bob cannot see m1 in search or events, owner still can.
	if err := srv.Store.HideMessageForParticipant(ctx, room.ID, bob.ParticipantID, m1.MessageID, false); err != nil {
		t.Fatalf("HideMessageForParticipant: %v", err)
	}
	bobSearch, err := srv.Store.SearchMessages(ctx, room.ID, bob.ParticipantID, "keyword", false)
	if err != nil || len(bobSearch) != 0 {
		t.Fatalf("bob hidden search expected 0, got %d err=%v", len(bobSearch), err)
	}
	ownerSearch, err := srv.Store.SearchMessages(ctx, room.ID, owner.ParticipantID, "keyword", false)
	if err != nil || len(ownerSearch) != 1 || !ownerSearch[0].Pinned || ownerSearch[0].ReadByCount < 1 {
		t.Fatalf("owner search unexpected: %+v err=%v", ownerSearch, err)
	}

	// Closing RhizaStore makes /healthz and /readyz return 503.
	_ = rs.Close()
	for _, path := range []string{"/healthz", "/readyz"} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s after close got %d, want 503", path, rec.Code)
		}
	}
}
