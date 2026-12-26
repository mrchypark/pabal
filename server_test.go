package pabal

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mrchypark/rhiza"
)

func newTestServer(t *testing.T) (*Server, *RhizaStore, *MemBlobStore) {
	t.Helper()
	ctx := context.Background()
	rs, err := OpenLocalRhiza(ctx, filepath.Join(t.TempDir(), "rhiza"))
	if err != nil {
		t.Fatalf("OpenLocalRhiza: %v", err)
	}
	t.Cleanup(func() { _ = rs.Close() })

	blobs := NewMemBlobStore()
	srv, err := NewServer(ServerConfig{
		Rhiza:      rs,
		Blobs:      blobs,
		Authorizer: TrustedHeaderAuthorizer{},
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(srv.Close)
	return srv, rs, blobs
}

func TestConcurrentSeqAndMemberJoin(t *testing.T) {
	srv, _, _ := newTestServer(t)
	ctx := context.Background()

	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Concurrent Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant: %v", err)
	}

	// Concurrent member registration for the same principal must converge on one participant ID.
	var wg sync.WaitGroup
	ids := make([]string, 6)
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			p, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "alice", "Alice")
			if err != nil {
				t.Errorf("EnsureMemberParticipant %d: %v", idx, err)
				return
			}
			ids[idx] = p.ParticipantID
		}(i)
	}
	wg.Wait()
	for i := 1; i < len(ids); i++ {
		if ids[i] == "" || ids[i] != ids[0] {
			t.Fatalf("duplicate participant IDs created: %v", ids)
		}
	}

	// Concurrent message posts must produce gap-free unique sequences 1..10.
	seqs := make([]int64, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ev, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "hello")
			if err != nil {
				t.Errorf("PostMessage %d: %v", idx, err)
				return
			}
			seqs[idx] = ev.Seq
		}(i)
	}
	wg.Wait()
	seen := make(map[int64]bool, 10)
	for _, s := range seqs {
		if s < 1 || s > 10 || seen[s] {
			t.Fatalf("unexpected seqs: %v", seqs)
		}
		seen[s] = true
	}
}

func TestArchiveEditLockSoftDeleteAndPassthrough(t *testing.T) {
	srv, _, blobs := newTestServer(t)
	ctx := context.Background()

	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Archive Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")

	m1, _ := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "first")
	m2, _ := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "second")
	m3, _ := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "third hot")

	if _, err := srv.Store.EditMessage(ctx, room.ID, owner.ParticipantID, m1.MessageID, "first edited"); err != nil {
		t.Fatalf("EditMessage before archive: %v", err)
	}

	// Seal & evict through m2.
	if _, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", m2.Seq, true); err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}

	// Archived message cannot be edited; hot message can.
	if _, err := srv.Store.EditMessage(ctx, room.ID, owner.ParticipantID, m2.MessageID, "blocked"); !errors.Is(err, ErrMessageArchived) {
		t.Fatalf("expected ErrMessageArchived, got %v", err)
	}
	if _, err := srv.Store.EditMessage(ctx, room.ID, owner.ParticipantID, m3.MessageID, "third hot edited"); err != nil {
		t.Fatalf("EditMessage hot m3: %v", err)
	}

	// Archived message can still be soft-deleted while room is open.
	if _, err := srv.Store.DeleteMessageWithArchive(ctx, room.ID, owner.ParticipantID, owner.Role, m2.MessageID, blobs, srv.SegCache); err != nil {
		t.Fatalf("DeleteMessageWithArchive: %v", err)
	}

	updated, _ := srv.Store.GetRoomByID(ctx, room.ID)
	_, msgs, _, err := srv.Store.ListEventsAfterWithArchive(ctx, updated, owner.ParticipantID, 0, false, 100, blobs, srv.SegCache)
	if err != nil {
		t.Fatalf("ListEventsAfterWithArchive: %v", err)
	}
	byID := make(map[string]MessageView, len(msgs))
	for _, m := range msgs {
		byID[m.MessageID] = m
	}
	if byID[m1.MessageID].Body != "first edited" {
		t.Fatalf("m1 body=%q", byID[m1.MessageID].Body)
	}
	if byID[m2.MessageID].DeletedAt == "" || byID[m2.MessageID].Body != "" {
		t.Fatalf("m2 expected soft-deleted overlay, got %+v", byID[m2.MessageID])
	}
	if byID[m3.MessageID].Body != "third hot edited" {
		t.Fatalf("m3 body=%q", byID[m3.MessageID].Body)
	}
}

type stubAgentInvoker struct {
	sessionKeys []string
}

func (a *stubAgentInvoker) Invoke(_ context.Context, req AgentInvokeRequest) (AgentInvokeResult, error) {
	a.sessionKeys = append(a.sessionKeys, req.SessionKey)
	return AgentInvokeResult{AgentID: "bot", AgentName: "Bot", ReplyText: "ack"}, nil
}

func TestRoomArchiveUnarchiveSoftDeleteAndAgentEpoch(t *testing.T) {
	srv, rs, _ := newTestServer(t)
	agent := &stubAgentInvoker{}
	srv.Agent = agent
	h := srv.Handler(true)

	doReq := func(method, path string, body any) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		req.Header.Set("X-Pabal-Subject", "owner")
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	rec := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats", map[string]any{"title": "Team", "scope": "internal_open"})
	if rec.Code != http.StatusCreated {
		t.Fatalf("create room: %d %s", rec.Code, rec.Body.String())
	}
	var created struct{ Room Room `json:"room"` }
	_ = json.NewDecoder(rec.Body).Decode(&created)
	roomID := created.Room.ID

	rec = doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/messages", map[string]any{"op": "post", "body": "initial"})
	if rec.Code != http.StatusOK {
		t.Fatalf("post: %d", rec.Code)
	}
	var posted struct{ Event ChatEvent `json:"event"` }
	_ = json.NewDecoder(rec.Body).Decode(&posted)

	// Archive room -> completely read-only (post, edit, delete, agent all return 409).
	if r := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/archive", nil); r.Code != http.StatusOK {
		t.Fatalf("archive: %d %s", r.Code, r.Body.String())
	}
	for _, p := range []map[string]any{
		{"op": "post", "body": "no"},
		{"op": "edit", "message_id": posted.Event.MessageID, "body": "no"},
		{"op": "delete", "message_id": posted.Event.MessageID},
	} {
		if r := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/messages", p); r.Code != http.StatusConflict {
			t.Fatalf("archived op %v got %d, want 409", p["op"], r.Code)
		}
	}
	if r := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/agent", map[string]any{"prompt": "hi"}); r.Code != http.StatusConflict {
		t.Fatalf("agent on archived room got %d, want 409", r.Code)
	}
	if len(agent.sessionKeys) != 0 {
		t.Fatalf("agent must not be called on archived room")
	}

	// Unarchive -> posting & agent work with rotated session_epoch, old message still non-editable.
	if r := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/unarchive", nil); r.Code != http.StatusOK {
		t.Fatalf("unarchive: %d %s", r.Code, r.Body.String())
	}
	if r := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/agent", map[string]any{"prompt": "hi"}); r.Code != http.StatusOK {
		t.Fatalf("agent after unarchive: %d %s", r.Code, r.Body.String())
	}
	if len(agent.sessionKeys) != 1 || agent.sessionKeys[0] != "chat-"+roomID+"-e1" {
		t.Fatalf("unexpected rotated session keys: %v", agent.sessionKeys)
	}
	if r := doReq(http.MethodPost, "/api/v1/workspaces/ws1/chats/"+roomID+"/messages", map[string]any{"op": "edit", "message_id": posted.Event.MessageID, "body": "still blocked"}); r.Code != http.StatusConflict {
		t.Fatalf("edit archived message after unarchive got %d, want 409", r.Code)
	}

	// Soft-delete room via DELETE.
	if r := doReq(http.MethodDelete, "/api/v1/workspaces/ws1/chats/"+roomID, nil); r.Code != http.StatusOK {
		t.Fatalf("delete room: %d %s", r.Code, r.Body.String())
	}
	if r := doReq(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+roomID+"/events", nil); r.Code != http.StatusNotFound {
		t.Fatalf("events on deleted room got %d, want 404", r.Code)
	}
	rowRes, err := rs.db.Query(context.Background(), rhiza.QueryRequest{
		SQL:         `SELECT status, deleted_at FROM pabal_chat_rooms WHERE id = ?`,
		Args:        []any{roomID},
		Consistency: rs.readConsistency(),
	})
	if err != nil || len(rowRes.Rows) != 1 || asString(rowRes.Rows[0][0]) != string(RoomDeleted) || asString(rowRes.Rows[0][1]) == "" {
		t.Fatalf("expected soft-deleted row, got %+v err=%v", rowRes.Rows, err)
	}
}

func TestAutoArchiveSweepAndPeerCacheReuse(t *testing.T) {
	srv, rs, blobs := newTestServer(t)
	ctx := context.Background()

	room, _, _, _ := srv.Store.CreateRoom(ctx, "ws1", "Auto Seal", "owner")
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	for i := 0; i < 6; i++ {
		if _, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "hello"); err != nil {
			t.Fatalf("PostMessage: %v", err)
		}
	}

	cfg := DefaultArchiveConfig()
	cfg.SealMinEvents = 5
	cfg.HotWindowEvents = 2
	if n := srv.Store.SweepAutoArchiveSegments(ctx, blobs, cfg); n != 1 {
		t.Fatalf("SweepAutoArchiveSegments=%d, want 1", n)
	}
	segs, err := srv.Store.ListSealedSegments(ctx, room.ID)
	if err != nil || len(segs) != 1 || segs[0].SeqEnd != 4 {
		t.Fatalf("unexpected segments: %+v err=%v", segs, err)
	}

	// Pod A warms its daramjwee cache from BlobStore and serves internal cache endpoint.
	podACfg := DefaultArchiveConfig()
	podACfg.InternalToken = "internal-test-key"
	podACache, err := NewSegmentCache(rs, podACfg)
	if err != nil {
		t.Fatalf("NewSegmentCache A: %v", err)
	}
	defer podACache.Close()
	if evts, err := podACache.FetchSegmentEvents(ctx, "ws1", segs[0], blobs); err != nil || len(evts) != 4 {
		t.Fatalf("Pod A fetch: len=%d err=%v", len(evts), err)
	}
	peerSrv := httptest.NewServer(http.HandlerFunc(podACache.ServeInternalCache))
	defer peerSrv.Close()

	// Pod B has NO BlobStore (nil) -> must fetch from Pod A via Rhiza peer cache hint.
	podBCfg := DefaultArchiveConfig()
	podBCfg.InternalToken = "internal-test-key"
	podBCfg.PeerAdvertiseURL = "http://pod-b.local:8082"
	podBCache, err := NewSegmentCache(rs, podBCfg)
	if err != nil {
		t.Fatalf("NewSegmentCache B: %v", err)
	}
	defer podBCache.Close()
	podBCache.recordPeerHint(peerCacheHint{
		SegmentID: segs[0].SegmentID,
		PeerURL:   peerSrv.URL,
		ExpiresAt: time.Now().Add(time.Minute).Unix(),
	})
	if evts, err := podBCache.FetchSegmentEvents(ctx, "ws1", segs[0], nil); err != nil || len(evts) != 4 {
		t.Fatalf("Pod B peer fetch: len=%d err=%v", len(evts), err)
	}

	// Shut down Pod A and clear Pod B's decoded map so we actually verify daramjwee Tier-0 hit.
	peerSrv.Close()
	podBCache.decMu.Lock()
	clear(podBCache.decoded)
	podBCache.decodedOrder.Init()
	podBCache.decodedBytes = 0
	podBCache.decMu.Unlock()
	if evts, err := podBCache.FetchSegmentEvents(ctx, "ws1", segs[0], nil); err != nil || len(evts) != 4 {
		t.Fatalf("Pod B local tier-0 hit: len=%d err=%v", len(evts), err)
	}
}
