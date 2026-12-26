package pabal

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// stubArtifactBlobServer emulates the standard HTTP content-addressed blob API:
//   - POST /api/v1/blobs/workspaces/{ws}
//   - GET  /api/v1/blobs/workspaces/{ws}/{sha256} (supports Range, rejects HEAD with 404)
//   - PUT  /api/v1/artifact/workspaces/{ws}/collections/{col} ({"blob_enabled":true})
//   - POST/GET /api/v1/artifact/workspaces/{ws}/collections/{col}/blobs[/{sha256}] (409 until enabled)
type stubArtifactBlobServer struct {
	mu          sync.RWMutex
	blobs       map[string][]byte // ws + "\x00" + sha256 -> bytes
	collections map[string]bool   // ws + "\x00" + col -> blob_enabled
	headCalls   int
	rangeCalls  int
}

func newStubArtifactBlobServer() *stubArtifactBlobServer {
	return &stubArtifactBlobServer{
		blobs:       make(map[string][]byte),
		collections: make(map[string]bool),
	}
}

func (s *stubArtifactBlobServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodHead {
		s.mu.Lock()
		s.headCalls++
		s.mu.Unlock()
		http.NotFound(w, r)
		return
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, "/api/v1/artifact/workspaces/"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) < 3 || parts[1] != "collections" {
			http.NotFound(w, r)
			return
		}
		ws, col := parts[0], parts[2]
		if len(parts) == 3 && r.Method == http.MethodPut {
			var in struct {
				BlobEnabled bool `json:"blob_enabled"`
			}
			if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
				http.Error(w, "bad json", http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			s.collections[ws+"\x00"+col] = in.BlobEnabled
			s.mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"workspace":%q,"collection":%q,"blob_enabled":%v}`, ws, col, in.BlobEnabled)
			return
		}
		if len(parts) >= 4 && parts[3] == "blobs" {
			s.mu.RLock()
			enabled := s.collections[ws+"\x00"+col]
			s.mu.RUnlock()
			if !enabled {
				http.Error(w, "blob support is not enabled for this collection", http.StatusConflict)
				return
			}
			hash := ""
			if len(parts) == 5 {
				hash = parts[4]
			}
			s.serveBlob(w, r, ws, hash)
			return
		}
		http.NotFound(w, r)
		return
	}
	if rest, ok := strings.CutPrefix(r.URL.Path, "/api/v1/blobs/workspaces/"); ok {
		parts := strings.Split(rest, "/")
		if len(parts) == 1 {
			s.serveBlob(w, r, parts[0], "")
			return
		}
		if len(parts) == 2 {
			s.serveBlob(w, r, parts[0], parts[1])
			return
		}
	}
	http.NotFound(w, r)
}

func (s *stubArtifactBlobServer) serveBlob(w http.ResponseWriter, r *http.Request, ws, hash string) {
	switch {
	case r.Method == http.MethodPost && hash == "":
		body, err := io.ReadAll(r.Body)
		if err != nil || len(body) == 0 {
			http.Error(w, "blob body is required", http.StatusBadRequest)
			return
		}
		sum := sha256.Sum256(body)
		digest := hex.EncodeToString(sum[:])
		key := ws + "\x00" + digest
		s.mu.Lock()
		_, exists := s.blobs[key]
		if !exists {
			s.blobs[key] = bytes.Clone(body)
		}
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("ETag", `"`+digest+`"`)
		if !exists {
			w.WriteHeader(http.StatusCreated)
		}
		_, _ = fmt.Fprintf(w, `{"sha256":%q,"size":%d}`, digest, len(body))
	case r.Method == http.MethodGet && hash != "":
		s.mu.Lock()
		data, ok := s.blobs[ws+"\x00"+hash]
		if r.Header.Get("Range") != "" {
			s.rangeCalls++
		}
		s.mu.Unlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("ETag", `"`+hash+`"`)
		http.ServeContent(w, r, hash, time.Time{}, bytes.NewReader(data))
	default:
		http.NotFound(w, r)
	}
}

func TestHTTPBlobStoreWorkspaceAndCollectionContract(t *testing.T) {
	stub := newStubArtifactBlobServer()
	ts := httptest.NewServer(stub)
	defer ts.Close()
	ctx := context.Background()

	for _, col := range []string{"", "chat-blobs"} {
		t.Run("collection="+col, func(t *testing.T) {
			store, err := NewHTTPBlobStore(HTTPBlobStoreConfig{
				BaseURL:    ts.URL,
				Collection: col,
			})
			if err != nil {
				t.Fatalf("NewHTTPBlobStore: %v", err)
			}

			payload := []byte("hello content-addressed blob payload " + col)
			meta, created, err := store.Create(ctx, "ws1", "file.txt", "text/plain", "owner", payload, nil)
			if err != nil || !created || len(meta.ID) != 64 || meta.Size != int64(len(payload)) {
				t.Fatalf("Create(1st): meta=%+v created=%v err=%v", meta, created, err)
			}

			// Duplicate upload returns created=false with identical SHA-256 ID.
			meta2, created2, err := store.Create(ctx, "ws1", "file.txt", "text/plain", "owner", payload, nil)
			if err != nil || created2 || meta2.ID != meta.ID {
				t.Fatalf("Create(2nd): meta=%+v created=%v err=%v", meta2, created2, err)
			}

			// Get uses 1-byte Range probe (never HEAD) and returns exact total size.
			gotMeta, err := store.Get(ctx, "ws1", meta.ID)
			if err != nil || gotMeta.Size != int64(len(payload)) || gotMeta.SHA256 != meta.ID {
				t.Fatalf("Get: meta=%+v err=%v", gotMeta, err)
			}

			// Missing blob returns ErrNotFound.
			if _, err := store.Get(ctx, "ws1", strings.Repeat("0", 64)); !errors.Is(err, ErrNotFound) {
				t.Fatalf("Get missing: got %v, want ErrNotFound", err)
			}

			// Partial ContentRange returns exact slice.
			_, rc, err := store.ContentRange(ctx, "ws1", meta.ID, 6, 7)
			if err != nil {
				t.Fatalf("ContentRange: %v", err)
			}
			sliceBytes, err := io.ReadAll(rc)
			_ = rc.Close()
			if err != nil || string(sliceBytes) != "content" {
				t.Fatalf("ContentRange slice=%q err=%v", string(sliceBytes), err)
			}

			// Delete and PutDerivative are safe no-ops on immutable stores.
			if err := store.Delete(ctx, "ws1", meta.ID); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if err := store.PutDerivative(ctx, "ws1", meta.ID, "transcript", "text/plain", "bot", []byte("hi")); err != nil {
				t.Fatalf("PutDerivative: %v", err)
			}
		})
	}
	if stub.headCalls != 0 {
		t.Fatalf("expected 0 HEAD requests, got %d", stub.headCalls)
	}
	if stub.rangeCalls == 0 {
		t.Fatal("expected HTTP Range requests to be exercised")
	}
}

func TestHTTPBlobStoreEndToEndWithPabalColdArchive(t *testing.T) {
	stub := newStubArtifactBlobServer()
	ts := httptest.NewServer(stub)
	defer ts.Close()

	t.Setenv("PABAL_ARTIFACT_URL", ts.URL)
	t.Setenv("PABAL_ARTIFACT_COLLECTION", "pabal-chat")
	blobs, err := OpenBlobStoreFromEnv()
	if err != nil {
		t.Fatalf("OpenBlobStoreFromEnv: %v", err)
	}

	srv, _, _ := newTestServer(t)
	srv.Blobs = blobs
	ctx := context.Background()

	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "HTTP Archive Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")

	var lastSeq int64
	var targetMsgID string
	for i := 1; i <= 80; i++ {
		ev, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, fmt.Sprintf("http-archived-msg-%d", i))
		if err != nil {
			t.Fatalf("PostMessage %d: %v", i, err)
		}
		lastSeq = ev.Seq
		if i == 75 {
			targetMsgID = ev.MessageID
		}
	}

	// Seal & evict PABALSEG segment into HTTPBlobStore.
	if _, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", lastSeq, true); err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}

	// Fetch single message via Bloom + HTTP Range partial read.
	updatedRoom, _ := srv.Store.GetRoomByID(ctx, room.ID)
	freshCache, err := NewSegmentCache(srv.Store.rhiza, DefaultArchiveConfig())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	defer freshCache.Close()

	got, err := srv.Store.GetMessageWithArchive(ctx, updatedRoom, targetMsgID, owner.ParticipantID, false, blobs, freshCache)
	if err != nil || got.Body != "http-archived-msg-75" {
		t.Fatalf("GetMessageWithArchive via HTTPBlobStore: got=%+v err=%v", got, err)
	}
}

func TestHTTPAgentInvokerAndEnvConfig(t *testing.T) {
	var gotAuth string
	var gotPrompt string
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		var req httpAgentRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		gotPrompt = req.Prompt
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"agent_id":"assistant-1","agent_name":"Assistant","reply_text":"hello from agent","meta":{"ok":true}}`))
	}))
	defer ts.Close()

	t.Setenv("PABAL_AGENT_URL", ts.URL)
	t.Setenv("PABAL_AGENT_TOKEN", "secret-token")
	t.Setenv("PABAL_AGENT_TIMEOUT", "5s")

	invoker, err := OpenAgentInvokerFromEnv()
	if err != nil || invoker == nil {
		t.Fatalf("OpenAgentInvokerFromEnv: inv=%v err=%v", invoker, err)
	}
	res, err := invoker.Invoke(context.Background(), AgentInvokeRequest{
		WorkspaceID: "ws1",
		RoomID:      "room_1",
		SessionKey:  "chat-room_1",
		Actor:       Actor{Subject: "owner", DisplayName: "Owner"},
		Prompt:      "summarize please",
	})
	if err != nil {
		t.Fatalf("Invoke: %v", err)
	}
	if gotAuth != "Bearer secret-token" || gotPrompt != "summarize please" || res.ReplyText != "hello from agent" || res.AgentID != "assistant-1" {
		t.Fatalf("unexpected agent invocation result: auth=%q prompt=%q res=%+v", gotAuth, gotPrompt, res)
	}
}

func TestHTTPBlobStoreEdgeCases(t *testing.T) {
	ctx := context.Background()

	// Invalid BaseURLs rejected.
	for _, bad := range []string{"", "http://:8080", "ftp://example.com", "http://example.com?q=1", "http://example.com#frag"} {
		if _, err := NewHTTPBlobStore(HTTPBlobStoreConfig{BaseURL: bad}); err == nil {
			t.Fatalf("expected invalid base URL %q to fail", bad)
		}
	}

	// 409 auto-enable on cold reader ContentRange/Get before any Create on this client.
	stub := newStubArtifactBlobServer()
	ts := httptest.NewServer(stub)
	defer ts.Close()

	writer, err := NewHTTPBlobStore(HTTPBlobStoreConfig{BaseURL: ts.URL})
	if err != nil {
		t.Fatalf("NewHTTPBlobStore writer: %v", err)
	}
	payload := []byte("cold reader 409 retry test")
	meta, _, err := writer.Create(ctx, "ws1", "a.bin", "application/octet-stream", "owner", payload, nil)
	if err != nil {
		t.Fatalf("writer.Create: %v", err)
	}

	// Collection "fresh-col" is NOT enabled yet; reader calling Get/ContentRange must auto-enable on 409 and succeed.
	reader, err := NewHTTPBlobStore(HTTPBlobStoreConfig{BaseURL: ts.URL, Collection: "fresh-col"})
	if err != nil {
		t.Fatalf("NewHTTPBlobStore reader: %v", err)
	}
	gotMeta, err := reader.Get(ctx, "ws1", meta.ID)
	if err != nil || gotMeta.Size != int64(len(payload)) {
		t.Fatalf("reader.Get with 409 auto-enable: meta=%+v err=%v", gotMeta, err)
	}

	// 416 Range Not Satisfiable returns authoritative total size + empty body.
	meta416, rc416, err := reader.ContentRange(ctx, "ws1", meta.ID, int64(len(payload))+100, 10)
	if err != nil {
		t.Fatalf("ContentRange 416: %v", err)
	}
	rem, _ := io.ReadAll(rc416)
	_ = rc416.Close()
	if meta416.Size != int64(len(payload)) || len(rem) != 0 {
		t.Fatalf("unexpected 416 result: size=%d rem=%d", meta416.Size, len(rem))
	}

	// Server ignoring Range header and returning 200 OK for offset > 0 must error.
	ignoreRangeSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(payload)
	}))
	defer ignoreRangeSrv.Close()
	badStore, _ := NewHTTPBlobStore(HTTPBlobStoreConfig{BaseURL: ignoreRangeSrv.URL})
	if _, _, err := badStore.ContentRange(ctx, "ws1", meta.ID, 5, 5); err == nil {
		t.Fatal("expected error when server ignores Range for offset > 0 and returns 200 OK")
	}
}
