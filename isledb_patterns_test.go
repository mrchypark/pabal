package pabal

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

type countingRangeBlobStore struct {
	BlobStore
	rangeCalls atomic.Int64
	bytesRead  atomic.Int64
}

func (c *countingRangeBlobStore) ContentRange(ctx context.Context, ws, id string, off, length int64) (BlobMeta, io.ReadCloser, error) {
	c.rangeCalls.Add(1)
	meta, rc, err := c.BlobStore.ContentRange(ctx, ws, id, off, length)
	if err != nil {
		return meta, nil, err
	}
	return meta, &countingReadCloser{ReadCloser: rc, counter: &c.bytesRead}, nil
}

type countingReadCloser struct {
	io.ReadCloser
	counter *atomic.Int64
}

func (r *countingReadCloser) Read(p []byte) (int, error) {
	n, err := r.ReadCloser.Read(p)
	r.counter.Add(int64(n))
	return n, err
}

func TestIndexedSegmentContentRangeAndBloomZeroIO(t *testing.T) {
	srv, _, memBlobs := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Indexed Segment Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant: %v", err)
	}

	// Post 190 messages with unique bodies so 3 blocks (64 + 64 + 62) have substantial size.
	var msgIDs []string
	for i := 1; i <= 190; i++ {
		body := fmt.Sprintf("unique-payload-%04d-%s", i, makeLargeChatBody(i))
		if len(body) > MaxBodyBytes {
			body = body[:MaxBodyBytes]
		}
		ev, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, body)
		if err != nil {
			t.Fatalf("PostMessage %d: %v", i, err)
		}
		msgIDs = append(msgIDs, ev.MessageID)
	}
	seg, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, memBlobs, "owner", 190, true)
	if err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}
	if seg.BloomB64 == "" {
		t.Fatal("expected non-empty BloomB64 on sealed segment")
	}

	// Verify full blob size vs partial ContentRange read for afterSeq=150 (only 3rd block).
	meta, err := memBlobs.Get(ctx, "ws1", seg.SealedAssetID)
	if err != nil {
		t.Fatalf("blobs.Get: %v", err)
	}
	counter := &countingRangeBlobStore{BlobStore: memBlobs}

	// 1. Non-existent messageID -> Bloom filter skips segment with ZERO ContentRange calls!
	updatedRoom, err := srv.Store.GetRoomByID(ctx, room.ID)
	if err != nil {
		t.Fatalf("GetRoomByID: %v", err)
	}
	freshCache, err := NewSegmentCache(srv.Store.rhiza, DefaultArchiveConfig())
	if err != nil {
		t.Fatalf("NewSegmentCache: %v", err)
	}
	defer freshCache.Close()

	if _, err := srv.Store.GetMessageWithArchive(ctx, updatedRoom, "msg_does_not_exist_999999", owner.ParticipantID, false, counter, freshCache); err != ErrNotFound {
		t.Fatalf("expected ErrNotFound for missing cold message, got %v", err)
	}
	if gotCalls := counter.rangeCalls.Load(); gotCalls != 0 {
		t.Fatalf("expected 0 ContentRange calls via Bloom skip, got %d", gotCalls)
	}

	// 2. Partial ContentRange read for afterSeq=150 must read strictly less than full blob size.
	evtsAfter, err := freshCache.FetchSegmentEventsAfter(ctx, "ws1", seg, counter, 150)
	if err != nil {
		t.Fatalf("FetchSegmentEventsAfter: %v", err)
	}
	if len(evtsAfter) == 0 || evtsAfter[len(evtsAfter)-1].Seq != 190 {
		t.Fatalf("unexpected partial events: len=%d", len(evtsAfter))
	}
	if readBytes := counter.bytesRead.Load(); readBytes >= meta.Size {
		t.Fatalf("expected partial ContentRange read < full blob (%d), read %d bytes", meta.Size, readBytes)
	}

	// 3. Point lookup for msg #10 via FetchSegmentEventsForKey reads only matching block.
	counter.rangeCalls.Store(0)
	counter.bytesRead.Store(0)
	gotMsg, err := srv.Store.GetMessageWithArchive(ctx, updatedRoom, msgIDs[9], owner.ParticipantID, false, counter, freshCache)
	if err != nil || gotMsg.MessageID != msgIDs[9] {
		t.Fatalf("GetMessageWithArchive(msg #10): got=%+v err=%v", gotMsg, err)
	}
	if readBytes := counter.bytesRead.Load(); readBytes >= meta.Size {
		t.Fatalf("expected point lookup ContentRange read < full blob (%d), read %d bytes", meta.Size, readBytes)
	}
}

func TestWorkerLeaseFencingAndSmallSegmentCompaction(t *testing.T) {
	srv, _, blobs := newTestServer(t)
	ctx := context.Background()

	// 1. Fencing lease: pod-A acquires, pod-B is blocked, pod-A renews, after expiry pod-B acquires.
	ep1, ok, err := srv.Store.AcquireWorkerLease(ctx, "auto-archive", "pod-a", 120*time.Millisecond)
	if err != nil || !ok || ep1 != 1 {
		t.Fatalf("pod-a acquire: ep=%d ok=%v err=%v", ep1, ok, err)
	}
	if _, ok2, err2 := srv.Store.AcquireWorkerLease(ctx, "auto-archive", "pod-b", time.Minute); err2 != nil || ok2 {
		t.Fatalf("pod-b should be fenced out while pod-a holds lease: ok=%v err=%v", ok2, err2)
	}
	ep2, ok, err := srv.Store.AcquireWorkerLease(ctx, "auto-archive", "pod-a", 80*time.Millisecond)
	if err != nil || !ok || ep2 != 2 {
		t.Fatalf("pod-a renew: ep=%d ok=%v err=%v", ep2, ok, err)
	}
	time.Sleep(110 * time.Millisecond)
	ep3, ok, err := srv.Store.AcquireWorkerLease(ctx, "auto-archive", "pod-b", time.Minute)
	if err != nil || !ok || ep3 != 3 {
		t.Fatalf("pod-b takeover after expiry: ep=%d ok=%v err=%v", ep3, ok, err)
	}

	// 2. Small-segment compaction: seal 4 small segments (5 events each) -> compact into 1 segment of 20 events.
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Compaction Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		t.Fatalf("EnsureMemberParticipant: %v", err)
	}
	var oldAssets []string
	var seq int64
	for batch := 0; batch < 4; batch++ {
		for j := 0; j < 5; j++ {
			ev, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, fmt.Sprintf("batch-%d-msg-%d", batch, j))
			if err != nil {
				t.Fatalf("PostMessage: %v", err)
			}
			seq = ev.Seq
		}
		seg, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", seq, true)
		if err != nil {
			t.Fatalf("SealRoomSegmentUpTo batch %d: %v", batch, err)
		}
		oldAssets = append(oldAssets, seg.SealedAssetID)
	}

	cfg := DefaultArchiveConfig()
	cfg.CompactMinSegments = 4
	cfg.CompactSmallEventThreshold = 50
	if n := srv.Store.CompactSmallSegments(ctx, blobs, srv.SegCache, cfg); n != 1 {
		t.Fatalf("CompactSmallSegments=%d, want 1", n)
	}
	segsAfter, err := srv.Store.ListSealedSegments(ctx, room.ID)
	if err != nil || len(segsAfter) != 1 || segsAfter[0].EventCount != 20 || segsAfter[0].SeqStart != 1 || segsAfter[0].SeqEnd != 20 {
		t.Fatalf("unexpected segments after compaction: %+v err=%v", segsAfter, err)
	}
	// Superseded small blobs must be GC'd from BlobStore.
	for _, oldID := range oldAssets {
		if _, err := blobs.Get(ctx, "ws1", oldID); err != ErrNotFound {
			t.Fatalf("expected old blob %s to be deleted, err=%v", oldID, err)
		}
	}
	// All 20 messages remain readable through compacted segment.
	updatedRoom, _ := srv.Store.GetRoomByID(ctx, room.ID)
	_, msgs, maxSeq, err := srv.Store.ListEventsAfterWithArchive(ctx, updatedRoom, owner.ParticipantID, 0, false, 100, blobs, srv.SegCache)
	if err != nil || len(msgs) != 20 || maxSeq != 20 {
		t.Fatalf("post-compaction read: len=%d maxSeq=%d err=%v", len(msgs), maxSeq, err)
	}
}

func TestTier1DiskCacheAndMinSeqRYWCursor(t *testing.T) {
	srv, rs, blobs := newTestServer(t)
	ctx := context.Background()
	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Disk & RYW Room", "owner")
	if err != nil {
		t.Fatalf("CreateRoom: %v", err)
	}
	owner, _ := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	ev1, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, "disk cached message")
	if err != nil {
		t.Fatalf("PostMessage: %v", err)
	}
	seg, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", ev1.Seq, true)
	if err != nil {
		t.Fatalf("SealRoomSegmentUpTo: %v", err)
	}

	// 1. Tier-1 daramjwee filestore disk cache persists segments across fresh RAM/pod restart.
	diskDir := t.TempDir()
	diskCfg := DefaultArchiveConfig()
	diskCfg.CacheMaxBytes = 1 << 20
	diskCfg.CacheDiskDir = diskDir
	diskCfg.CacheDiskMaxBytes = 16 << 20
	diskCache, err := NewSegmentCache(rs, diskCfg)
	if err != nil {
		t.Fatalf("NewSegmentCache with Tier-1 disk: %v", err)
	}
	evts, err := diskCache.FetchSegmentEvents(ctx, "ws1", seg, blobs)
	if err != nil || len(evts) != 1 {
		t.Fatalf("warm diskCache: len=%d err=%v", len(evts), err)
	}
	diskCache.Close()

	// Open a fresh SegmentCache with empty Tier-0 RAM & empty decoded map, pointing at the same Tier-1 disk dir, with nil BlobStore.
	diskCache2, err := NewSegmentCache(rs, diskCfg)
	if err != nil {
		t.Fatalf("NewSegmentCache2 with Tier-1 disk: %v", err)
	}
	defer diskCache2.Close()

	evts2, err := diskCache2.FetchSegmentEvents(ctx, "ws1", seg, nil)
	if err != nil || len(evts2) != 1 || evts2[0].MessageID != ev1.MessageID {
		t.Fatalf("Tier-1 disk hit failed: len=%d err=%v", len(evts2), err)
	}

	// 2. X-Pabal-Seq header and min_seq / X-Pabal-Min-Seq RYW cursor.
	h := srv.Handler(true)
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/events?min_seq="+strconv.FormatInt(ev1.Seq, 10), nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("events with min_seq got %d", rec.Code)
	}
	if rec.Header().Get(SeqHeader) != strconv.FormatInt(ev1.Seq, 10) {
		t.Fatalf("X-Pabal-Seq=%q, want %d", rec.Header().Get(SeqHeader), ev1.Seq)
	}

	// Invalid min_seq -> 400 Bad Request
	badReq := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+room.ID+"/events", nil)
	badReq.Header.Set("X-Pabal-Subject", "owner")
	badReq.Header.Set(MinSeqHeader, "-5")
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("invalid min_seq got %d, want 400", badRec.Code)
	}
}
