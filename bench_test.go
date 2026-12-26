package pabal

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
)

func makeLargeChatBody(idx int) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "## Incident & Architecture Review #%d\n\n", idx)
	sb.WriteString("안녕하세요 팀 여러분. 이번 배포에서 채팅 백엔드 전송 크기와 응답 속도를 점검한 결과입니다.\n")
	sb.WriteString("주요 병목 지점은 대용량 텍스트 바디의 직렬화, 중복 전송, 그리고 아카이브 세그먼트 디코딩입니다.\n\n")
	for j := 0; j < 12; j++ {
		fmt.Fprintf(&sb, "- [항목 %d.%d] `GET /api/v1/workspaces/ws1/chats/{room}/events` 응답에서 동일한 메시지 본문이 `events[].payload_json`과 `messages[].body`에 중복 포함되어 네트워크 대역폭을 크게 소모하고 있습니다.\n", idx, j)
	}
	sb.WriteString("\n```go\nfunc handleEvents(w http.ResponseWriter, r *http.Request) {\n\t// Large payload serialization & compression benchmark sample\n\twriteJSON(w, r, http.StatusOK, resp)\n}\n```\n")
	s := sb.String()
	if len(s) > MaxBodyBytes {
		return s[:MaxBodyBytes]
	}
	return s
}

func setupLargeChatBench(b *testing.B, msgCount int, sealCold bool) (*Server, string, *MemBlobStore) {
	b.Helper()
	ctx := context.Background()
	rs, err := OpenLocalRhiza(ctx, filepath.Join(b.TempDir(), "rhiza"))
	if err != nil {
		b.Fatalf("OpenLocalRhiza: %v", err)
	}
	b.Cleanup(func() { _ = rs.Close() })

	blobs := NewMemBlobStore()
	srv, err := NewServer(ServerConfig{
		Rhiza:      rs,
		Blobs:      blobs,
		Authorizer: TrustedHeaderAuthorizer{},
	})
	if err != nil {
		b.Fatalf("NewServer: %v", err)
	}
	b.Cleanup(srv.Close)

	room, _, _, err := srv.Store.CreateRoom(ctx, "ws1", "Large Text Bench Room", "owner")
	if err != nil {
		b.Fatalf("CreateRoom: %v", err)
	}
	owner, err := srv.Store.EnsureMemberParticipant(ctx, "ws1", room.ID, "owner", "Owner")
	if err != nil {
		b.Fatalf("EnsureMemberParticipant: %v", err)
	}
	for i := 0; i < msgCount; i++ {
		ev, err := srv.Store.PostMessage(ctx, room.ID, owner.ParticipantID, makeLargeChatBody(i))
		if err != nil {
			b.Fatalf("PostMessage %d: %v", i, err)
		}
		if i%5 == 0 {
			_, _, _ = srv.Store.ToggleReaction(ctx, room.ID, ev.MessageID, owner.ParticipantID, "👍", false)
		}
	}
	if sealCold {
		if _, err := srv.Store.SealRoomSegmentUpTo(ctx, "ws1", room.ID, blobs, "owner", int64(msgCount), true); err != nil {
			b.Fatalf("SealRoomSegmentUpTo: %v", err)
		}
	}
	return srv, room.ID, blobs
}

func BenchmarkEventsHTTPHot(b *testing.B) {
	srv, roomID, _ := setupLargeChatBench(b, 200, false)
	h := srv.Handler(true)
	path := "/api/v1/workspaces/ws1/chats/" + roomID + "/events"

	// Measure raw vs zstd wire size
	reqRaw := httptest.NewRequest(http.MethodGet, path, nil)
	reqRaw.Header.Set("X-Pabal-Subject", "owner")
	recRaw := httptest.NewRecorder()
	h.ServeHTTP(recRaw, reqRaw)
	rawBytes := recRaw.Body.Len()

	reqZ := httptest.NewRequest(http.MethodGet, path, nil)
	reqZ.Header.Set("X-Pabal-Subject", "owner")
	reqZ.Header.Set("Accept-Encoding", "zstd, gzip")
	recZ := httptest.NewRecorder()
	h.ServeHTTP(recZ, reqZ)
	if recZ.Code != http.StatusOK {
		b.Fatalf("status=%d body=%s", recZ.Code, recZ.Body.String())
	}
	wireBytes := recZ.Body.Len()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Pabal-Subject", "owner")
		req.Header.Set("Accept-Encoding", "zstd, gzip")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status=%d", rec.Code)
		}
	}
	b.ReportMetric(float64(rawBytes), "raw_bytes")
	b.ReportMetric(float64(wireBytes), "wire_bytes")
	if wireBytes > 0 {
		b.ReportMetric(float64(rawBytes)/float64(wireBytes), "size_x")
	}
}

func BenchmarkEventsHTTPHotETag304(b *testing.B) {
	srv, roomID, _ := setupLargeChatBench(b, 200, false)
	h := srv.Handler(true)
	path := "/api/v1/workspaces/ws1/chats/" + roomID + "/events"

	req0 := httptest.NewRequest(http.MethodGet, path, nil)
	req0.Header.Set("X-Pabal-Subject", "owner")
	req0.Header.Set("Accept-Encoding", "zstd")
	rec0 := httptest.NewRecorder()
	h.ServeHTTP(rec0, req0)
	etag := rec0.Header().Get("ETag")

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Pabal-Subject", "owner")
		req.Header.Set("If-None-Match", etag)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotModified {
			b.Fatalf("status=%d", rec.Code)
		}
	}
	b.ReportMetric(0, "wire_bytes")
}

func BenchmarkEventsHTTPColdArchive(b *testing.B) {
	srv, roomID, blobs := setupLargeChatBench(b, 200, true)
	h := srv.Handler(true)
	path := "/api/v1/workspaces/ws1/chats/" + roomID + "/events"

	var blobBytes int64
	blobs.mu.RLock()
	for _, entry := range blobs.blobs {
		blobBytes += entry.meta.Size
	}
	blobs.mu.RUnlock()

	reqRaw := httptest.NewRequest(http.MethodGet, path, nil)
	reqRaw.Header.Set("X-Pabal-Subject", "owner")
	recRaw := httptest.NewRecorder()
	h.ServeHTTP(recRaw, reqRaw)
	rawBytes := recRaw.Body.Len()

	reqZ := httptest.NewRequest(http.MethodGet, path, nil)
	reqZ.Header.Set("X-Pabal-Subject", "owner")
	reqZ.Header.Set("Accept-Encoding", "zstd, gzip")
	recZ := httptest.NewRecorder()
	h.ServeHTTP(recZ, reqZ)
	if recZ.Code != http.StatusOK {
		b.Fatalf("status=%d", recZ.Code)
	}
	wireBytes := recZ.Body.Len()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Pabal-Subject", "owner")
		req.Header.Set("Accept-Encoding", "zstd, gzip")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status=%d", rec.Code)
		}
	}
	b.ReportMetric(float64(blobBytes), "blob_bytes")
	b.ReportMetric(float64(rawBytes), "raw_bytes")
	b.ReportMetric(float64(wireBytes), "wire_bytes")
	if wireBytes > 0 {
		b.ReportMetric(float64(rawBytes)/float64(wireBytes), "size_x")
	}
}

func BenchmarkColdSegmentFetch(b *testing.B) {
	srv, roomID, blobs := setupLargeChatBench(b, 200, true)
	ctx := context.Background()
	segs, err := srv.Store.ListSealedSegments(ctx, roomID)
	if err != nil || len(segs) == 0 {
		b.Fatalf("ListSealedSegments: %v", err)
	}
	evts, err := srv.SegCache.FetchSegmentEvents(ctx, "ws1", segs[0], blobs)
	if err != nil || len(evts) == 0 {
		b.Fatalf("FetchSegmentEvents: len=%d err=%v", len(evts), err)
	}
	peerReq := httptest.NewRequest(http.MethodGet, InternalCachePathPrefix+segs[0].SegmentID, nil)
	peerRec := httptest.NewRecorder()
	srv.SegCache.ServeInternalCache(peerRec, peerReq)
	peerBytes := peerRec.Body.Len()

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		evts, err := srv.SegCache.FetchSegmentEvents(ctx, "ws1", segs[0], blobs)
		if err != nil || len(evts) == 0 {
			b.Fatalf("FetchSegmentEvents: %v", err)
		}
	}
	b.ReportMetric(float64(peerBytes), "peer_bytes")
}

type discardResponseWriter struct {
	hdr    http.Header
	status int
	n      int
}

func (d *discardResponseWriter) Header() http.Header { return d.hdr }
func (d *discardResponseWriter) WriteHeader(s int)   { d.status = s }
func (d *discardResponseWriter) Write(p []byte) (int, error) {
	d.n += len(p)
	return len(p), nil
}

func BenchmarkEventsHTTPCompactPreview(b *testing.B) {
	srv, roomID, _ := setupLargeChatBench(b, 200, false)
	h := srv.Handler(true)
	path := "/api/v1/workspaces/ws1/chats/" + roomID + "/events?format=compact&max_body_bytes=128"

	// Measure raw full vs compact+preview+zstd
	reqFull := httptest.NewRequest(http.MethodGet, "/api/v1/workspaces/ws1/chats/"+roomID+"/events", nil)
	reqFull.Header.Set("X-Pabal-Subject", "owner")
	recFull := httptest.NewRecorder()
	h.ServeHTTP(recFull, reqFull)
	fullRawBytes := recFull.Body.Len()

	reqWarm := httptest.NewRequest(http.MethodGet, path, nil)
	reqWarm.Header.Set("X-Pabal-Subject", "owner")
	reqWarm.Header.Set("Accept-Encoding", "zstd")
	recWarm := httptest.NewRecorder()
	h.ServeHTTP(recWarm, reqWarm)
	if recWarm.Code != http.StatusOK {
		b.Fatalf("status=%d body=%s", recWarm.Code, recWarm.Body.String())
	}
	wireBytes := recWarm.Body.Len()

	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Accept-Encoding", "zstd")
	dw := &discardResponseWriter{hdr: make(http.Header, 8)}

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		clear(dw.hdr)
		dw.status = 0
		dw.n = 0
		h.ServeHTTP(dw, req)
		if dw.status != http.StatusOK {
			b.Fatalf("status=%d", dw.status)
		}
	}
	b.ReportMetric(float64(fullRawBytes), "full_raw_bytes")
	b.ReportMetric(float64(wireBytes), "wire_bytes")
	if wireBytes > 0 {
		b.ReportMetric(float64(fullRawBytes)/float64(wireBytes), "size_x")
	}
}

func BenchmarkEventsHTTPHandlerDirect(b *testing.B) {
	srv, roomID, _ := setupLargeChatBench(b, 200, false)
	h := srv.Handler(true)
	path := "/api/v1/workspaces/ws1/chats/" + roomID + "/events"

	req := httptest.NewRequest(http.MethodGet, path, nil)
	req.Header.Set("X-Pabal-Subject", "owner")
	req.Header.Set("Accept-Encoding", "zstd")
	dw := &discardResponseWriter{hdr: make(http.Header, 8)}
	// Warm
	h.ServeHTTP(dw, req)
	wireBytes := dw.n

	b.ResetTimer()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		clear(dw.hdr)
		dw.status = 0
		dw.n = 0
		h.ServeHTTP(dw, req)
		if dw.status != http.StatusOK {
			b.Fatalf("status=%d", dw.status)
		}
	}
	b.ReportMetric(float64(wireBytes), "wire_bytes")
}
