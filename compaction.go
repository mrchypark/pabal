package pabal

import (
	"context"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
)

const fixedUTCTimeFormat = "2006-01-02T15:04:05.000000000Z"

// AcquireWorkerLease atomically acquires or renews a named background worker
// lease in Rhiza (fencing multi-pod sweep/compaction workers). Returns
// (leaseEpoch, true, nil) when acquired, or (0, false, nil) when held by another pod.
func (s *Store) AcquireWorkerLease(ctx context.Context, leaseName, holderID string, ttl time.Duration) (int64, bool, error) {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil || strings.TrimSpace(leaseName) == "" || strings.TrimSpace(holderID) == "" {
		return 0, false, ErrInvalidInput
	}
	if ttl <= 0 {
		ttl = DefaultWorkerLeaseTTL
	}
	now := time.Now().UTC()
	nowStr := now.Format(fixedUTCTimeFormat)
	expStr := now.Add(ttl).Format(fixedUTCTimeFormat)

	res, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("lease", leaseName),
		Statements: []rhiza.SQLStatement{{
			SQL: `INSERT INTO pabal_chat_worker_leases(lease_name, holder_id, lease_epoch, expires_at, updated_at)
			      VALUES(?, ?, 1, ?, ?)
			      ON CONFLICT(lease_name) DO UPDATE SET
			        holder_id = excluded.holder_id,
			        lease_epoch = pabal_chat_worker_leases.lease_epoch + 1,
			        expires_at = excluded.expires_at,
			        updated_at = excluded.updated_at
			      WHERE pabal_chat_worker_leases.expires_at <= ? OR pabal_chat_worker_leases.holder_id = ?
			      RETURNING lease_epoch`,
			Args:                 []any{leaseName, holderID, expStr, nowStr, nowStr, holderID},
			WantRows:             true,
			ExpectedReturnedRows: int64Ptr(1),
		}},
	})
	if err != nil {
		return 0, false, err
	}
	if res.Status != rhiza.MutationCommitted {
		return 0, false, nil
	}
	if len(res.Statements) == 0 || len(res.Statements[0].Rows) == 0 || len(res.Statements[0].Rows[0]) == 0 {
		return 0, false, nil
	}
	return asInt64(res.Statements[0].Rows[0][0]), true, nil
}

// CompactRoomSegments merges a contiguous run of small sealed segments in roomID
// into a single indexed PABALSEG segment with a fresh Bloom filter, atomically
// swapping metadata in Rhiza and best-effort deleting superseded blobs.
func (s *Store) CompactRoomSegments(ctx context.Context, workspaceID, roomID string, blobs BlobStore, segCache *SegmentCache, cfg ArchiveConfig) (*SealedSegment, error) {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil || blobs == nil {
		return nil, ErrInvalidInput
	}
	minSegs := cfg.CompactMinSegments
	if minSegs < 2 {
		minSegs = DefaultCompactMinSegments
	}
	smallThresh := cfg.CompactSmallEventThreshold
	if smallThresh <= 0 {
		smallThresh = DefaultCompactSmallThreshold
	}
	maxEvents := cfg.CompactMaxEvents
	if maxEvents <= smallThresh {
		maxEvents = DefaultCompactMaxEvents
	}

	segsDesc, err := s.ListSealedSegments(ctx, roomID)
	if err != nil || len(segsDesc) < minSegs {
		return nil, err
	}
	// Reverse to ascending seq order.
	segs := make([]SealedSegment, len(segsDesc))
	for i := range segsDesc {
		segs[i] = segsDesc[len(segsDesc)-1-i]
	}

	// Find first contiguous run of >= minSegs small segments fitting within maxEvents.
	var run []SealedSegment
	runEvents := 0
	for _, seg := range segs {
		if seg.EventCount >= smallThresh {
			if len(run) >= minSegs {
				break
			}
			run = run[:0]
			runEvents = 0
			continue
		}
		if len(run) > 0 && runEvents+seg.EventCount > maxEvents {
			if len(run) >= minSegs {
				break
			}
			run = run[:0]
			runEvents = 0
		}
		run = append(run, seg)
		runEvents += seg.EventCount
	}
	if len(run) < minSegs {
		return nil, nil
	}

	merged := make([]ChatEvent, 0, runEvents)
	for _, seg := range run {
		evts, fErr := segCache.FetchSegmentEvents(ctx, workspaceID, seg, blobs)
		if fErr != nil {
			return nil, fmt.Errorf("compact fetch %s: %w", seg.SegmentID, fErr)
		}
		merged = append(merged, evts...)
	}
	if len(merged) == 0 {
		return nil, nil
	}

	seqStart := merged[0].Seq
	seqEnd := merged[len(merged)-1].Seq
	encoded, bloomB64, err := encodeIndexedSegment(merged, defaultSegmentBlockEvents)
	if err != nil {
		return nil, err
	}
	filename := fmt.Sprintf("%s-%d-%d-compacted.pseg", roomID, seqStart, seqEnd)
	asset, created, err := blobs.Create(ctx, workspaceID, filename, "application/x-pabal-segment", "system:compactor", encoded, map[string]string{
		"chat_room_id": roomID,
		"seq_start":    strconv.FormatInt(seqStart, 10),
		"seq_end":      strconv.FormatInt(seqEnd, 10),
		"format":       "pseg-v1",
		"compacted":    "true",
	})
	if err != nil {
		return nil, fmt.Errorf("create compacted segment asset: %w", err)
	}

	newSegID, err := newRandomID("cseg")
	if err != nil {
		return nil, err
	}
	now := s.nowRFC3339()

	placeholders := strings.Repeat("?,", len(run))
	placeholders = placeholders[:len(placeholders)-1]
	delArgs := make([]any, 0, len(run)+1)
	delArgs = append(delArgs, roomID)
	for _, seg := range run {
		delArgs = append(delArgs, seg.SegmentID)
	}
	expectedDel := int64(len(run))

	execRes, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("compact", newSegID),
		Statements: []rhiza.SQLStatement{
			{
				SQL:                  `DELETE FROM pabal_chat_segments WHERE room_id = ? AND segment_id IN (` + placeholders + `)`,
				Args:                 delArgs,
				ExpectedRowsAffected: &expectedDel,
			},
			{
				SQL:                  `INSERT INTO pabal_chat_segments (room_id, segment_id, seq_start, seq_end, sealed_asset_id, event_count, bloom_b64, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
				Args:                 []any{roomID, newSegID, seqStart, seqEnd, asset.ID, len(merged), bloomB64, now},
				ExpectedRowsAffected: int64Ptr(1),
			},
		},
	})
	if err != nil {
		// Ambiguous execute error (timeout/transport): do not delete asset.ID because
		// Raft may still commit the swap referencing it.
		return nil, err
	}
	if execRes.Status != rhiza.MutationCommitted {
		if created {
			_ = blobs.Delete(ctx, workspaceID, asset.ID)
		}
		return nil, fmt.Errorf("%w: segment compaction conflict (%s)", ErrConflict, execRes.Status)
	}

	s.bumpRoomVersion(roomID)
	for _, oldSeg := range run {
		if oldSeg.SealedAssetID != "" && oldSeg.SealedAssetID != asset.ID {
			_ = blobs.Delete(ctx, workspaceID, oldSeg.SealedAssetID)
		}
	}
	return &SealedSegment{
		RoomID:        roomID,
		SegmentID:     newSegID,
		SeqStart:      seqStart,
		SeqEnd:        seqEnd,
		SealedAssetID: asset.ID,
		EventCount:    len(merged),
		BloomB64:      bloomB64,
		CreatedAt:     now,
	}, nil
}

// CompactSmallSegments scans rooms with >= CompactMinSegments small segments
// and compacts them. Returns the number of rooms compacted.
func (s *Store) CompactSmallSegments(ctx context.Context, blobs BlobStore, segCache *SegmentCache, cfg ArchiveConfig) int {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil || blobs == nil {
		return 0
	}
	minSegs := cfg.CompactMinSegments
	if minSegs < 2 {
		minSegs = DefaultCompactMinSegments
	}
	smallThresh := cfg.CompactSmallEventThreshold
	if smallThresh <= 0 {
		smallThresh = DefaultCompactSmallThreshold
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT s.room_id, r.workspace_id
		      FROM pabal_chat_segments s
		      JOIN pabal_chat_rooms r ON r.id = s.room_id
		      WHERE r.status != 'deleted' AND s.event_count < ?
		      GROUP BY s.room_id, r.workspace_id
		      HAVING COUNT(*) >= ?`,
		Args:        []any{smallThresh, minSegs},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return 0
	}
	compacted := 0
	for _, row := range res.Rows {
		if len(row) < 2 {
			continue
		}
		roomID := asString(row[0])
		wsID := asString(row[1])
		if seg, err := s.CompactRoomSegments(ctx, wsID, roomID, blobs, segCache, cfg); err == nil && seg != nil {
			compacted++
		}
	}
	return compacted
}

func runFencedArchiveTick(ctx context.Context, store *Store, blobs BlobStore, segCache *SegmentCache, cfg ArchiveConfig, holderID string) {
	leaseTTL := cfg.WorkerLeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = DefaultWorkerLeaseTTL
	}
	_, acquired, err := store.AcquireWorkerLease(ctx, "auto-archive", holderID, leaseTTL)
	if err != nil || !acquired {
		return
	}
	if n := store.SweepAutoArchiveSegments(ctx, blobs, cfg); n > 0 {
		log.Printf("pabal auto-archive sealed %d room segment(s)", n)
	}
	if c := store.CompactSmallSegments(ctx, blobs, segCache, cfg); c > 0 {
		log.Printf("pabal auto-archive compacted %d room(s)", c)
	}
}
