package pabal

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mrchypark/rhiza"
)

// AlertDispatcher dispatches asynchronous notification records for committed chat
// events without duplicating message body text into external event streams.
type AlertDispatcher interface {
	DispatchChatAlert(ctx context.Context, room Room, evt ChatEvent, recipients []Participant)
}

// WebhookAlertDispatcher posts lightweight alert metadata (room_id, seq, recipient_ids)
// to a configured webhook URL and/or EventSink.
type WebhookAlertDispatcher struct {
	Sink       EventSink
	WebhookURL string
	HTTPClient *http.Client
}

func (d *WebhookAlertDispatcher) DispatchChatAlert(ctx context.Context, room Room, evt ChatEvent, recipients []Participant) {
	if d == nil || len(recipients) == 0 {
		return
	}
	recipientIDs := make([]string, 0, len(recipients))
	for _, p := range recipients {
		opID := fmt.Sprintf("chat:alert:%s:%d:%s", room.ID, evt.Seq, p.ParticipantID)
		if d.Sink != nil {
			_ = d.Sink.Emit(ctx, LifecycleEvent{
				EventType:   "chat.alert.triggered",
				WorkspaceID: room.WorkspaceID,
				RoomID:      room.ID,
				Actor:       p.ParticipantID,
				OperationID: opID,
				CreatedAt:   time.Now().UTC(),
			})
		}
		recipientIDs = append(recipientIDs, p.ParticipantID)
	}
	hookURL := strings.TrimSpace(d.WebhookURL)
	if hookURL == "" {
		hookURL = strings.TrimSpace(os.Getenv("PABAL_ALERT_WEBHOOK_URL"))
	}
	if hookURL == "" || len(recipientIDs) == 0 {
		return
	}
	payload, err := marshalJSONFast(map[string]any{
		"event_type":    "chat.alert.triggered",
		"room_id":       room.ID,
		"seq":           evt.Seq,
		"recipient_ids": recipientIDs,
	})
	if err != nil {
		return
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hookURL, bytes.NewReader(payload))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	hc := d.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 3 * time.Second}
	}
	if resp, err := hc.Do(req); err == nil {
		_ = resp.Body.Close()
	}
}

// ListAlertTargets returns active participants whose notification policy matches evt.
func (s *Store) ListAlertTargets(ctx context.Context, roomID string, evt ChatEvent) ([]Participant, error) {
	resp, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT participant_id, kind, party_id, COALESCE(principal_ref, ''), display_name, role, COALESCE(notification_policy, 'all_messages'), COALESCE(last_read_seq, 0) FROM pabal_chat_participants WHERE room_id = ? AND revoked_at = ''`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil || len(resp.Rows) == 0 {
		return nil, err
	}
	var targets []Participant
	for _, row := range resp.Rows {
		if len(row) < 8 {
			continue
		}
		p := Participant{
			RoomID:             roomID,
			ParticipantID:      asString(row[0]),
			Kind:               ParticipantKind(asString(row[1])),
			PartyID:            asString(row[2]),
			PrincipalRef:       asString(row[3]),
			DisplayName:        asString(row[4]),
			Role:               ParticipantRole(asString(row[5])),
			NotificationPolicy: NotificationPolicy(asString(row[6])),
			LastReadSeq:        asInt64(row[7]),
		}
		if ShouldNotifyEvent(p.NotificationPolicy, evt, p.ParticipantID, p.DisplayName) {
			targets = append(targets, p)
		}
	}
	return targets, nil
}

// SealRoomSegment seals all unsealed events in roomID into BlobStore as NDJSON.
func (s *Store) SealRoomSegment(ctx context.Context, workspaceID, roomID string, blobs BlobStore, actor string) (SealedSegment, error) {
	return s.SealRoomSegmentUpTo(ctx, workspaceID, roomID, blobs, actor, 0, false)
}

// SealRoomSegmentUpTo seals unsealed events up to maxSeqToSeal (0 = all unsealed)
// into BlobStore as immutable NDJSON. When evictHot is true, sealed rows are
// evicted from hot Rhiza tables and evicted_through_seq is advanced.
func (s *Store) SealRoomSegmentUpTo(ctx context.Context, workspaceID, roomID string, blobs BlobStore, actor string, maxSeqToSeal int64, evictHot bool) (SealedSegment, error) {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil || blobs == nil {
		return SealedSegment{}, fmt.Errorf("%w: store or blob store unavailable", ErrInvalidInput)
	}
	room, err := s.GetRoomByID(ctx, roomID)
	if err != nil {
		return SealedSegment{}, err
	}
	if room.WorkspaceID != workspaceID {
		return SealedSegment{}, fmt.Errorf("%w: workspace mismatch", ErrForbidden)
	}
	afterSeq, err := s.maxSealedSeq(ctx, roomID)
	if err != nil {
		return SealedSegment{}, err
	}
	if maxSeqToSeal > 0 && maxSeqToSeal <= afterSeq {
		return SealedSegment{}, fmt.Errorf("%w: no unsealed events in range", ErrNotFound)
	}

	qSQL := `SELECT event_id, room_id, seq, kind, visibility, COALESCE(participant_id, ''), COALESCE(message_id, ''), COALESCE(parent_message_id, ''), payload_json, created_at FROM pabal_chat_events WHERE room_id = ? AND seq > ?`
	qArgs := []any{roomID, afterSeq}
	if maxSeqToSeal > 0 {
		qSQL += ` AND seq <= ?`
		qArgs = append(qArgs, maxSeqToSeal)
	}
	qSQL += ` ORDER BY seq ASC`
	evResp, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         qSQL,
		Args:        qArgs,
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return SealedSegment{}, err
	}
	if len(evResp.Rows) == 0 {
		return SealedSegment{}, fmt.Errorf("%w: no unsealed events", ErrNotFound)
	}

	evts := make([]ChatEvent, 0, len(evResp.Rows))
	for _, row := range evResp.Rows {
		if len(row) < 10 {
			continue
		}
		evts = append(evts, ChatEvent{
			EventID:         asString(row[0]),
			RoomID:          asString(row[1]),
			Seq:             asInt64(row[2]),
			Kind:            EventKind(asString(row[3])),
			Visibility:      Visibility(asString(row[4])),
			ParticipantID:   asString(row[5]),
			MessageID:       asString(row[6]),
			ParentMessageID: asString(row[7]),
			PayloadJSON:     asString(row[8]),
			CreatedAt:       asString(row[9]),
		})
	}
	if len(evts) == 0 {
		return SealedSegment{}, fmt.Errorf("%w: no unsealed events", ErrNotFound)
	}
	seqStart := evts[0].Seq
	seqEnd := evts[len(evts)-1].Seq
	count := len(evts)

	encoded, bloomB64, err := encodeIndexedSegment(evts, defaultSegmentBlockEvents)
	if err != nil {
		return SealedSegment{}, err
	}
	filename := fmt.Sprintf("%s-%d-%d.pseg", roomID, seqStart, seqEnd)
	asset, _, err := blobs.Create(ctx, workspaceID, filename, "application/x-pabal-segment", actor, encoded, map[string]string{
		"chat_room_id": roomID,
		"seq_start":    strconv.FormatInt(seqStart, 10),
		"seq_end":      strconv.FormatInt(seqEnd, 10),
		"format":       "pseg-v1",
		"encoding":     "zstd",
	})
	if err != nil {
		return SealedSegment{}, fmt.Errorf("create cold segment asset: %w", err)
	}

	segID, err := newRandomID("cseg")
	if err != nil {
		return SealedSegment{}, err
	}
	now := s.nowRFC3339()
	stmts := []rhiza.SQLStatement{
		{
			SQL:                  `INSERT INTO pabal_chat_segments (room_id, segment_id, seq_start, seq_end, sealed_asset_id, event_count, bloom_b64, created_at) SELECT ?, ?, ?, ?, ?, ?, ?, ? WHERE NOT EXISTS (SELECT 1 FROM pabal_chat_segments WHERE room_id = ? AND seq_end >= ?)`,
			Args:                 []any{roomID, segID, seqStart, seqEnd, asset.ID, count, bloomB64, now, roomID, seqEnd},
			ExpectedRowsAffected: int64Ptr(1),
		},
	}
	if evictHot {
		stmts = append(stmts,
			rhiza.SQLStatement{SQL: `DELETE FROM pabal_chat_events WHERE room_id = ? AND seq <= ?`, Args: []any{roomID, seqEnd}},
			rhiza.SQLStatement{SQL: `DELETE FROM pabal_chat_messages_view WHERE room_id = ? AND last_seq <= ?`, Args: []any{roomID, seqEnd}},
			rhiza.SQLStatement{SQL: `UPDATE pabal_chat_rooms SET evicted_through_seq = MAX(evicted_through_seq, ?) WHERE id = ?`, Args: []any{seqEnd, roomID}},
		)
	}
	execResp, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID:  requestID("seal", segID),
		Statements: stmts,
	})
	if err != nil {
		return SealedSegment{}, err
	}
	if execResp.Status != rhiza.MutationCommitted {
		return SealedSegment{}, fmt.Errorf("%w: segment seal conflict (%s)", ErrConflict, execResp.Status)
	}
	s.bumpRoomVersion(roomID)
	s.emit(ctx, "chat.segment.sealed", workspaceID, roomID, actor, fmt.Sprintf("chat:seal:%s:%d:%d", roomID, seqStart, seqEnd))

	var transcript bytes.Buffer
	for _, row := range evResp.Rows {
		if len(row) < 10 {
			continue
		}
		fmt.Fprintf(&transcript, "[seq=%d %s] %s: %s\n", asInt64(row[2]), asString(row[3]), asString(row[5]), asString(row[8]))
	}
	if transcript.Len() > 0 {
		_ = blobs.PutDerivative(ctx, workspaceID, asset.ID, "transcript", "text/plain", actor, transcript.Bytes())
	}

	return SealedSegment{
		RoomID:        roomID,
		SegmentID:     segID,
		SeqStart:      seqStart,
		SeqEnd:        seqEnd,
		SealedAssetID: asset.ID,
		EventCount:    count,
		BloomB64:      bloomB64,
		CreatedAt:     now,
	}, nil
}

func (s *Store) ListSealedSegments(ctx context.Context, roomID string) ([]SealedSegment, error) {
	resp, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT room_id, segment_id, seq_start, seq_end, sealed_asset_id, event_count, COALESCE(bloom_b64, ''), created_at FROM pabal_chat_segments WHERE room_id = ? ORDER BY seq_end DESC`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil || len(resp.Rows) == 0 {
		return nil, err
	}
	out := make([]SealedSegment, 0, len(resp.Rows))
	for _, row := range resp.Rows {
		if len(row) < 8 {
			continue
		}
		out = append(out, SealedSegment{
			RoomID:        asString(row[0]),
			SegmentID:     asString(row[1]),
			SeqStart:      asInt64(row[2]),
			SeqEnd:        asInt64(row[3]),
			SealedAssetID: asString(row[4]),
			EventCount:    int(asInt64(row[5])),
			BloomB64:      asString(row[6]),
			CreatedAt:     asString(row[7]),
		})
	}
	return out, nil
}

// ArchiveRoom seals remaining unsealed events to BlobStore, evicts hot rows,
// and marks the room archived (completely read-only until unarchived).
func (s *Store) ArchiveRoom(ctx context.Context, workspaceID, roomID string, blobs BlobStore, actor string) (Room, *SealedSegment, error) {
	room, err := s.GetRoom(ctx, workspaceID, roomID)
	if err != nil {
		return Room{}, nil, err
	}
	if room.Status == RoomArchived {
		return room, nil, nil
	}
	var sealed *SealedSegment
	if blobs != nil {
		seg, sErr := s.SealRoomSegmentUpTo(ctx, workspaceID, roomID, blobs, actor, 0, true)
		if sErr == nil {
			sealed = &seg
		} else if !errors.Is(sErr, ErrNotFound) {
			return Room{}, nil, sErr
		}
	}
	now := s.nowRFC3339()
	execResp, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("archive", roomID),
		Statements: []rhiza.SQLStatement{
			{
				SQL:                  `UPDATE pabal_chat_rooms SET status = ?, archived_at = ?, evicted_through_seq = MAX(evicted_through_seq, last_seq) WHERE workspace_id = ? AND id = ? AND status = 'open'`,
				Args:                 []any{string(RoomArchived), now, workspaceID, roomID},
				ExpectedRowsAffected: int64Ptr(1),
			},
			{SQL: `DELETE FROM pabal_chat_events WHERE room_id = ?`, Args: []any{roomID}},
			{SQL: `DELETE FROM pabal_chat_messages_view WHERE room_id = ?`, Args: []any{roomID}},
		},
	})
	if err != nil {
		return Room{}, nil, err
	}
	if execResp.Status != rhiza.MutationCommitted {
		return Room{}, nil, fmt.Errorf("%w: archive room rejected (%s)", ErrConflict, execResp.ErrorCode)
	}
	s.bumpRoomVersion(roomID)
	s.emit(ctx, "chat.room.archived", workspaceID, roomID, actor, "chat:room:archive:"+roomID)
	updated, err := s.GetRoom(ctx, workspaceID, roomID)
	return updated, sealed, err
}

// UnarchiveRoom reopens an archived room and increments session_epoch so external
// agent sessions do not reuse stale pre-archive context. Previously sealed
// messages remain permanently non-editable.
func (s *Store) UnarchiveRoom(ctx context.Context, workspaceID, roomID, actor string) (Room, error) {
	room, err := s.GetRoom(ctx, workspaceID, roomID)
	if err != nil {
		return Room{}, err
	}
	if room.Status == RoomOpen {
		return room, nil
	}
	if room.Status != RoomArchived {
		return Room{}, fmt.Errorf("%w: room cannot be unarchived from status %q", ErrConflict, room.Status)
	}
	execResp, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("unarchive", roomID),
		Statements: []rhiza.SQLStatement{{
			SQL:                  `UPDATE pabal_chat_rooms SET status = ?, archived_at = '', session_epoch = session_epoch + 1 WHERE workspace_id = ? AND id = ? AND status = 'archived'`,
			Args:                 []any{string(RoomOpen), workspaceID, roomID},
			ExpectedRowsAffected: int64Ptr(1),
		}},
	})
	if err != nil {
		return Room{}, err
	}
	if execResp.Status != rhiza.MutationCommitted {
		return Room{}, fmt.Errorf("%w: unarchive room rejected (%s)", ErrConflict, execResp.ErrorCode)
	}
	s.bumpRoomVersion(roomID)
	s.emit(ctx, "chat.room.unarchived", workspaceID, roomID, actor, "chat:room:unarchive:"+roomID)
	return s.GetRoom(ctx, workspaceID, roomID)
}

// SoftDeleteRoom marks a room deleted (appearing fully deleted to users) while
// retaining backend records for audit, revoking all invites and guest tokens.
func (s *Store) SoftDeleteRoom(ctx context.Context, workspaceID, roomID, actor string) ([]string, error) {
	if _, err := s.GetRoom(ctx, workspaceID, roomID); err != nil {
		return nil, err
	}
	var revokedParts []string
	if qRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT participant_id FROM pabal_chat_participants WHERE room_id = ? AND revoked_at = ''`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	}); err == nil {
		for _, r := range qRes.Rows {
			revokedParts = append(revokedParts, asString(r[0]))
		}
	}
	now := s.nowRFC3339()
	execResp, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("delete-room", roomID),
		Statements: []rhiza.SQLStatement{
			{
				SQL:                  `UPDATE pabal_chat_rooms SET status = ?, deleted_at = ? WHERE workspace_id = ? AND id = ? AND status != 'deleted'`,
				Args:                 []any{string(RoomDeleted), now, workspaceID, roomID},
				ExpectedRowsAffected: int64Ptr(1),
			},
			{SQL: `UPDATE pabal_chat_invites SET revoked_at = ? WHERE room_id = ? AND revoked_at = ''`, Args: []any{now, roomID}},
			{SQL: `UPDATE pabal_chat_participants SET revoked_at = ?, guest_token_hash = '' WHERE room_id = ? AND kind IN ('guest', 'external_org') AND revoked_at = ''`, Args: []any{now, roomID}},
		},
	})
	if err != nil {
		return nil, err
	}
	if execResp.Status != rhiza.MutationCommitted {
		return nil, fmt.Errorf("%w: delete room rejected (%s)", ErrConflict, execResp.ErrorCode)
	}
	s.bumpRoomVersion(roomID)
	s.emit(ctx, "chat.room.deleted", workspaceID, roomID, actor, "chat:room:delete:"+roomID)
	return revokedParts, nil
}

func (s *Store) ListSoftDeletedMessages(ctx context.Context, roomID string) (map[string]string, error) {
	out := make(map[string]string)
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT message_id, deleted_at FROM pabal_chat_deleted_messages WHERE room_id = ?`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return out, err
	}
	for _, r := range res.Rows {
		if len(r) >= 2 {
			out[asString(r[0])] = asString(r[1])
		}
	}
	return out, nil
}

func (s *Store) ListHiddenMessageIDs(ctx context.Context, roomID, participantID string) (map[string]bool, error) {
	out := make(map[string]bool)
	if participantID == "" {
		return out, nil
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT message_id FROM pabal_chat_hidden_messages WHERE room_id = ? AND participant_id = ?`,
		Args:        []any{roomID, participantID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return out, err
	}
	for _, r := range res.Rows {
		if len(r) >= 1 {
			out[asString(r[0])] = true
		}
	}
	return out, nil
}

// DeleteMessageWithArchive supports soft-deleting both hot messages and messages
// already evicted to cold segments (when the room is open).
func (s *Store) DeleteMessageWithArchive(ctx context.Context, roomID, participantID string, role ParticipantRole, messageID string, blobs BlobStore, segCache *SegmentCache) (ChatEvent, error) {
	evt, err := s.DeleteMessage(ctx, roomID, participantID, role, messageID)
	if !errors.Is(err, ErrNotFound) {
		return evt, err
	}
	room, rErr := s.GetRoomByID(ctx, roomID)
	if rErr != nil {
		return ChatEvent{}, rErr
	}
	if room.Status == RoomArchived {
		return ChatEvent{}, ErrRoomArchived
	}
	if room.Status != RoomOpen || room.EvictedThroughSeq <= 0 {
		return ChatEvent{}, ErrNotFound
	}
	softDeletes, _ := s.ListSoftDeletedMessages(ctx, roomID)
	if softDeletes[messageID] != "" {
		return ChatEvent{}, ErrAlreadyDeleted
	}
	segs, sErr := s.ListSealedSegments(ctx, roomID)
	if sErr != nil || len(segs) == 0 {
		return ChatEvent{}, ErrNotFound
	}
	var foundAuthor string
	msgKey := bloomMessageKey(messageID)
	for _, seg := range segs {
		evts, fErr := segCache.FetchSegmentEventsForKey(ctx, room.WorkspaceID, seg, blobs, msgKey)
		if fErr != nil {
			continue
		}
		for _, e := range evts {
			if e.MessageID == messageID && (e.Kind == KindPost || e.Kind == KindAttach) {
				foundAuthor = e.ParticipantID
				break
			}
		}
		if foundAuthor != "" {
			break
		}
	}
	if foundAuthor == "" {
		return ChatEvent{}, ErrNotFound
	}
	if foundAuthor != participantID && role != RoleOwner {
		return ChatEvent{}, ErrForbidden
	}
	eventID, err := newRandomID("cevt")
	if err != nil {
		return ChatEvent{}, err
	}
	payloadBytes, _ := marshalJSONFast(DeletePayload{Reason: "user_deleted"})
	now := s.nowRFC3339()
	seq, err := s.allocateSeqAndExec(ctx, roomID, eventID, []rhiza.SQLStatement{{
		SQL:  `INSERT OR REPLACE INTO pabal_chat_deleted_messages(room_id,message_id,deleted_by,deleted_at,reason) VALUES(?,?,?,?,?)`,
		Args: []any{roomID, messageID, participantID, now, "user_deleted"},
	}}, eventID, messageID, "", participantID, KindDelete, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		return ChatEvent{}, err
	}
	return ChatEvent{
		RoomID: roomID, Seq: seq, EventID: eventID, MessageID: messageID,
		ParticipantID: participantID, Kind: KindDelete, Visibility: VisibilityShared,
		PayloadJSON: string(payloadBytes), CreatedAt: now,
	}, nil
}

// ListEventsAfterWithArchive transparently merges archived cold segments (via
// daramjwee + Rhiza peer cache + BlobStore passthrough) with hot Rhiza rows.
func (s *Store) ListEventsAfterWithArchive(ctx context.Context, room Room, viewerParticipantID string, afterSeq int64, sharedOnly bool, limit int, blobs BlobStore, segCache *SegmentCache) ([]ChatEvent, []MessageView, int64, error) {
	return s.ListEventsAfterWithArchiveOptions(ctx, room, viewerParticipantID, afterSeq, sharedOnly, limit, blobs, segCache, true, true)
}

// ListEventsAfterWithArchiveOptions merges archived cold segments with hot rows,
// skipping unneeded event or message queries when includeEvents or includeMessages is false.
func (s *Store) ListEventsAfterWithArchiveOptions(ctx context.Context, room Room, viewerParticipantID string, afterSeq int64, sharedOnly bool, limit int, blobs BlobStore, segCache *SegmentCache, includeEvents, includeMessages bool) ([]ChatEvent, []MessageView, int64, error) {
	if limit <= 0 || limit > DefaultEventPageLimit {
		limit = DefaultEventPageLimit
	}
	if !includeEvents && !includeMessages {
		includeEvents = true
		includeMessages = true
	}
	if room.EvictedThroughSeq <= 0 || afterSeq >= room.EvictedThroughSeq {
		return s.ListEventsAfterWithOptions(ctx, room.ID, viewerParticipantID, afterSeq, sharedOnly, limit, includeEvents, includeMessages)
	}
	segs, err := s.ListSealedSegments(ctx, room.ID)
	if err != nil {
		return s.ListEventsAfterWithOptions(ctx, room.ID, viewerParticipantID, afterSeq, sharedOnly, limit, includeEvents, includeMessages)
	}
	var coldEvents []ChatEvent
	for i := len(segs) - 1; i >= 0; i-- {
		seg := segs[i]
		if seg.SeqEnd <= afterSeq || seg.SeqStart > room.EvictedThroughSeq {
			continue
		}
		evts, fErr := segCache.FetchSegmentEventsAfter(ctx, room.WorkspaceID, seg, blobs, afterSeq)
		if fErr != nil {
			return nil, nil, 0, fmt.Errorf("fetch cold segment %s: %w", seg.SegmentID, fErr)
		}
		for _, ev := range evts {
			if ev.Seq <= afterSeq || (sharedOnly && ev.Visibility != VisibilityShared) {
				continue
			}
			coldEvents = append(coldEvents, ev)
			if len(coldEvents) >= limit {
				break
			}
		}
		if len(coldEvents) >= limit {
			break
		}
	}

	var coldMsgs []MessageView
	if includeMessages && len(coldEvents) > 0 {
		softDeletes, sdErr := s.ListSoftDeletedMessages(ctx, room.ID)
		if sdErr != nil {
			return nil, nil, 0, sdErr
		}
		hidden, hErr := s.ListHiddenMessageIDs(ctx, room.ID, viewerParticipantID)
		if hErr != nil {
			return nil, nil, 0, hErr
		}
		coldMsgs = projectSegmentEventsToMessages(coldEvents, softDeletes, hidden, sharedOnly)
	}

	var (
		hotEvts []ChatEvent
		hotMsgs []MessageView
	)
	if len(coldEvents) < limit {
		var hErr error
		hotEvts, hotMsgs, _, hErr = s.ListEventsAfterWithOptions(ctx, room.ID, viewerParticipantID, afterSeq, sharedOnly, limit-len(coldEvents), includeEvents, includeMessages)
		if hErr != nil {
			return nil, nil, 0, hErr
		}
	}

	var mergedEvts []ChatEvent
	if includeEvents {
		seenSeq := make(map[int64]struct{}, len(coldEvents)+len(hotEvts))
		mergedEvts = make([]ChatEvent, 0, len(coldEvents)+len(hotEvts))
		for _, ev := range coldEvents {
			if _, dup := seenSeq[ev.Seq]; dup {
				continue
			}
			seenSeq[ev.Seq] = struct{}{}
			mergedEvts = append(mergedEvts, ev)
		}
		for _, ev := range hotEvts {
			if _, dup := seenSeq[ev.Seq]; dup {
				continue
			}
			seenSeq[ev.Seq] = struct{}{}
			mergedEvts = append(mergedEvts, ev)
		}
		if len(mergedEvts) > limit {
			mergedEvts = mergedEvts[:limit]
		}
	}

	var mergedMsgs []MessageView
	if includeMessages {
		hotMsgIDs := make(map[string]struct{}, len(hotMsgs))
		for _, m := range hotMsgs {
			hotMsgIDs[m.MessageID] = struct{}{}
		}
		s.enrichMessages(ctx, room.ID, viewerParticipantID, coldMsgs)
		mergedMsgs = make([]MessageView, 0, len(coldMsgs)+len(hotMsgs))
		for _, m := range coldMsgs {
			if _, inHot := hotMsgIDs[m.MessageID]; inHot {
				continue
			}
			mergedMsgs = append(mergedMsgs, m)
		}
		mergedMsgs = append(mergedMsgs, hotMsgs...)
		if len(mergedMsgs) > limit {
			mergedMsgs = mergedMsgs[:limit]
		}
	}

	maxSeq := afterSeq
	for _, ev := range mergedEvts {
		if ev.Seq > maxSeq {
			maxSeq = ev.Seq
		}
	}
	for _, m := range mergedMsgs {
		if m.LastSeq > maxSeq {
			maxSeq = m.LastSeq
		}
	}
	return mergedEvts, mergedMsgs, maxSeq, nil
}

// HasAttachmentWithArchive checks hot storage first and falls back to sealed cold
// segments (respecting soft-delete tombstones and sharedOnly) for evicted rooms.
func (s *Store) HasAttachmentWithArchive(ctx context.Context, room Room, assetID string, sharedOnly bool, blobs BlobStore, segCache *SegmentCache) (bool, AttachPayload, error) {
	ok, att, err := s.HasAttachment(ctx, room.ID, assetID, sharedOnly)
	if err != nil || ok || room.EvictedThroughSeq <= 0 {
		return ok, att, err
	}
	segs, sErr := s.ListSealedSegments(ctx, room.ID)
	if sErr != nil || len(segs) == 0 {
		return false, AttachPayload{}, sErr
	}
	softDeletes, sdErr := s.ListSoftDeletedMessages(ctx, room.ID)
	if sdErr != nil {
		return false, AttachPayload{}, sdErr
	}
	assetKey := bloomAssetKey(assetID)
	for i := len(segs) - 1; i >= 0; i-- {
		evts, fErr := segCache.FetchSegmentEventsForKey(ctx, room.WorkspaceID, segs[i], blobs, assetKey)
		if fErr != nil {
			return false, AttachPayload{}, fmt.Errorf("fetch cold segment %s: %w", segs[i].SegmentID, fErr)
		}
		for _, ev := range evts {
			if ev.Kind != KindAttach {
				continue
			}
			if sharedOnly && ev.Visibility != VisibilityShared {
				continue
			}
			if softDeletes[ev.MessageID] != "" {
				continue
			}
			var p AttachPayload
			if unmarshalJSONFast([]byte(ev.PayloadJSON), &p) == nil && p.AssetID == assetID {
				return true, p, nil
			}
		}
	}
	return false, AttachPayload{}, nil
}

// GetMessageWithArchive fetches a single message by ID from hot storage, falling
// back to sealed cold segments when the room has evicted history.
func (s *Store) GetMessageWithArchive(ctx context.Context, room Room, messageID, viewerParticipantID string, sharedOnly bool, blobs BlobStore, segCache *SegmentCache) (MessageView, error) {
	msg, err := s.GetMessage(ctx, room.ID, messageID, viewerParticipantID, sharedOnly)
	if !errors.Is(err, ErrNotFound) {
		return msg, err
	}
	if room.EvictedThroughSeq <= 0 {
		return MessageView{}, ErrNotFound
	}
	hidden, hErr := s.ListHiddenMessageIDs(ctx, room.ID, viewerParticipantID)
	if hErr != nil {
		return MessageView{}, hErr
	}
	if hidden[messageID] {
		return MessageView{}, ErrNotFound
	}
	segs, sErr := s.ListSealedSegments(ctx, room.ID)
	if sErr != nil || len(segs) == 0 {
		return MessageView{}, ErrNotFound
	}
	var matchingEvts []ChatEvent
	msgKey := bloomMessageKey(messageID)
	for i := len(segs) - 1; i >= 0; i-- {
		seg := segs[i]
		evts, fErr := segCache.FetchSegmentEventsForKey(ctx, room.WorkspaceID, seg, blobs, msgKey)
		if fErr != nil {
			continue
		}
		for _, ev := range evts {
			if ev.MessageID == messageID {
				matchingEvts = append(matchingEvts, ev)
			}
		}
	}
	if len(matchingEvts) == 0 {
		return MessageView{}, ErrNotFound
	}
	softDeletes, sdErr := s.ListSoftDeletedMessages(ctx, room.ID)
	if sdErr != nil {
		return MessageView{}, sdErr
	}
	projected := projectSegmentEventsToMessages(matchingEvts, softDeletes, hidden, sharedOnly)
	if len(projected) == 0 {
		return MessageView{}, ErrNotFound
	}
	s.enrichMessages(ctx, room.ID, viewerParticipantID, projected)
	return projected[0], nil
}

// SweepAutoArchiveSegments seals and evicts cold segments for open rooms that
// exceed cfg.SealMinEvents or cfg.SealMaxAge while preserving cfg.HotWindowEvents.
func (s *Store) SweepAutoArchiveSegments(ctx context.Context, blobs BlobStore, cfg ArchiveConfig) int {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil || blobs == nil {
		return 0
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT r.id, r.workspace_id, r.last_seq,
		             COALESCE((SELECT MAX(seq_end) FROM pabal_chat_segments WHERE room_id = r.id), 0) AS sealed_seq,
		             COUNT(e.seq) AS unsealed_cnt,
		             MIN(e.created_at) AS oldest_at
		      FROM pabal_chat_rooms r
		      JOIN pabal_chat_events e ON e.room_id = r.id
		      WHERE r.status = 'open'
		        AND e.seq > COALESCE((SELECT MAX(seq_end) FROM pabal_chat_segments WHERE room_id = r.id), 0)
		      GROUP BY r.id, r.workspace_id, r.last_seq`,
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return 0
	}
	now := time.Now().UTC()
	sealedCount := 0
	for _, row := range res.Rows {
		if len(row) < 6 {
			continue
		}
		roomID := asString(row[0])
		wsID := asString(row[1])
		lastSeq := asInt64(row[2])
		sealedSeq := asInt64(row[3])
		unsealedCnt := int(asInt64(row[4]))
		oldestStr := asString(row[5])

		byCount := cfg.SealMinEvents > 0 && unsealedCnt >= cfg.SealMinEvents
		byAge := false
		if cfg.SealMaxAge > 0 && oldestStr != "" {
			if oldestAt, pErr := time.Parse(time.RFC3339Nano, oldestStr); pErr == nil {
				byAge = now.Sub(oldestAt) >= cfg.SealMaxAge
			}
		}
		if !byCount && !byAge {
			continue
		}
		targetSeq := lastSeq - int64(cfg.HotWindowEvents)
		if targetSeq <= sealedSeq {
			continue
		}
		if _, err := s.SealRoomSegmentUpTo(ctx, wsID, roomID, blobs, "system:auto-archive", targetSeq, true); err == nil {
			sealedCount++
		}
	}
	return sealedCount
}

// RunAutoArchiveWorker periodically acquires a fenced Rhiza worker lease and
// runs auto-archive sealing and small-segment compaction until ctx is canceled.
func RunAutoArchiveWorker(ctx context.Context, store *Store, blobs BlobStore, cfg ArchiveConfig) {
	if store == nil || blobs == nil {
		return
	}
	interval := cfg.SweepInterval
	if interval <= 0 {
		interval = DefaultArchiveSweepEvery
	}
	holderID, err := newRandomID("worker")
	if err != nil {
		holderID = fmt.Sprintf("worker-%d", time.Now().UnixNano())
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runFencedArchiveTick(ctx, store, blobs, nil, cfg, holderID)
		}
	}
}
