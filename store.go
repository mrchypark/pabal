package pabal

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza"
)

// Store implements atomic chat persistence on top of Rhiza SQL.
type Store struct {
	rhiza *RhizaStore
	sink  EventSink

	verMu   sync.RWMutex
	roomVer map[string]uint64
}

// NewStore creates a chat Store backed by RhizaStore.
func NewStore(rhizaStore *RhizaStore, sink EventSink) (*Store, error) {
	if rhizaStore == nil || rhizaStore.db == nil {
		return nil, errors.New("rhiza store is required")
	}
	return &Store{
		rhiza:   rhizaStore,
		sink:    sink,
		roomVer: make(map[string]uint64),
	}, nil
}

// RoomVersion returns a local monotonic counter incremented on mutations to roomID.
func (s *Store) RoomVersion(roomID string) uint64 {
	if s == nil {
		return 0
	}
	s.verMu.RLock()
	v := s.roomVer[roomID]
	s.verMu.RUnlock()
	return v
}

func (s *Store) bumpRoomVersion(roomID string) {
	if s == nil || roomID == "" {
		return
	}
	s.verMu.Lock()
	s.roomVer[roomID]++
	s.verMu.Unlock()
}

func (s *Store) nowRFC3339() string {
	return time.Now().UTC().Format(time.RFC3339Nano)
}

func (s *Store) emit(ctx context.Context, eventType, workspaceID, roomID, actor, opID string) {
	if s == nil || s.sink == nil {
		return
	}
	_ = s.sink.Emit(ctx, LifecycleEvent{
		EventType:   eventType,
		WorkspaceID: workspaceID,
		RoomID:      roomID,
		Actor:       actor,
		OperationID: opID,
		CreatedAt:   time.Now().UTC(),
	})
}

func lastSeqOutputRef(argIndex int) []rhiza.SQLStatementOutputRef {
	return []rhiza.SQLStatementOutputRef{{
		ArgIndex:       argIndex,
		StatementIndex: 0,
		ColumnName:     "last_seq",
	}}
}

func (s *Store) CreateRoom(ctx context.Context, workspaceID, title, createdBy string) (Room, Invite, string, error) {
	return s.CreateRoomWithScope(ctx, workspaceID, title, RoomScopeExternal, createdBy, createdBy, nil)
}

func (s *Store) CreateRoomWithScope(ctx context.Context, workspaceID, title string, scope RoomScope, createdBy, creatorDisplayName string, memberRefs []string) (Room, Invite, string, error) {
	if !ValidID(workspaceID) {
		return Room{}, Invite{}, "", fmt.Errorf("%w: invalid workspace_id", ErrInvalidInput)
	}
	if !ValidRoomScope(scope) {
		return Room{}, Invite{}, "", fmt.Errorf("%w: invalid scope", ErrInvalidInput)
	}
	cleanTitle, err := ValidateTitle(title)
	if err != nil {
		return Room{}, Invite{}, "", err
	}
	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		return Room{}, Invite{}, "", fmt.Errorf("%w: created_by is required", ErrInvalidInput)
	}
	creatorName := strings.TrimSpace(creatorDisplayName)
	if creatorName == "" {
		creatorName = createdBy
	} else {
		creatorName = truncateRunes(creatorName, 80)
	}
	roomID, err := newRandomID("room")
	if err != nil {
		return Room{}, Invite{}, "", err
	}
	partID, err := newRandomID("part")
	if err != nil {
		return Room{}, Invite{}, "", err
	}

	var inviteID, rawToken, tokenHash, expiresAt string
	if scope.AllowsExternalInvites() {
		inviteID, err = newRandomID("inv")
		if err != nil {
			return Room{}, Invite{}, "", err
		}
		rawToken, tokenHash, err = NewCSPRNGToken()
		if err != nil {
			return Room{}, Invite{}, "", err
		}
		expiresAt = time.Now().UTC().Add(7 * 24 * time.Hour).Format(time.RFC3339Nano)
	}

	now := s.nowRFC3339()
	stmts := []rhiza.SQLStatement{
		{
			SQL:                  `INSERT INTO pabal_chat_rooms(id,workspace_id,title,status,scope,last_seq,evicted_through_seq,session_epoch,attachment_bytes_total,archived_at,deleted_at,created_by,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
			Args:                 []any{roomID, workspaceID, cleanTitle, string(RoomOpen), string(scope), int64(0), int64(0), int64(0), int64(0), "", "", createdBy, now},
			ExpectedRowsAffected: int64Ptr(1),
		},
	}
	if scope.AllowsExternalInvites() {
		stmts = append(stmts, rhiza.SQLStatement{
			SQL:  `INSERT INTO pabal_chat_invites(invite_id,room_id,token_hash,expires_at,revoked_at,created_by,created_at) VALUES(?,?,?,?,?,?,?)`,
			Args: []any{inviteID, roomID, tokenHash, expiresAt, "", createdBy, now},
		})
	}
	stmts = append(stmts, rhiza.SQLStatement{
		SQL:  `INSERT INTO pabal_chat_participants(room_id,participant_id,party_id,kind,principal_ref,guest_token_hash,display_name,role,revoked_at,claimed_at,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
		Args: []any{roomID, partID, HostPartyID(workspaceID), string(ParticipantMember), createdBy, "", creatorName, string(RoleOwner), "", "", now},
	})
	if scope == RoomScopeInternalPrivate && len(memberRefs) > 0 {
		seen := map[string]bool{createdBy: true}
		for _, ref := range memberRefs {
			ref = strings.TrimSpace(ref)
			if ref == "" || seen[ref] || !ValidID(ref) {
				continue
			}
			seen[ref] = true
			mPartID, err := newRandomID("part")
			if err != nil {
				return Room{}, Invite{}, "", err
			}
			stmts = append(stmts, rhiza.SQLStatement{
				SQL:  `INSERT INTO pabal_chat_participants(room_id,participant_id,party_id,kind,principal_ref,guest_token_hash,display_name,role,revoked_at,claimed_at,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
				Args: []any{roomID, mPartID, HostPartyID(workspaceID), string(ParticipantMember), ref, "", ref, string(RoleParticipant), "", "", now},
			})
		}
	}

	res, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID:  requestID("room-create", HashToken(roomID)[:12]),
		Statements: stmts,
	})
	if err != nil {
		return Room{}, Invite{}, "", fmt.Errorf("create chat room: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return Room{}, Invite{}, "", fmt.Errorf("create chat room: status %q", res.Status)
	}
	s.emit(ctx, "chat.room.created", workspaceID, roomID, createdBy, "chat:room:create:"+roomID)

	var inv Invite
	if scope.AllowsExternalInvites() {
		inv = Invite{
			InviteID:  inviteID,
			RoomID:    roomID,
			ExpiresAt: expiresAt,
			CreatedBy: createdBy,
			CreatedAt: now,
		}
	}
	return Room{
		ID:          roomID,
		WorkspaceID: workspaceID,
		Title:       cleanTitle,
		Status:      RoomOpen,
		Scope:       scope,
		CreatedBy:   createdBy,
		CreatedAt:   now,
	}, inv, rawToken, nil
}

func (s *Store) GetRoomByID(ctx context.Context, roomID string) (Room, error) {
	if !ValidID(roomID) {
		return Room{}, ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT id, workspace_id, title, status, scope, last_seq, evicted_through_seq, session_epoch, attachment_bytes_total, archived_at, deleted_at, created_by, created_at FROM pabal_chat_rooms WHERE id = ? AND status != 'deleted'`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Room{}, fmt.Errorf("query room by id: %w", err)
	}
	if len(res.Rows) == 0 {
		return Room{}, ErrNotFound
	}
	return scanRoomRow(res.Rows[0])
}

func (s *Store) GetRoom(ctx context.Context, workspaceID, roomID string) (Room, error) {
	if !ValidID(workspaceID) || !ValidID(roomID) {
		return Room{}, ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT id, workspace_id, title, status, scope, last_seq, evicted_through_seq, session_epoch, attachment_bytes_total, archived_at, deleted_at, created_by, created_at FROM pabal_chat_rooms WHERE workspace_id = ? AND id = ? AND status != 'deleted'`,
		Args:        []any{workspaceID, roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Room{}, fmt.Errorf("query room: %w", err)
	}
	if len(res.Rows) == 0 {
		return Room{}, ErrNotFound
	}
	return scanRoomRow(res.Rows[0])
}

func (s *Store) ListRooms(ctx context.Context, workspaceID string) ([]Room, error) {
	if !ValidID(workspaceID) {
		return nil, ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT id, workspace_id, title, status, scope, last_seq, evicted_through_seq, session_epoch, attachment_bytes_total, archived_at, deleted_at, created_by, created_at FROM pabal_chat_rooms WHERE workspace_id = ? AND status != 'deleted' ORDER BY created_at DESC LIMIT 100`,
		Args:        []any{workspaceID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, fmt.Errorf("list rooms: %w", err)
	}
	rooms := make([]Room, 0, len(res.Rows))
	for _, row := range res.Rows {
		r, err := scanRoomRow(row)
		if err != nil {
			return nil, err
		}
		rooms = append(rooms, r)
	}
	return rooms, nil
}

func (s *Store) ListRoomsForActor(ctx context.Context, workspaceID, principalRef string) ([]Room, error) {
	rooms, err := s.ListRooms(ctx, workspaceID)
	if err != nil || len(rooms) == 0 {
		return rooms, err
	}
	type partPref struct {
		policy      NotificationPolicy
		lastReadSeq int64
	}
	prefs := make(map[string]partPref)
	if strings.TrimSpace(principalRef) != "" {
		res, qErr := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT room_id, notification_policy, last_read_seq FROM pabal_chat_participants WHERE principal_ref = ? AND kind = 'member' AND revoked_at = ''`,
			Args:        []any{principalRef},
			Consistency: s.rhiza.readConsistency(),
		})
		if qErr == nil {
			for _, row := range res.Rows {
				if len(row) != 3 {
					continue
				}
				pol := NotificationPolicy(asString(row[1]))
				if !ValidNotificationPolicy(pol) {
					pol = NotifyAll
				}
				prefs[asString(row[0])] = partPref{policy: pol, lastReadSeq: asInt64(row[2])}
			}
		}
	}
	visible := make([]Room, 0, len(rooms))
	for _, rm := range rooms {
		p, isMember := prefs[rm.ID]
		if rm.Scope == RoomScopeInternalPrivate && !isMember {
			continue
		}
		if isMember {
			rm.NotificationPolicy = p.policy
			if rm.LastSeq > p.lastReadSeq {
				rm.UnreadCount = rm.LastSeq - p.lastReadSeq
			}
		} else {
			rm.NotificationPolicy = NotifyAll
			rm.UnreadCount = rm.LastSeq
		}
		visible = append(visible, rm)
	}
	return visible, nil
}

func scanRoomRow(row []any) (Room, error) {
	if len(row) != 13 {
		return Room{}, errors.New("unexpected room row length")
	}
	scope := RoomScope(strings.TrimSpace(asString(row[4])))
	if !ValidRoomScope(scope) {
		scope = RoomScopeExternal
	}
	return Room{
		ID:                   asString(row[0]),
		WorkspaceID:          asString(row[1]),
		Title:                asString(row[2]),
		Status:               RoomStatus(asString(row[3])),
		Scope:                scope,
		LastSeq:              asInt64(row[5]),
		EvictedThroughSeq:    asInt64(row[6]),
		SessionEpoch:         asInt64(row[7]),
		AttachmentBytesTotal: asInt64(row[8]),
		ArchivedAt:           asString(row[9]),
		DeletedAt:            asString(row[10]),
		CreatedBy:            asString(row[11]),
		CreatedAt:            asString(row[12]),
	}, nil
}

func (s *Store) ValidateInvite(ctx context.Context, rawToken string) (Room, Invite, error) {
	if strings.TrimSpace(rawToken) == "" {
		return Room{}, Invite{}, ErrInviteRevoked
	}
	hash := HashToken(rawToken)
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT i.invite_id, i.room_id, i.expires_at, i.revoked_at, i.created_by, i.created_at, r.id, r.workspace_id, r.title, r.status, r.scope, r.last_seq, r.evicted_through_seq, r.session_epoch, r.attachment_bytes_total, r.archived_at, r.deleted_at, r.created_by, r.created_at FROM pabal_chat_invites i JOIN pabal_chat_rooms r ON r.id = i.room_id WHERE i.token_hash = ? AND r.status != 'deleted'`,
		Args:        []any{hash},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Room{}, Invite{}, fmt.Errorf("validate invite: %w", err)
	}
	if len(res.Rows) == 0 {
		return Room{}, Invite{}, ErrInviteRevoked
	}
	row := res.Rows[0]
	inv := Invite{
		InviteID:  asString(row[0]),
		RoomID:    asString(row[1]),
		ExpiresAt: asString(row[2]),
		RevokedAt: asString(row[3]),
		CreatedBy: asString(row[4]),
		CreatedAt: asString(row[5]),
	}
	room, err := scanRoomRow(row[6:])
	if err != nil {
		return Room{}, Invite{}, err
	}
	if inv.RevokedAt != "" || room.Status != RoomOpen || !room.Scope.AllowsExternalInvites() {
		return Room{}, Invite{}, ErrInviteRevoked
	}
	exp, err := time.Parse(time.RFC3339Nano, inv.ExpiresAt)
	if err != nil || time.Now().UTC().After(exp) {
		return Room{}, Invite{}, ErrInviteRevoked
	}
	return room, inv, nil
}

func (s *Store) JoinGuest(ctx context.Context, rawInviteToken, displayName string) (Room, Participant, string, ChatEvent, error) {
	room, inv, err := s.ValidateInvite(ctx, rawInviteToken)
	if err != nil {
		return Room{}, Participant{}, "", ChatEvent{}, err
	}
	name := strings.TrimSpace(displayName)
	if name == "" {
		name = "Guest"
	}
	name = truncateRunes(name, 80)
	partID, err := newRandomID("part")
	if err != nil {
		return Room{}, Participant{}, "", ChatEvent{}, err
	}
	partyID, err := newRandomID("party")
	if err != nil {
		return Room{}, Participant{}, "", ChatEvent{}, err
	}
	rawGuestToken, guestTokenHash, err := NewCSPRNGToken()
	if err != nil {
		return Room{}, Participant{}, "", ChatEvent{}, err
	}
	eventID, err := newRandomID("cevt")
	if err != nil {
		return Room{}, Participant{}, "", ChatEvent{}, err
	}
	payloadBytes, _ := marshalJSONFast(LifecyclePayload{InviteID: inv.InviteID, TargetParticipantID: partID})
	now := s.nowRFC3339()

	seq, err := s.allocateSeqAndExec(ctx, room.ID, "join-"+eventID, []rhiza.SQLStatement{{
		SQL:  `INSERT INTO pabal_chat_participants(room_id,participant_id,party_id,kind,principal_ref,guest_token_hash,display_name,role,revoked_at,claimed_at,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)`,
		Args: []any{room.ID, partID, partyID, string(ParticipantGuest), "", guestTokenHash, name, string(RoleParticipant), "", "", now},
	}}, eventID, "", "", partID, KindJoin, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		return Room{}, Participant{}, "", ChatEvent{}, err
	}
	part := Participant{
		RoomID:        room.ID,
		ParticipantID: partID,
		PartyID:       partyID,
		Kind:          ParticipantGuest,
		DisplayName:   name,
		Role:          RoleParticipant,
		CreatedAt:     now,
	}
	evt := ChatEvent{
		RoomID:        room.ID,
		Seq:           seq,
		EventID:       eventID,
		ParticipantID: partID,
		Kind:          KindJoin,
		Visibility:    VisibilityShared,
		PayloadJSON:   string(payloadBytes),
		CreatedAt:     now,
	}
	return room, part, rawGuestToken, evt, nil
}

func (s *Store) AuthenticateGuest(ctx context.Context, roomID, rawGuestToken string) (Participant, error) {
	if !ValidID(roomID) || strings.TrimSpace(rawGuestToken) == "" {
		return Participant{}, ErrForbidden
	}
	hash := HashToken(rawGuestToken)
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT p.room_id, p.participant_id, p.party_id, p.kind, p.principal_ref, p.display_name, p.role, p.notification_policy, p.last_read_seq, p.revoked_at, p.claimed_at, p.created_at FROM pabal_chat_participants p JOIN pabal_chat_rooms r ON r.id = p.room_id WHERE p.room_id = ? AND p.guest_token_hash = ? AND p.revoked_at = '' AND p.kind IN ('guest', 'external_org') AND r.scope = 'external' AND r.status != 'deleted'`,
		Args:        []any{roomID, hash},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Participant{}, fmt.Errorf("authenticate guest: %w", err)
	}
	if len(res.Rows) == 0 {
		return Participant{}, ErrForbidden
	}
	return scanParticipantRow(res.Rows[0])
}

func scanParticipantRow(row []any) (Participant, error) {
	if len(row) != 12 {
		return Participant{}, errors.New("unexpected participant row length")
	}
	pol := NotificationPolicy(asString(row[7]))
	if !ValidNotificationPolicy(pol) {
		pol = NotifyAll
	}
	return Participant{
		RoomID:             asString(row[0]),
		ParticipantID:      asString(row[1]),
		PartyID:            asString(row[2]),
		Kind:               ParticipantKind(asString(row[3])),
		PrincipalRef:       asString(row[4]),
		DisplayName:        asString(row[5]),
		Role:               ParticipantRole(asString(row[6])),
		NotificationPolicy: pol,
		LastReadSeq:        asInt64(row[8]),
		RevokedAt:          asString(row[9]),
		ClaimedAt:          asString(row[10]),
		CreatedAt:          asString(row[11]),
	}, nil
}

func (s *Store) EnsureMemberParticipant(ctx context.Context, workspaceID, roomID, principalRef, displayName string) (Participant, error) {
	_, part, err := s.EnsureMemberParticipantWithRoom(ctx, workspaceID, roomID, principalRef, displayName)
	return part, err
}

func (s *Store) EnsureMemberParticipantWithRoom(ctx context.Context, workspaceID, roomID, principalRef, displayName string) (Room, Participant, error) {
	room, err := s.GetRoom(ctx, workspaceID, roomID)
	if err != nil {
		return Room{}, Participant{}, err
	}
	if strings.TrimSpace(principalRef) == "" {
		return Room{}, Participant{}, ErrForbidden
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT room_id, participant_id, party_id, kind, principal_ref, display_name, role, notification_policy, last_read_seq, revoked_at, claimed_at, created_at FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND kind = 'member' AND revoked_at = ''`,
		Args:        []any{room.ID, principalRef},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Room{}, Participant{}, fmt.Errorf("query member participant: %w", err)
	}
	if len(res.Rows) > 0 {
		p, sErr := scanParticipantRow(res.Rows[0])
		return room, p, sErr
	}
	if room.Scope == RoomScopeInternalPrivate {
		return Room{}, Participant{}, ErrForbidden
	}
	partID, err := newRandomID("part")
	if err != nil {
		return Room{}, Participant{}, err
	}
	if strings.TrimSpace(displayName) == "" {
		displayName = principalRef
	} else {
		displayName = truncateRunes(strings.TrimSpace(displayName), 80)
	}
	now := s.nowRFC3339()

	execRes, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("member", HashToken(room.ID+"\x00"+partID)[:12]),
		Statements: []rhiza.SQLStatement{{
			SQL:                  `INSERT INTO pabal_chat_participants(room_id,participant_id,party_id,kind,principal_ref,guest_token_hash,display_name,role,revoked_at,claimed_at,created_at) SELECT ?,?,?,?,?,?,?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND revoked_at = '')`,
			Args:                 []any{room.ID, partID, HostPartyID(workspaceID), string(ParticipantMember), principalRef, "", displayName, string(RoleParticipant), "", "", now, room.ID, principalRef},
			ExpectedRowsAffected: int64Ptr(1),
		}},
	})
	if err != nil {
		return Room{}, Participant{}, fmt.Errorf("register member participant: %w", err)
	}
	if execRes.Status != rhiza.MutationCommitted {
		existingRes, qErr := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT room_id, participant_id, party_id, kind, principal_ref, display_name, role, notification_policy, last_read_seq, revoked_at, claimed_at, created_at FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND kind = 'member' AND revoked_at = ''`,
			Args:        []any{room.ID, principalRef},
			Consistency: s.rhiza.readConsistency(),
		})
		if qErr == nil && len(existingRes.Rows) > 0 {
			p, sErr := scanParticipantRow(existingRes.Rows[0])
			return room, p, sErr
		}
		return Room{}, Participant{}, fmt.Errorf("register member participant: status %q", execRes.Status)
	}
	s.bumpRoomVersion(room.ID)
	return room, Participant{
		RoomID:             room.ID,
		ParticipantID:      partID,
		PartyID:            HostPartyID(workspaceID),
		Kind:               ParticipantMember,
		PrincipalRef:       principalRef,
		DisplayName:        displayName,
		Role:               RoleParticipant,
		NotificationPolicy: NotifyAll,
		CreatedAt:          now,
	}, nil
}

func (s *Store) AddInternalMember(ctx context.Context, workspaceID, roomID, actorPrincipalRef, targetPrincipalRef, targetDisplayName string) (Participant, error) {
	room, err := s.GetRoom(ctx, workspaceID, roomID)
	if err != nil {
		return Participant{}, err
	}
	if !room.Scope.IsInternal() {
		return Participant{}, fmt.Errorf("%w: internal member management only applies to internal rooms", ErrInvalidInput)
	}
	if !ValidID(strings.TrimSpace(targetPrincipalRef)) {
		return Participant{}, fmt.Errorf("%w: valid target principal_ref required", ErrInvalidInput)
	}
	actorRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT role FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND kind = 'member' AND revoked_at = '' LIMIT 1`,
		Args:        []any{room.ID, actorPrincipalRef},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil || len(actorRes.Rows) == 0 || ParticipantRole(asString(actorRes.Rows[0][0])) != RoleOwner {
		return Participant{}, ErrForbidden
	}
	partID, err := newRandomID("part")
	if err != nil {
		return Participant{}, err
	}
	displayName := strings.TrimSpace(targetDisplayName)
	if displayName == "" {
		displayName = targetPrincipalRef
	} else {
		displayName = truncateRunes(displayName, 80)
	}
	now := s.nowRFC3339()
	execRes, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("add-member", HashToken(room.ID+"\x00"+partID)[:12]),
		Statements: []rhiza.SQLStatement{{
			SQL:                  `INSERT INTO pabal_chat_participants(room_id,participant_id,party_id,kind,principal_ref,guest_token_hash,display_name,role,revoked_at,claimed_at,created_at) SELECT ?,?,?,?,?,?,?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND revoked_at = '')`,
			Args:                 []any{room.ID, partID, HostPartyID(workspaceID), string(ParticipantMember), targetPrincipalRef, "", displayName, string(RoleParticipant), "", "", now, room.ID, targetPrincipalRef},
			ExpectedRowsAffected: int64Ptr(1),
		}},
	})
	if err != nil {
		return Participant{}, err
	}
	if execRes.Status != rhiza.MutationCommitted {
		existingRes, qErr := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT room_id, participant_id, party_id, kind, principal_ref, display_name, role, notification_policy, last_read_seq, revoked_at, claimed_at, created_at FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND kind = 'member' AND revoked_at = '' LIMIT 1`,
			Args:        []any{room.ID, targetPrincipalRef},
			Consistency: s.rhiza.readConsistency(),
		})
		if qErr == nil && len(existingRes.Rows) > 0 {
			return scanParticipantRow(existingRes.Rows[0])
		}
		return Participant{}, fmt.Errorf("add internal member: status %q", execRes.Status)
	}
	s.bumpRoomVersion(room.ID)
	return Participant{
		RoomID:             room.ID,
		ParticipantID:      partID,
		PartyID:            HostPartyID(workspaceID),
		Kind:               ParticipantMember,
		PrincipalRef:       targetPrincipalRef,
		DisplayName:        displayName,
		Role:               RoleParticipant,
		NotificationPolicy: NotifyAll,
		CreatedAt:          now,
	}, nil
}

func (s *Store) ListParticipantProfiles(ctx context.Context, roomID string) ([]ParticipantProfile, error) {
	return s.ListParticipantProfilesForViewer(ctx, roomID, false)
}

func (s *Store) ListParticipantProfilesForViewer(ctx context.Context, roomID string, includePrincipalRef bool) ([]ParticipantProfile, error) {
	if !ValidID(roomID) {
		return nil, ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT participant_id, display_name, kind, role, party_id, principal_ref, COALESCE(claimed_at, ''), created_at FROM pabal_chat_participants WHERE room_id = ? AND revoked_at = '' ORDER BY created_at ASC`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, err
	}
	out := make([]ParticipantProfile, 0, len(res.Rows))
	for _, r := range res.Rows {
		if len(r) < 8 {
			continue
		}
		kind := ParticipantKind(asString(r[2]))
		principalRef := ""
		if includePrincipalRef && kind == ParticipantMember {
			principalRef = asString(r[5])
		}
		out = append(out, ParticipantProfile{
			ParticipantID: asString(r[0]),
			DisplayName:   strings.TrimSpace(asString(r[1])),
			Kind:          kind,
			Role:          ParticipantRole(asString(r[3])),
			PartyID:       asString(r[4]),
			PrincipalRef:  principalRef,
			Claimed:       asString(r[6]) != "",
			JoinedAt:      asString(r[7]),
		})
	}
	return out, nil
}

func (s *Store) ListParticipantDisplayNames(ctx context.Context, roomID string) map[string]string {
	out := map[string]string{}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT participant_id, display_name FROM pabal_chat_participants WHERE room_id = ?`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return out
	}
	for _, r := range res.Rows {
		if len(r) >= 2 {
			out[asString(r[0])] = strings.TrimSpace(asString(r[1]))
		}
	}
	return out
}

func (s *Store) UpdateNotificationPolicy(ctx context.Context, roomID, participantID string, policy NotificationPolicy) error {
	if !ValidID(roomID) || !ValidID(participantID) || !ValidNotificationPolicy(policy) {
		return ErrInvalidInput
	}
	res, err := s.rhiza.ExecuteAsync(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("notify", participantID),
		Statements: []rhiza.SQLStatement{{
			SQL:  `UPDATE pabal_chat_participants SET notification_policy = ? WHERE room_id = ? AND participant_id = ? AND revoked_at = ''`,
			Args: []any{string(policy), roomID, participantID},
		}},
	})
	if err != nil {
		return fmt.Errorf("update notification policy: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return fmt.Errorf("%w: update notification policy rejected (%s)", ErrConflict, res.Status)
	}
	s.bumpRoomVersion(roomID)
	return nil
}

func (s *Store) MarkRoomRead(ctx context.Context, roomID, participantID string, seq int64) error {
	if !ValidID(roomID) || !ValidID(participantID) || seq < 0 {
		return ErrInvalidInput
	}
	res, err := s.rhiza.ExecuteAsync(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("read", participantID),
		Statements: []rhiza.SQLStatement{{
			SQL:  `UPDATE pabal_chat_participants SET last_read_seq = MAX(last_read_seq, ?) WHERE room_id = ? AND participant_id = ? AND revoked_at = ''`,
			Args: []any{seq, roomID, participantID},
		}},
	})
	if err != nil {
		return fmt.Errorf("mark room read: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return fmt.Errorf("%w: mark room read rejected (%s)", ErrConflict, res.Status)
	}
	s.bumpRoomVersion(roomID)
	return nil
}

func (s *Store) allocateSeqAndExec(
	ctx context.Context,
	roomID, reqKey string,
	extraStmts []rhiza.SQLStatement,
	eventID, msgID, parentMsgID, partID string,
	kind EventKind,
	visibility Visibility,
	payloadJSON, createdAt string,
	guardCond string,
	guardArgs []any,
) (int64, error) {
	roomUpdate := rhiza.SQLStatement{
		SQL:                  `UPDATE pabal_chat_rooms SET last_seq = last_seq + 1 WHERE id = ? AND status = 'open' RETURNING last_seq`,
		Args:                 []any{roomID},
		WantRows:             true,
		ExpectedReturnedRows: int64Ptr(1),
	}
	return s.execWithSeqStatement(ctx, roomID, reqKey, roomUpdate, extraStmts, eventID, msgID, parentMsgID, partID, kind, visibility, payloadJSON, createdAt, guardCond, guardArgs)
}

func (s *Store) execWithSeqStatement(
	ctx context.Context,
	roomID, reqKey string,
	roomUpdate rhiza.SQLStatement,
	extraStmts []rhiza.SQLStatement,
	eventID, msgID, parentMsgID, partID string,
	kind EventKind,
	visibility Visibility,
	payloadJSON, createdAt string,
	guardCond string,
	guardArgs []any,
) (int64, error) {
	var eventStmt rhiza.SQLStatement
	if guardCond == "" {
		eventStmt = rhiza.SQLStatement{
			SQL:                  `INSERT INTO pabal_chat_events(room_id,seq,event_id,message_id,parent_message_id,participant_id,kind,visibility,payload_json,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`,
			Args:                 []any{roomID, nil, eventID, msgID, parentMsgID, partID, string(kind), string(visibility), payloadJSON, createdAt},
			OutputRefs:           lastSeqOutputRef(1),
			ExpectedRowsAffected: int64Ptr(1),
		}
	} else {
		eventArgs := []any{roomID, nil, eventID, msgID, parentMsgID, partID, string(kind), string(visibility), payloadJSON, createdAt}
		eventArgs = append(eventArgs, guardArgs...)
		eventStmt = rhiza.SQLStatement{
			SQL:                  `INSERT INTO pabal_chat_events(room_id,seq,event_id,message_id,parent_message_id,participant_id,kind,visibility,payload_json,created_at) SELECT ?,?,?,?,?,?,?,?,?,? WHERE ` + guardCond,
			Args:                 eventArgs,
			OutputRefs:           lastSeqOutputRef(1),
			ExpectedRowsAffected: int64Ptr(1),
		}
	}

	stmts := make([]rhiza.SQLStatement, 0, 2+len(extraStmts))
	stmts = append(stmts, roomUpdate, eventStmt)
	stmts = append(stmts, extraStmts...)

	execRes, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID:  requestID("evt", HashToken(roomID+":"+reqKey)[:12]),
		Statements: stmts,
	})
	if err != nil {
		return 0, fmt.Errorf("commit chat event: %w", err)
	}
	if execRes.Status != rhiza.MutationCommitted {
		if execRes.ErrorCode == rhiza.MutationErrorCodePreconditionFailed {
			room, rErr := s.GetRoomByID(ctx, roomID)
			if rErr != nil {
				return 0, rErr
			}
			if room.Status == RoomArchived {
				return 0, ErrRoomArchived
			}
			if room.Status != RoomOpen {
				return 0, fmt.Errorf("%w: room is closed", ErrConflict)
			}
			return 0, fmt.Errorf("%w: chat precondition failed", ErrConflict)
		}
		return 0, fmt.Errorf("%w: commit chat event rejected (%s)", ErrConflict, execRes.ErrorCode)
	}
	if len(execRes.Statements) == 0 || len(execRes.Statements[0].Rows) == 0 || len(execRes.Statements[0].Rows[0]) == 0 {
		return 0, errors.New("commit chat event: missing returned last_seq")
	}
	s.bumpRoomVersion(roomID)
	return asInt64(execRes.Statements[0].Rows[0][0]), nil
}

func (s *Store) messageAccessible(ctx context.Context, roomID, messageID string, sharedOnly bool) error {
	if !ValidID(roomID) || !ValidID(messageID) {
		return ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT visibility, deleted_at FROM pabal_chat_messages_view WHERE room_id = ? AND message_id = ? LIMIT 1`,
		Args:        []any{roomID, messageID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return err
	}
	if len(res.Rows) == 0 || asString(res.Rows[0][1]) != "" {
		return ErrNotFound
	}
	if sharedOnly && Visibility(asString(res.Rows[0][0])) != VisibilityShared {
		return ErrForbidden
	}
	return nil
}

func (s *Store) PostMessage(ctx context.Context, roomID, participantID, body string) (ChatEvent, error) {
	return s.PostReplyMessage(ctx, roomID, participantID, "", body, false)
}

func (s *Store) PostReplyMessage(ctx context.Context, roomID, participantID, parentMessageID, body string, sharedOnly bool) (ChatEvent, error) {
	cleanBody, err := ValidateBody(body)
	if err != nil {
		return ChatEvent{}, err
	}
	parentMessageID = strings.TrimSpace(parentMessageID)
	if parentMessageID != "" {
		if err := s.messageAccessible(ctx, roomID, parentMessageID, sharedOnly); err != nil {
			return ChatEvent{}, err
		}
	}
	msgID, err := newRandomID("msg")
	if err != nil {
		return ChatEvent{}, err
	}
	eventID, err := newRandomID("cevt")
	if err != nil {
		return ChatEvent{}, err
	}
	payloadBytes, _ := marshalJSONFast(TextPayload{Body: cleanBody})
	now := s.nowRFC3339()

	seq, err := s.allocateSeqAndExec(ctx, roomID, eventID, []rhiza.SQLStatement{{
		SQL:  `INSERT INTO pabal_chat_messages_view(room_id,message_id,parent_message_id,participant_id,visibility,body,attachment_asset_id,attachment_sha256,attachment_name,attachment_mime,attachment_size,edited_at,deleted_at,created_seq,last_seq,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		Args: []any{roomID, msgID, parentMessageID, participantID, string(VisibilityShared), cleanBody, "", "", "", "", int64(0), "", "", nil, nil, now},
		OutputRefs: []rhiza.SQLStatementOutputRef{
			{ArgIndex: 13, StatementIndex: 0, ColumnName: "last_seq"},
			{ArgIndex: 14, StatementIndex: 0, ColumnName: "last_seq"},
		},
	}}, eventID, msgID, parentMessageID, participantID, KindPost, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		return ChatEvent{}, err
	}
	return ChatEvent{
		RoomID:          roomID,
		Seq:             seq,
		EventID:         eventID,
		MessageID:       msgID,
		ParentMessageID: parentMessageID,
		ParticipantID:   participantID,
		Kind:            KindPost,
		Visibility:      VisibilityShared,
		PayloadJSON:     string(payloadBytes),
		CreatedAt:       now,
	}, nil
}

func (s *Store) PostAgentMessage(ctx context.Context, workspaceID, roomID, agentID, agentName, parentMessageID, body string) (ChatEvent, error) {
	if strings.TrimSpace(agentID) == "" {
		agentID = "agent"
	}
	if strings.TrimSpace(agentName) == "" {
		agentName = agentID
	}
	principalRef := "agent:" + agentID
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT participant_id FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND kind = 'agent' AND revoked_at = '' LIMIT 1`,
		Args:        []any{roomID, principalRef},
		Consistency: s.rhiza.readConsistency(),
	})
	var partID string
	if err == nil && len(res.Rows) > 0 {
		partID = asString(res.Rows[0][0])
	} else {
		partID, err = newRandomID("part")
		if err != nil {
			return ChatEvent{}, err
		}
		now := s.nowRFC3339()
		execRes, execErr := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
			RequestID: requestID("agent-part", HashToken(roomID+"\x00"+partID)[:12]),
			Statements: []rhiza.SQLStatement{{
				SQL:                  `INSERT INTO pabal_chat_participants(room_id,participant_id,party_id,kind,principal_ref,guest_token_hash,display_name,role,revoked_at,claimed_at,created_at) SELECT ?,?,?,?,?,?,?,?,?,?,? WHERE NOT EXISTS (SELECT 1 FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND revoked_at = '')`,
				Args:                 []any{roomID, partID, HostPartyID(workspaceID), string(ParticipantAgent), principalRef, "", truncateRunes(agentName, 80), string(RoleParticipant), "", "", now, roomID, principalRef},
				ExpectedRowsAffected: int64Ptr(1),
			}},
		})
		if execErr != nil || execRes.Status != rhiza.MutationCommitted {
			if existingRes, qErr := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
				SQL:         `SELECT participant_id FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND kind = 'agent' AND revoked_at = '' LIMIT 1`,
				Args:        []any{roomID, principalRef},
				Consistency: s.rhiza.readConsistency(),
			}); qErr == nil && len(existingRes.Rows) > 0 {
				partID = asString(existingRes.Rows[0][0])
			} else if execErr != nil {
				return ChatEvent{}, fmt.Errorf("register agent participant: %w", execErr)
			} else {
				return ChatEvent{}, fmt.Errorf("%w: register agent participant rejected (%s)", ErrConflict, execRes.Status)
			}
		}
	}
	return s.PostReplyMessage(ctx, roomID, partID, parentMessageID, body, false)
}

func (s *Store) HideMessageForParticipant(ctx context.Context, roomID, participantID, messageID string, sharedOnly bool) error {
	if !ValidID(roomID) || !ValidID(messageID) || strings.TrimSpace(participantID) == "" {
		return ErrInvalidInput
	}
	if err := s.messageAccessible(ctx, roomID, messageID, sharedOnly); err != nil {
		return err
	}
	now := s.nowRFC3339()
	res, err := s.rhiza.ExecuteAsync(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("hide", HashToken(roomID+"\x00"+messageID+"\x00"+participantID)[:12]),
		Statements: []rhiza.SQLStatement{{
			SQL:  `INSERT OR IGNORE INTO pabal_chat_hidden_messages(room_id,message_id,participant_id,created_at) VALUES(?,?,?,?)`,
			Args: []any{roomID, messageID, participantID, now},
		}},
	})
	if err != nil {
		return fmt.Errorf("hide message: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return fmt.Errorf("%w: hide message rejected (%s)", ErrConflict, res.Status)
	}
	s.bumpRoomVersion(roomID)
	return nil
}

func (s *Store) maxSealedSeq(ctx context.Context, roomID string) (int64, error) {
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT COALESCE(MAX(seq_end), 0) FROM pabal_chat_segments WHERE room_id = ?`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil || len(res.Rows) == 0 || len(res.Rows[0]) == 0 {
		return 0, err
	}
	return asInt64(res.Rows[0][0]), nil
}

// EditMessage updates an unarchived message body. Any message that has been
// archived into a sealed segment even once is permanently non-editable.
func (s *Store) EditMessage(ctx context.Context, roomID, participantID, messageID, body string) (ChatEvent, error) {
	if !ValidID(roomID) || !ValidID(messageID) {
		return ChatEvent{}, ErrInvalidInput
	}
	cleanBody, err := ValidateBody(body)
	if err != nil {
		return ChatEvent{}, err
	}
	room, err := s.GetRoomByID(ctx, roomID)
	if err != nil {
		return ChatEvent{}, err
	}
	if room.Status == RoomArchived {
		return ChatEvent{}, ErrRoomArchived
	}
	if room.Status != RoomOpen {
		return ChatEvent{}, fmt.Errorf("%w: room is closed", ErrConflict)
	}

	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT m.participant_id, m.deleted_at, m.created_seq, m.last_seq,
		             COALESCE((SELECT MAX(seq_end) FROM pabal_chat_segments WHERE room_id = m.room_id), 0)
		      FROM pabal_chat_messages_view m
		      WHERE m.room_id = ? AND m.message_id = ?`,
		Args:        []any{roomID, messageID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return ChatEvent{}, fmt.Errorf("query message for edit: %w", err)
	}
	if len(res.Rows) == 0 {
		if room.EvictedThroughSeq > 0 {
			return ChatEvent{}, ErrMessageArchived
		}
		return ChatEvent{}, ErrNotFound
	}
	if asString(res.Rows[0][0]) != participantID {
		return ChatEvent{}, ErrForbidden
	}
	if asString(res.Rows[0][1]) != "" {
		return ChatEvent{}, ErrAlreadyDeleted
	}
	originSeq := asInt64(res.Rows[0][2])
	if originSeq == 0 {
		originSeq = asInt64(res.Rows[0][3])
	}
	if maxSealed := asInt64(res.Rows[0][4]); maxSealed > 0 && originSeq <= maxSealed {
		return ChatEvent{}, ErrMessageArchived
	}

	eventID, err := newRandomID("cevt")
	if err != nil {
		return ChatEvent{}, err
	}
	payloadBytes, _ := marshalJSONFast(TextPayload{Body: cleanBody})
	now := s.nowRFC3339()

	seq, err := s.allocateSeqAndExec(ctx, roomID, eventID, []rhiza.SQLStatement{{
		SQL: `UPDATE pabal_chat_messages_view
		      SET body = ?, edited_at = ?, last_seq = ?
		      WHERE room_id = ? AND message_id = ? AND participant_id = ? AND deleted_at = ''
		        AND NOT EXISTS (
		          SELECT 1 FROM pabal_chat_segments
		          WHERE room_id = ? AND seq_end >= CASE WHEN pabal_chat_messages_view.created_seq > 0 THEN pabal_chat_messages_view.created_seq ELSE pabal_chat_messages_view.last_seq END
		        )`,
		Args:                 []any{cleanBody, now, nil, roomID, messageID, participantID, roomID},
		OutputRefs:           lastSeqOutputRef(2),
		ExpectedRowsAffected: int64Ptr(1),
	}}, eventID, messageID, "", participantID, KindEdit, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		if errors.Is(err, ErrConflict) {
			if segMax, sErr := s.maxSealedSeq(ctx, roomID); sErr == nil && segMax >= originSeq {
				return ChatEvent{}, ErrMessageArchived
			}
		}
		return ChatEvent{}, err
	}
	return ChatEvent{
		RoomID:        roomID,
		Seq:           seq,
		EventID:       eventID,
		MessageID:     messageID,
		ParticipantID: participantID,
		Kind:          KindEdit,
		Visibility:    VisibilityShared,
		PayloadJSON:   string(payloadBytes),
		CreatedAt:     now,
	}, nil
}

// DeleteMessage soft-deletes a hot message and records a tombstone for archive overlays.
func (s *Store) DeleteMessage(ctx context.Context, roomID, participantID string, role ParticipantRole, messageID string) (ChatEvent, error) {
	if !ValidID(roomID) || !ValidID(messageID) {
		return ChatEvent{}, ErrInvalidInput
	}
	room, err := s.GetRoomByID(ctx, roomID)
	if err != nil {
		return ChatEvent{}, err
	}
	if room.Status == RoomArchived {
		return ChatEvent{}, ErrRoomArchived
	}
	if room.Status != RoomOpen {
		return ChatEvent{}, fmt.Errorf("%w: room is closed", ErrConflict)
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT participant_id, deleted_at FROM pabal_chat_messages_view WHERE room_id = ? AND message_id = ?`,
		Args:        []any{roomID, messageID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return ChatEvent{}, fmt.Errorf("query message for delete: %w", err)
	}
	if len(res.Rows) == 0 {
		return ChatEvent{}, ErrNotFound
	}
	if asString(res.Rows[0][0]) != participantID && role != RoleOwner {
		return ChatEvent{}, ErrForbidden
	}
	if asString(res.Rows[0][1]) != "" {
		return ChatEvent{}, ErrAlreadyDeleted
	}
	eventID, err := newRandomID("cevt")
	if err != nil {
		return ChatEvent{}, err
	}
	payloadBytes, _ := marshalJSONFast(DeletePayload{Reason: "user_deleted"})
	now := s.nowRFC3339()

	seq, err := s.allocateSeqAndExec(ctx, roomID, eventID, []rhiza.SQLStatement{
		{
			SQL:                  `UPDATE pabal_chat_messages_view SET body = '', deleted_at = ?, last_seq = ? WHERE room_id = ? AND message_id = ? AND deleted_at = ''`,
			Args:                 []any{now, nil, roomID, messageID},
			OutputRefs:           lastSeqOutputRef(1),
			ExpectedRowsAffected: int64Ptr(1),
		},
		{
			SQL:  `INSERT OR REPLACE INTO pabal_chat_deleted_messages(room_id,message_id,deleted_by,deleted_at,reason) VALUES(?,?,?,?,?)`,
			Args: []any{roomID, messageID, participantID, now, "user_deleted"},
		},
	}, eventID, messageID, "", participantID, KindDelete, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		return ChatEvent{}, err
	}
	return ChatEvent{
		RoomID:        roomID,
		Seq:           seq,
		EventID:       eventID,
		MessageID:     messageID,
		ParticipantID: participantID,
		Kind:          KindDelete,
		Visibility:    VisibilityShared,
		PayloadJSON:   string(payloadBytes),
		CreatedAt:     now,
	}, nil
}

func (s *Store) CheckAttachmentQuota(ctx context.Context, roomID string, addSize int64) error {
	if !ValidID(roomID) {
		return ErrInvalidInput
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT attachment_bytes_total, status FROM pabal_chat_rooms WHERE id = ? AND status != 'deleted'`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return err
	}
	if len(res.Rows) == 0 {
		return ErrNotFound
	}
	status := RoomStatus(asString(res.Rows[0][1]))
	if status == RoomArchived {
		return ErrRoomArchived
	}
	if status != RoomOpen {
		return fmt.Errorf("%w: room is closed", ErrConflict)
	}
	if asInt64(res.Rows[0][0])+addSize > DefaultRoomAttachmentQuotaBytes {
		return ErrQuotaExceeded
	}
	return nil
}

func (s *Store) AttachFile(ctx context.Context, roomID, participantID string, attach AttachPayload) (ChatEvent, error) {
	if !ValidID(roomID) || !ValidID(attach.AssetID) {
		return ChatEvent{}, ErrInvalidInput
	}
	cleanMIME, err := ValidateAttachment(attach.MIME, attach.Size)
	if err != nil {
		return ChatEvent{}, err
	}
	attach.MIME = cleanMIME
	msgID, err := newRandomID("msg")
	if err != nil {
		return ChatEvent{}, err
	}
	eventID, err := newRandomID("cevt")
	if err != nil {
		return ChatEvent{}, err
	}
	payloadBytes, _ := marshalJSONFast(attach)
	now := s.nowRFC3339()

	roomUpdate := rhiza.SQLStatement{
		SQL:                  `UPDATE pabal_chat_rooms SET last_seq = last_seq + 1, attachment_bytes_total = attachment_bytes_total + ? WHERE id = ? AND status = 'open' AND attachment_bytes_total + ? <= ? RETURNING last_seq`,
		Args:                 []any{attach.Size, roomID, attach.Size, DefaultRoomAttachmentQuotaBytes},
		WantRows:             true,
		ExpectedReturnedRows: int64Ptr(1),
	}
	seq, err := s.execWithSeqStatement(ctx, roomID, eventID, roomUpdate, []rhiza.SQLStatement{{
		SQL:  `INSERT INTO pabal_chat_messages_view(room_id,message_id,parent_message_id,participant_id,visibility,body,attachment_asset_id,attachment_sha256,attachment_name,attachment_mime,attachment_size,edited_at,deleted_at,created_seq,last_seq,created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		Args: []any{roomID, msgID, "", participantID, string(VisibilityShared), "", attach.AssetID, attach.SHA256, attach.Name, attach.MIME, attach.Size, "", "", nil, nil, now},
		OutputRefs: []rhiza.SQLStatementOutputRef{
			{ArgIndex: 13, StatementIndex: 0, ColumnName: "last_seq"},
			{ArgIndex: 14, StatementIndex: 0, ColumnName: "last_seq"},
		},
	}}, eventID, msgID, "", participantID, KindAttach, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		if qErr := s.CheckAttachmentQuota(ctx, roomID, attach.Size); qErr != nil {
			return ChatEvent{}, qErr
		}
		return ChatEvent{}, err
	}
	return ChatEvent{
		RoomID:        roomID,
		Seq:           seq,
		EventID:       eventID,
		MessageID:     msgID,
		ParticipantID: participantID,
		Kind:          KindAttach,
		Visibility:    VisibilityShared,
		PayloadJSON:   string(payloadBytes),
		CreatedAt:     now,
	}, nil
}

func (s *Store) HasAttachment(ctx context.Context, roomID, assetID string, sharedOnly bool) (bool, AttachPayload, error) {
	if !ValidID(roomID) || !ValidID(assetID) {
		return false, AttachPayload{}, ErrInvalidInput
	}
	visFilter := ""
	if sharedOnly {
		visFilter = " AND m.visibility = 'shared'"
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT m.attachment_asset_id, m.attachment_sha256, m.attachment_name, m.attachment_mime, m.attachment_size
FROM pabal_chat_messages_view m
WHERE m.room_id = ? AND m.attachment_asset_id = ? AND m.deleted_at = ''` + visFilter + ` LIMIT 1`,
		Args:        []any{roomID, assetID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return false, AttachPayload{}, err
	}
	if len(res.Rows) == 0 {
		return false, AttachPayload{}, nil
	}
	row := res.Rows[0]
	return true, AttachPayload{
		AssetID: asString(row[0]),
		SHA256:  asString(row[1]),
		Name:    asString(row[2]),
		MIME:    asString(row[3]),
		Size:    asInt64(row[4]),
	}, nil
}

func (s *Store) ListEventsOnlyAfter(ctx context.Context, roomID string, afterSeq int64, sharedOnly bool, limit int) ([]ChatEvent, int64, error) {
	if !ValidID(roomID) {
		return nil, 0, ErrInvalidInput
	}
	if limit <= 0 || limit > DefaultEventPageLimit {
		limit = DefaultEventPageLimit
	}
	visFilter := ""
	if sharedOnly {
		visFilter = " AND visibility = 'shared'"
	}
	evRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT room_id, seq, event_id, message_id, parent_message_id, participant_id, kind, visibility, payload_json, created_at FROM pabal_chat_events WHERE room_id = ? AND seq > ?` + visFilter + ` ORDER BY seq ASC LIMIT ?`,
		Args:        []any{roomID, afterSeq, limit},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, 0, err
	}
	evts := make([]ChatEvent, 0, len(evRes.Rows))
	maxSeq := afterSeq
	for _, row := range evRes.Rows {
		e := ChatEvent{
			RoomID:          asString(row[0]),
			Seq:             asInt64(row[1]),
			EventID:         asString(row[2]),
			MessageID:       asString(row[3]),
			ParentMessageID: asString(row[4]),
			ParticipantID:   asString(row[5]),
			Kind:            EventKind(asString(row[6])),
			Visibility:      Visibility(asString(row[7])),
			PayloadJSON:     asString(row[8]),
			CreatedAt:       asString(row[9]),
		}
		if e.Seq > maxSeq {
			maxSeq = e.Seq
		}
		evts = append(evts, e)
	}
	return evts, maxSeq, nil
}

func (s *Store) ListEventsAfterWithViewer(ctx context.Context, roomID, viewerParticipantID string, afterSeq int64, sharedOnly bool, limit int) ([]ChatEvent, []MessageView, int64, error) {
	return s.ListEventsAfterWithOptions(ctx, roomID, viewerParticipantID, afterSeq, sharedOnly, limit, true, true)
}

func (s *Store) ListEventsAfterWithOptions(ctx context.Context, roomID, viewerParticipantID string, afterSeq int64, sharedOnly bool, limit int, includeEvents, includeMessages bool) ([]ChatEvent, []MessageView, int64, error) {
	if !ValidID(roomID) {
		return nil, nil, 0, ErrInvalidInput
	}
	if limit <= 0 || limit > DefaultEventPageLimit {
		limit = DefaultEventPageLimit
	}
	if !includeEvents && !includeMessages {
		includeEvents = true
		includeMessages = true
	}

	queryMessages := func() ([]MessageView, error) {
		visFilter := ""
		if sharedOnly {
			visFilter = " AND visibility = 'shared'"
		}
		hideFilter := ""
		args := []any{roomID, afterSeq}
		if viewerParticipantID != "" {
			hideFilter = " AND NOT EXISTS (SELECT 1 FROM pabal_chat_hidden_messages h WHERE h.room_id = pabal_chat_messages_view.room_id AND h.message_id = pabal_chat_messages_view.message_id AND h.participant_id = ?)"
			args = append(args, viewerParticipantID)
		}
		args = append(args, limit)
		msgRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT room_id, message_id, parent_message_id, participant_id, visibility, body, attachment_asset_id, attachment_sha256, attachment_name, attachment_mime, attachment_size, edited_at, deleted_at, created_seq, last_seq, created_at FROM pabal_chat_messages_view WHERE room_id = ? AND last_seq > ?` + visFilter + hideFilter + ` ORDER BY last_seq ASC LIMIT ?`,
			Args:        args,
			Consistency: s.rhiza.readConsistency(),
		})
		if err != nil {
			return nil, err
		}
		out := make([]MessageView, 0, len(msgRes.Rows))
		for _, row := range msgRes.Rows {
			out = append(out, MessageView{
				RoomID:            asString(row[0]),
				MessageID:         asString(row[1]),
				ParentMessageID:   asString(row[2]),
				ParticipantID:     asString(row[3]),
				Visibility:        Visibility(asString(row[4])),
				Body:              asString(row[5]),
				AttachmentAssetID: asString(row[6]),
				AttachmentSHA256:  asString(row[7]),
				AttachmentName:    asString(row[8]),
				AttachmentMIME:    asString(row[9]),
				AttachmentSize:    asInt64(row[10]),
				EditedAt:          asString(row[11]),
				DeletedAt:         asString(row[12]),
				CreatedSeq:        asInt64(row[13]),
				LastSeq:           asInt64(row[14]),
				CreatedAt:         asString(row[15]),
			})
		}
		s.enrichMessages(ctx, roomID, viewerParticipantID, out)
		return out, nil
	}

	var (
		evts   []ChatEvent
		msgs   []MessageView
		maxSeq = afterSeq
		evErr  error
		msgErr error
	)

	if includeEvents && includeMessages {
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			evts, maxSeq, evErr = s.ListEventsOnlyAfter(ctx, roomID, afterSeq, sharedOnly, limit)
		}()
		go func() {
			defer wg.Done()
			msgs, msgErr = queryMessages()
		}()
		wg.Wait()
	} else if includeEvents {
		evts, maxSeq, evErr = s.ListEventsOnlyAfter(ctx, roomID, afterSeq, sharedOnly, limit)
	} else {
		msgs, msgErr = queryMessages()
	}
	if evErr != nil {
		return nil, nil, 0, evErr
	}
	if msgErr != nil {
		return nil, nil, 0, msgErr
	}
	if !includeEvents {
		for i := range msgs {
			if msgs[i].LastSeq > maxSeq {
				maxSeq = msgs[i].LastSeq
			}
		}
	}
	return evts, msgs, maxSeq, nil
}

func (s *Store) enrichMessages(ctx context.Context, roomID, viewerParticipantID string, msgs []MessageView) {
	if len(msgs) == 0 {
		return
	}

	// Build IN-clause for page-scoped pin and reaction queries so we never scan the entire room.
	placeholders := strings.Repeat("?,", len(msgs))
	placeholders = placeholders[:len(placeholders)-1]
	inArgs := make([]any, 0, len(msgs)+1)
	inArgs = append(inArgs, roomID)
	for i := range msgs {
		inArgs = append(inArgs, msgs[i].MessageID)
	}

	var (
		names        map[string]string
		kinds        map[string]ParticipantKind
		readSeqs     []int64
		pinned       map[string]bool
		reactsByMsg  map[string][]ReactionCount
		wg           sync.WaitGroup
	)

	wg.Add(3)
	go func() {
		defer wg.Done()
		if pRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT participant_id, display_name, kind, last_read_seq, revoked_at FROM pabal_chat_participants WHERE room_id = ?`,
			Args:        []any{roomID},
			Consistency: s.rhiza.readConsistency(),
		}); err == nil {
			names = make(map[string]string, len(pRes.Rows))
			kinds = make(map[string]ParticipantKind, len(pRes.Rows))
			readSeqs = make([]int64, 0, len(pRes.Rows))
			for _, r := range pRes.Rows {
				if len(r) == 5 {
					pid := asString(r[0])
					names[pid] = asString(r[1])
					kinds[pid] = ParticipantKind(asString(r[2]))
					if asString(r[4]) == "" {
						readSeqs = append(readSeqs, asInt64(r[3]))
					}
				}
			}
			slices.Sort(readSeqs)
		}
	}()

	go func() {
		defer wg.Done()
		if pinRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT message_id FROM pabal_chat_pins WHERE room_id = ? AND message_id IN (` + placeholders + `)`,
			Args:        inArgs,
			Consistency: s.rhiza.readConsistency(),
		}); err == nil && len(pinRes.Rows) > 0 {
			pinned = make(map[string]bool, len(pinRes.Rows))
			for _, r := range pinRes.Rows {
				if len(r) == 1 {
					pinned[asString(r[0])] = true
				}
			}
		}
	}()

	go func() {
		defer wg.Done()
		if rRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
			SQL:         `SELECT message_id, participant_id, emoji FROM pabal_chat_reactions WHERE room_id = ? AND message_id IN (` + placeholders + `)`,
			Args:        inArgs,
			Consistency: s.rhiza.readConsistency(),
		}); err == nil && len(rRes.Rows) > 0 {
			type emojiAgg struct {
				idx map[string]int
				out []ReactionCount
			}
			agg := make(map[string]*emojiAgg, len(rRes.Rows))
			for _, r := range rRes.Rows {
				if len(r) != 3 {
					continue
				}
				mid := asString(r[0])
				pid := asString(r[1])
				emoji := asString(r[2])
				a := agg[mid]
				if a == nil {
					a = &emojiAgg{idx: make(map[string]int, 4)}
					agg[mid] = a
				}
				pos, ok := a.idx[emoji]
				if !ok {
					pos = len(a.out)
					a.idx[emoji] = pos
					a.out = append(a.out, ReactionCount{Emoji: emoji})
				}
				a.out[pos].Count++
				if viewerParticipantID != "" && pid == viewerParticipantID {
					a.out[pos].Selected = true
				}
			}
			reactsByMsg = make(map[string][]ReactionCount, len(agg))
			for mid, a := range agg {
				reactsByMsg[mid] = a.out
			}
		}
	}()

	wg.Wait()

	nReaders := len(readSeqs)
	for i := range msgs {
		m := &msgs[i]
		if n := names[m.ParticipantID]; n != "" {
			m.ParticipantName = n
		} else {
			m.ParticipantName = m.ParticipantID
		}
		m.ParticipantKind = kinds[m.ParticipantID]
		if pinned != nil {
			m.Pinned = pinned[m.MessageID]
		}
		if nReaders > 0 {
			// Count participants whose last_read_seq >= m.LastSeq via binary search.
			firstGE := sort.Search(nReaders, func(j int) bool {
				return readSeqs[j] >= m.LastSeq
			})
			m.ReadByCount = nReaders - firstGE
		}
		if reactsByMsg != nil {
			if rc := reactsByMsg[m.MessageID]; len(rc) > 0 {
				m.Reactions = rc
			}
		}
	}
}

func (s *Store) ToggleReaction(ctx context.Context, roomID, messageID, participantID, emoji string, sharedOnly bool) (bool, ChatEvent, error) {
	emoji = strings.TrimSpace(emoji)
	if !ValidID(roomID) || !ValidID(messageID) || !ValidID(participantID) || emoji == "" || len(emoji) > 32 {
		return false, ChatEvent{}, ErrInvalidInput
	}
	if err := s.messageAccessible(ctx, roomID, messageID, sharedOnly); err != nil {
		return false, ChatEvent{}, err
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT 1 FROM pabal_chat_reactions WHERE room_id = ? AND message_id = ? AND participant_id = ? AND emoji = ?`,
		Args:        []any{roomID, messageID, participantID, emoji},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return false, ChatEvent{}, err
	}
	added := len(res.Rows) == 0
	now := s.nowRFC3339()
	payloadBytes, _ := marshalJSONFast(ReactionPayload{Emoji: emoji, Added: added})
	evtID, err := newRandomID("evt")
	if err != nil {
		return false, ChatEvent{}, err
	}
	var reactStmt rhiza.SQLStatement
	if added {
		reactStmt = rhiza.SQLStatement{
			SQL:  `INSERT OR IGNORE INTO pabal_chat_reactions(room_id,message_id,participant_id,emoji,created_at) VALUES(?,?,?,?,?)`,
			Args: []any{roomID, messageID, participantID, emoji, now},
		}
	} else {
		reactStmt = rhiza.SQLStatement{
			SQL:  `DELETE FROM pabal_chat_reactions WHERE room_id = ? AND message_id = ? AND participant_id = ? AND emoji = ?`,
			Args: []any{roomID, messageID, participantID, emoji},
		}
	}
	seq, err := s.allocateSeqAndExec(ctx, roomID, "react-"+evtID, []rhiza.SQLStatement{reactStmt}, evtID, messageID, "", participantID, KindReact, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		return false, ChatEvent{}, err
	}
	return added, ChatEvent{
		RoomID: roomID, Seq: seq, EventID: evtID, MessageID: messageID,
		ParticipantID: participantID, Kind: KindReact, Visibility: VisibilityShared,
		PayloadJSON: string(payloadBytes), CreatedAt: now,
	}, nil
}

func (s *Store) SetPinned(ctx context.Context, roomID, messageID, participantID string, pinned, sharedOnly bool) (ChatEvent, error) {
	if !ValidID(roomID) || !ValidID(messageID) || !ValidID(participantID) {
		return ChatEvent{}, ErrInvalidInput
	}
	if err := s.messageAccessible(ctx, roomID, messageID, sharedOnly); err != nil {
		return ChatEvent{}, err
	}
	now := s.nowRFC3339()
	payloadBytes, _ := marshalJSONFast(PinPayload{Pinned: pinned})
	evtID, err := newRandomID("evt")
	if err != nil {
		return ChatEvent{}, err
	}
	var pinStmt rhiza.SQLStatement
	if pinned {
		pinStmt = rhiza.SQLStatement{
			SQL:  `INSERT OR REPLACE INTO pabal_chat_pins(room_id,message_id,pinned_by,created_at) VALUES(?,?,?,?)`,
			Args: []any{roomID, messageID, participantID, now},
		}
	} else {
		pinStmt = rhiza.SQLStatement{
			SQL:  `DELETE FROM pabal_chat_pins WHERE room_id = ? AND message_id = ?`,
			Args: []any{roomID, messageID},
		}
	}
	seq, err := s.allocateSeqAndExec(ctx, roomID, "pin-"+evtID, []rhiza.SQLStatement{pinStmt}, evtID, messageID, "", participantID, KindPin, VisibilityShared, string(payloadBytes), now, "", nil)
	if err != nil {
		return ChatEvent{}, err
	}
	return ChatEvent{
		RoomID: roomID, Seq: seq, EventID: evtID, MessageID: messageID,
		ParticipantID: participantID, Kind: KindPin, Visibility: VisibilityShared,
		PayloadJSON: string(payloadBytes), CreatedAt: now,
	}, nil
}

func (s *Store) ListPinnedMessages(ctx context.Context, roomID string, sharedOnly bool) ([]PinnedMessage, error) {
	if !ValidID(roomID) {
		return nil, ErrInvalidInput
	}
	visFilter := ""
	if sharedOnly {
		visFilter = " AND m.visibility = 'shared'"
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT p.room_id, p.message_id, COALESCE(pt.display_name, m.participant_id), CASE WHEN m.body != '' THEN m.body ELSE COALESCE(m.attachment_name, '') END, p.pinned_by, p.created_at
		      FROM pabal_chat_pins p
		      JOIN pabal_chat_messages_view m ON m.room_id = p.room_id AND m.message_id = p.message_id
		      LEFT JOIN pabal_chat_participants pt ON pt.room_id = m.room_id AND pt.participant_id = m.participant_id
		      WHERE p.room_id = ? AND m.deleted_at = ''` + visFilter + `
		      ORDER BY p.created_at DESC LIMIT 20`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, err
	}
	out := make([]PinnedMessage, 0, len(res.Rows))
	for _, r := range res.Rows {
		if len(r) == 6 {
			out = append(out, PinnedMessage{
				RoomID:    asString(r[0]),
				MessageID: asString(r[1]),
				Author:    asString(r[2]),
				Body:      asString(r[3]),
				PinnedBy:  asString(r[4]),
				CreatedAt: asString(r[5]),
			})
		}
	}
	return out, nil
}

func (s *Store) SearchMessages(ctx context.Context, roomID, viewerParticipantID, query string, sharedOnly bool) ([]MessageView, error) {
	if !ValidID(roomID) {
		return nil, ErrInvalidInput
	}
	q := strings.TrimSpace(query)
	if q == "" {
		return nil, nil
	}
	visFilter := ""
	if sharedOnly {
		visFilter = " AND visibility = 'shared'"
	}
	hideFilter := ""
	args := []any{roomID, "%" + q + "%", "%" + q + "%"}
	if viewerParticipantID != "" {
		hideFilter = " AND NOT EXISTS (SELECT 1 FROM pabal_chat_hidden_messages h WHERE h.room_id = pabal_chat_messages_view.room_id AND h.message_id = pabal_chat_messages_view.message_id AND h.participant_id = ?)"
		args = append(args, viewerParticipantID)
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT room_id, message_id, parent_message_id, participant_id, visibility, body, attachment_asset_id, attachment_sha256, attachment_name, attachment_mime, attachment_size, edited_at, deleted_at, created_seq, last_seq, created_at
		      FROM pabal_chat_messages_view
		      WHERE room_id = ? AND deleted_at = '' AND (body LIKE ? OR attachment_name LIKE ?)` + visFilter + hideFilter + ` ORDER BY last_seq DESC LIMIT 50`,
		Args:        args,
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, err
	}
	msgs := make([]MessageView, 0, len(res.Rows))
	for _, row := range res.Rows {
		msgs = append(msgs, MessageView{
			RoomID:            asString(row[0]),
			MessageID:         asString(row[1]),
			ParentMessageID:   asString(row[2]),
			ParticipantID:     asString(row[3]),
			Visibility:        Visibility(asString(row[4])),
			Body:              asString(row[5]),
			AttachmentAssetID: asString(row[6]),
			AttachmentSHA256:  asString(row[7]),
			AttachmentName:    asString(row[8]),
			AttachmentMIME:    asString(row[9]),
			AttachmentSize:    asInt64(row[10]),
			EditedAt:          asString(row[11]),
			DeletedAt:         asString(row[12]),
			CreatedSeq:        asInt64(row[13]),
			LastSeq:           asInt64(row[14]),
			CreatedAt:         asString(row[15]),
		})
	}
	s.enrichMessages(ctx, roomID, viewerParticipantID, msgs)
	return msgs, nil
}

// GetMessage returns a single message view by message_id (used for on-demand
// full-body fetches when timelines are loaded with max_body_bytes previews).
func (s *Store) GetMessage(ctx context.Context, roomID, messageID, viewerParticipantID string, sharedOnly bool) (MessageView, error) {
	if !ValidID(roomID) || !ValidID(messageID) {
		return MessageView{}, ErrInvalidInput
	}
	visFilter := ""
	if sharedOnly {
		visFilter = " AND visibility = 'shared'"
	}
	hideFilter := ""
	args := []any{roomID, messageID}
	if viewerParticipantID != "" {
		hideFilter = " AND NOT EXISTS (SELECT 1 FROM pabal_chat_hidden_messages h WHERE h.room_id = pabal_chat_messages_view.room_id AND h.message_id = pabal_chat_messages_view.message_id AND h.participant_id = ?)"
		args = append(args, viewerParticipantID)
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT room_id, message_id, parent_message_id, participant_id, visibility, body, attachment_asset_id, attachment_sha256, attachment_name, attachment_mime, attachment_size, edited_at, deleted_at, created_seq, last_seq, created_at
		      FROM pabal_chat_messages_view
		      WHERE room_id = ? AND message_id = ?` + visFilter + hideFilter + ` LIMIT 1`,
		Args:        args,
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return MessageView{}, err
	}
	if len(res.Rows) == 0 {
		return MessageView{}, ErrNotFound
	}
	row := res.Rows[0]
	msgs := []MessageView{{
		RoomID:            asString(row[0]),
		MessageID:         asString(row[1]),
		ParentMessageID:   asString(row[2]),
		ParticipantID:     asString(row[3]),
		Visibility:        Visibility(asString(row[4])),
		Body:              asString(row[5]),
		AttachmentAssetID: asString(row[6]),
		AttachmentSHA256:  asString(row[7]),
		AttachmentName:    asString(row[8]),
		AttachmentMIME:    asString(row[9]),
		AttachmentSize:    asInt64(row[10]),
		EditedAt:          asString(row[11]),
		DeletedAt:         asString(row[12]),
		CreatedSeq:        asInt64(row[13]),
		LastSeq:           asInt64(row[14]),
		CreatedAt:         asString(row[15]),
	}}
	s.enrichMessages(ctx, roomID, viewerParticipantID, msgs)
	return msgs[0], nil
}

func (s *Store) RevokeInviteOrParticipant(ctx context.Context, workspaceID, roomID, revokeID, inviteID, participantID string, revokeAll bool, actor string) ([]string, error) {
	if _, err := s.GetRoom(ctx, workspaceID, roomID); err != nil {
		return nil, err
	}
	if strings.TrimSpace(revokeID) == "" {
		var err error
		revokeID, err = newRandomID("rev")
		if err != nil {
			return nil, err
		}
	}
	now := s.nowRFC3339()
	var revokedParts []string
	if revokeAll || participantID != "" {
		qSQL := `SELECT participant_id FROM pabal_chat_participants WHERE room_id = ? AND kind IN ('guest', 'external_org') AND revoked_at = ''`
		qArgs := []any{roomID}
		if !revokeAll && participantID != "" {
			qSQL += ` AND participant_id = ?`
			qArgs = append(qArgs, participantID)
		}
		if qRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{SQL: qSQL, Args: qArgs, Consistency: s.rhiza.readConsistency()}); err == nil {
			for _, r := range qRes.Rows {
				revokedParts = append(revokedParts, asString(r[0]))
			}
		}
	}
	var stmts []rhiza.SQLStatement
	if revokeAll {
		stmts = append(stmts,
			rhiza.SQLStatement{SQL: `UPDATE pabal_chat_invites SET revoked_at = ? WHERE room_id = ? AND revoked_at = ''`, Args: []any{now, roomID}},
			rhiza.SQLStatement{SQL: `UPDATE pabal_chat_participants SET revoked_at = ?, guest_token_hash = '' WHERE room_id = ? AND kind IN ('guest', 'external_org') AND revoked_at = ''`, Args: []any{now, roomID}},
		)
	} else {
		if inviteID != "" {
			stmts = append(stmts, rhiza.SQLStatement{SQL: `UPDATE pabal_chat_invites SET revoked_at = ? WHERE room_id = ? AND invite_id = ? AND revoked_at = ''`, Args: []any{now, roomID, inviteID}})
		}
		if participantID != "" {
			stmts = append(stmts, rhiza.SQLStatement{SQL: `UPDATE pabal_chat_participants SET revoked_at = ?, guest_token_hash = '' WHERE room_id = ? AND participant_id = ? AND kind IN ('guest', 'external_org') AND revoked_at = ''`, Args: []any{now, roomID, participantID}})
		}
	}
	if len(stmts) == 0 {
		return nil, fmt.Errorf("%w: specify invite_id, participant_id, or all=true", ErrInvalidInput)
	}
	eventID, err := newRandomID("cevt")
	if err != nil {
		return nil, err
	}
	payloadBytes, _ := marshalJSONFast(LifecyclePayload{InviteID: inviteID, TargetParticipantID: participantID})
	if _, err := s.allocateSeqAndExec(ctx, roomID, "revoke-"+revokeID, stmts, eventID, "", "", actor, KindRevoke, VisibilityShared, string(payloadBytes), now, "", nil); err != nil {
		return nil, err
	}
	s.emit(ctx, "chat.invite.revoked", workspaceID, roomID, actor, "chat:revoke:"+roomID+":"+revokeID)
	return revokedParts, nil
}

func (s *Store) ClaimGuestParticipant(ctx context.Context, roomID, rawGuestToken, principalRef, displayName string) (Participant, string, error) {
	principalRef = strings.TrimSpace(principalRef)
	if !ValidID(roomID) || strings.TrimSpace(rawGuestToken) == "" || !ValidID(principalRef) {
		return Participant{}, "", ErrInvalidInput
	}
	room, err := s.GetRoomByID(ctx, roomID)
	if err != nil {
		return Participant{}, "", err
	}
	memRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT 1 FROM pabal_chat_participants WHERE room_id = ? AND principal_ref = ? AND revoked_at = '' LIMIT 1`,
		Args:        []any{room.ID, principalRef},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Participant{}, "", err
	}
	if len(memRes.Rows) > 0 {
		return Participant{}, "", fmt.Errorf("%w: principal already in room", ErrConflict)
	}
	hash := HashToken(rawGuestToken)
	gRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT room_id, participant_id, party_id, kind, principal_ref, display_name, role, notification_policy, last_read_seq, revoked_at, claimed_at, created_at FROM pabal_chat_participants WHERE room_id = ? AND guest_token_hash = ? AND kind = 'guest' AND revoked_at = '' AND claimed_at = ''`,
		Args:        []any{room.ID, hash},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Participant{}, "", err
	}
	if len(gRes.Rows) == 0 {
		return Participant{}, "", ErrForbidden
	}
	part, err := scanParticipantRow(gRes.Rows[0])
	if err != nil {
		return Participant{}, "", err
	}
	if dn := strings.TrimSpace(displayName); dn != "" {
		part.DisplayName = truncateRunes(dn, 80)
	}
	newClaimedToken, newClaimedHash, err := NewCSPRNGToken()
	if err != nil {
		return Participant{}, "", err
	}
	now := s.nowRFC3339()
	eventID, err := newRandomID("cevt")
	if err != nil {
		return Participant{}, "", err
	}
	payloadBytes, _ := marshalJSONFast(LifecyclePayload{TargetParticipantID: part.ParticipantID, ClaimedPrincipal: principalRef})
	if _, err := s.allocateSeqAndExec(ctx, room.ID, "claim-"+part.ParticipantID, []rhiza.SQLStatement{{
		SQL:                  `UPDATE pabal_chat_participants SET kind = 'external_org', principal_ref = ?, guest_token_hash = ?, display_name = ?, claimed_at = ? WHERE room_id = ? AND participant_id = ? AND claimed_at = '' AND revoked_at = ''`,
		Args:                 []any{principalRef, newClaimedHash, part.DisplayName, now, room.ID, part.ParticipantID},
		ExpectedRowsAffected: int64Ptr(1),
	}}, eventID, "", "", part.ParticipantID, KindClaim, VisibilityShared, string(payloadBytes), now, "", nil); err != nil {
		return Participant{}, "", err
	}
	s.emit(ctx, "chat.participant.claimed", room.WorkspaceID, room.ID, principalRef, "chat:claim:"+room.ID+":"+part.ParticipantID)
	part.Kind = ParticipantExternalOrg
	part.PrincipalRef = principalRef
	part.ClaimedAt = now
	return part, newClaimedToken, nil
}

// FindDirectPrivateRoom returns an existing open 2-person internal_private room shared by both members.
func (s *Store) FindDirectPrivateRoom(ctx context.Context, workspaceID, actorPrincipalRef, targetPrincipalRef string) (Room, bool, error) {
	actorPrincipalRef = strings.TrimSpace(actorPrincipalRef)
	targetPrincipalRef = strings.TrimSpace(targetPrincipalRef)
	if !ValidID(workspaceID) || actorPrincipalRef == "" || targetPrincipalRef == "" || actorPrincipalRef == targetPrincipalRef {
		return Room{}, false, nil
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL: `SELECT r.id, r.workspace_id, r.title, r.status, r.scope, r.last_seq, r.evicted_through_seq, r.session_epoch, r.attachment_bytes_total, r.archived_at, r.deleted_at, r.created_by, r.created_at
FROM pabal_chat_rooms r
WHERE r.workspace_id = ?
  AND r.status = 'open'
  AND r.scope = 'internal_private'
  AND EXISTS (
    SELECT 1 FROM pabal_chat_participants p1
    WHERE p1.room_id = r.id AND p1.principal_ref = ? AND p1.kind = 'member' AND p1.revoked_at = ''
  )
  AND EXISTS (
    SELECT 1 FROM pabal_chat_participants p2
    WHERE p2.room_id = r.id AND p2.principal_ref = ? AND p2.kind = 'member' AND p2.revoked_at = ''
  )
  AND (
    SELECT COUNT(*) FROM pabal_chat_participants pa
    WHERE pa.room_id = r.id AND pa.kind = 'member' AND pa.revoked_at = ''
  ) = 2
ORDER BY r.created_at DESC
LIMIT 1`,
		Args:        []any{workspaceID, actorPrincipalRef, targetPrincipalRef},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return Room{}, false, fmt.Errorf("find direct private room: %w", err)
	}
	if len(res.Rows) == 0 {
		return Room{}, false, nil
	}
	rm, err := scanRoomRow(res.Rows[0])
	if err != nil {
		return Room{}, false, err
	}
	return rm, true, nil
}

// ListInvites returns invite records for an external room (internal rooms return ErrForbidden).
func (s *Store) ListInvites(ctx context.Context, workspaceID, roomID string) ([]Invite, error) {
	room, err := s.GetRoom(ctx, workspaceID, roomID)
	if err != nil {
		return nil, err
	}
	if !room.Scope.AllowsExternalInvites() {
		return nil, fmt.Errorf("%w: external invites are only available for external rooms", ErrForbidden)
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT invite_id, room_id, expires_at, revoked_at, created_by, created_at FROM pabal_chat_invites WHERE room_id = ? ORDER BY created_at DESC LIMIT 50`,
		Args:        []any{room.ID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, fmt.Errorf("list chat invites: %w", err)
	}
	invites := make([]Invite, 0, len(res.Rows))
	for _, row := range res.Rows {
		if len(row) < 6 {
			continue
		}
		invites = append(invites, Invite{
			InviteID:  asString(row[0]),
			RoomID:    asString(row[1]),
			ExpiresAt: asString(row[2]),
			RevokedAt: asString(row[3]),
			CreatedBy: asString(row[4]),
			CreatedAt: asString(row[5]),
		})
	}
	return invites, nil
}

// CreateInvite issues a new guest invite token for an open external room.
func (s *Store) CreateInvite(ctx context.Context, workspaceID, roomID, actor string, ttl time.Duration) (Invite, string, error) {
	room, err := s.GetRoom(ctx, workspaceID, roomID)
	if err != nil {
		return Invite{}, "", err
	}
	if room.Status != RoomOpen {
		return Invite{}, "", fmt.Errorf("%w: room is not open", ErrConflict)
	}
	if !room.Scope.AllowsExternalInvites() {
		return Invite{}, "", fmt.Errorf("%w: external invites cannot be issued for internal rooms", ErrForbidden)
	}
	if ttl <= 0 {
		ttl = 7 * 24 * time.Hour
	} else if ttl < time.Hour {
		ttl = time.Hour
	} else if ttl > 30*24*time.Hour {
		ttl = 30 * 24 * time.Hour
	}
	inviteID, err := newRandomID("inv")
	if err != nil {
		return Invite{}, "", err
	}
	rawToken, tokenHash, err := NewCSPRNGToken()
	if err != nil {
		return Invite{}, "", err
	}
	now := s.nowRFC3339()
	expiresAt := time.Now().UTC().Add(ttl).Format(time.RFC3339Nano)
	res, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("chat-create-invite", HashToken(inviteID)[:16]),
		Statements: []rhiza.SQLStatement{{
			SQL:                  `INSERT INTO pabal_chat_invites(invite_id,room_id,token_hash,expires_at,revoked_at,created_by,created_at) SELECT ?,?,?,?,?,?,? WHERE EXISTS (SELECT 1 FROM pabal_chat_rooms WHERE id = ? AND status = 'open')`,
			Args:                 []any{inviteID, room.ID, tokenHash, expiresAt, "", actor, now, room.ID},
			ExpectedRowsAffected: int64Ptr(1),
		}},
	})
	if err != nil {
		return Invite{}, "", fmt.Errorf("create chat invite: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return Invite{}, "", fmt.Errorf("%w: invite create rejected (%s)", ErrConflict, res.Status)
	}
	s.emit(ctx, "chat.invite.created", workspaceID, room.ID, actor, "chat:invite:create:"+inviteID)
	return Invite{
		InviteID:  inviteID,
		RoomID:    room.ID,
		ExpiresAt: expiresAt,
		CreatedBy: actor,
		CreatedAt: now,
	}, rawToken, nil
}

func validExtractedKind(kind ExtractedKind) bool {
	return kind == ExtractedTodo || kind == ExtractedSchedule || kind == ExtractedSummary
}

func (s *Store) CreateExtractedItem(ctx context.Context, roomID string, kind ExtractedKind, visibility Visibility, partyID, title, body, dueAt string) (ExtractedItem, error) {
	if !ValidID(roomID) || strings.TrimSpace(partyID) == "" || !validExtractedKind(kind) {
		return ExtractedItem{}, ErrInvalidInput
	}
	cleanTitle, err := ValidateTitle(title)
	if err != nil {
		return ExtractedItem{}, err
	}
	if len(body) > MaxBodyBytes || len(dueAt) > 64 {
		return ExtractedItem{}, fmt.Errorf("%w: body or due_at exceeds limit", ErrInvalidInput)
	}
	if visibility != VisibilityShared && visibility != VisibilityPartyPrivate {
		return ExtractedItem{}, fmt.Errorf("%w: invalid visibility", ErrInvalidInput)
	}
	room, err := s.GetRoomByID(ctx, roomID)
	if err != nil {
		return ExtractedItem{}, err
	}
	if room.Status != RoomOpen {
		return ExtractedItem{}, fmt.Errorf("%w: room is closed", ErrConflict)
	}
	itemID, err := newRandomID("ext")
	if err != nil {
		return ExtractedItem{}, err
	}
	now := s.nowRFC3339()
	res, err := s.rhiza.db.Execute(ctx, rhiza.ExecuteRequest{
		RequestID: requestID("chat-ext", HashToken(itemID)[:16]),
		Statements: []rhiza.SQLStatement{{
			SQL:  `INSERT INTO pabal_chat_extracted_items(id,room_id,kind,visibility,party_id,title,body,due_at,status,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)`,
			Args: []any{itemID, roomID, string(kind), string(visibility), partyID, cleanTitle, strings.TrimSpace(body), strings.TrimSpace(dueAt), "open", now},
		}},
	})
	if err != nil {
		return ExtractedItem{}, fmt.Errorf("insert extracted item: %w", err)
	}
	if res.Status != rhiza.MutationCommitted {
		return ExtractedItem{}, fmt.Errorf("%w: insert extracted item rejected (%s)", ErrConflict, res.Status)
	}
	return ExtractedItem{
		ID:         itemID,
		RoomID:     roomID,
		Kind:       kind,
		Visibility: visibility,
		PartyID:    partyID,
		Title:      cleanTitle,
		Body:       strings.TrimSpace(body),
		DueAt:      strings.TrimSpace(dueAt),
		Status:     "open",
		CreatedAt:  now,
	}, nil
}

func (s *Store) ListExtractedItems(ctx context.Context, roomID, requesterPartyID string, sharedOnly bool) ([]ExtractedItem, error) {
	if !ValidID(roomID) {
		return nil, ErrInvalidInput
	}
	if !sharedOnly && strings.TrimSpace(requesterPartyID) == "" {
		return nil, fmt.Errorf("%w: requester party_id is required", ErrInvalidInput)
	}
	query := `SELECT id, room_id, kind, visibility, party_id, title, body, due_at, status, created_at FROM pabal_chat_extracted_items WHERE room_id = ? AND visibility = 'shared' ORDER BY created_at DESC LIMIT 100`
	args := []any{roomID}
	if !sharedOnly {
		query = `SELECT id, room_id, kind, visibility, party_id, title, body, due_at, status, created_at FROM pabal_chat_extracted_items WHERE room_id = ? AND (visibility = 'shared' OR (visibility = 'party_private' AND party_id = ?)) ORDER BY created_at DESC LIMIT 100`
		args = []any{roomID, requesterPartyID}
	}
	res, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         query,
		Args:        args,
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, fmt.Errorf("list extracted items: %w", err)
	}
	items := make([]ExtractedItem, 0, len(res.Rows))
	for _, row := range res.Rows {
		items = append(items, ExtractedItem{
			ID:         asString(row[0]),
			RoomID:     asString(row[1]),
			Kind:       ExtractedKind(asString(row[2])),
			Visibility: Visibility(asString(row[3])),
			PartyID:    asString(row[4]),
			Title:      asString(row[5]),
			Body:       asString(row[6]),
			DueAt:      asString(row[7]),
			Status:     asString(row[8]),
			CreatedAt:  asString(row[9]),
		})
	}
	return items, nil
}

// ExtractItemsFromRoom runs a 2-pass extraction over active messages in roomID.
func (s *Store) ExtractItemsFromRoom(ctx context.Context, roomID, partyID string) ([]ExtractedItem, error) {
	if s == nil || s.rhiza == nil || s.rhiza.db == nil {
		return nil, fmt.Errorf("%w: store unavailable", ErrInvalidInput)
	}
	msgRes, err := s.rhiza.db.Query(ctx, rhiza.QueryRequest{
		SQL:         `SELECT message_id, visibility, body FROM pabal_chat_messages_view WHERE room_id = ? AND deleted_at = '' AND body != '' ORDER BY last_seq ASC LIMIT 200`,
		Args:        []any{roomID},
		Consistency: s.rhiza.readConsistency(),
	})
	if err != nil {
		return nil, err
	}
	existing, err := s.ListExtractedItems(ctx, roomID, partyID, false)
	if err != nil {
		return nil, err
	}
	seenTitles := make(map[string]struct{}, len(existing))
	for _, it := range existing {
		seenTitles[strings.TrimSpace(it.Title)] = struct{}{}
	}
	var created []ExtractedItem
	for _, row := range msgRes.Rows {
		if len(row) < 3 {
			continue
		}
		body := strings.TrimSpace(asString(row[2]))
		if body == "" {
			continue
		}
		var (
			kind  ExtractedKind
			title string
			vis   = VisibilityShared
		)
		switch {
		case strings.HasPrefix(body, "[할 일] "):
			kind = ExtractedTodo
			title = strings.TrimSpace(strings.TrimPrefix(body, "[할 일] "))
		case strings.HasPrefix(body, "[일정] "):
			kind = ExtractedSchedule
			title = strings.TrimSpace(strings.TrimPrefix(body, "[일정] "))
		case strings.HasPrefix(body, "[요약] "):
			kind = ExtractedSummary
			title = strings.TrimSpace(strings.TrimPrefix(body, "[요약] "))
		case strings.HasPrefix(body, "[내부] "):
			kind = ExtractedSummary
			title = strings.TrimSpace(strings.TrimPrefix(body, "[내부] "))
			vis = VisibilityPartyPrivate
		case strings.Contains(body, "점검") || strings.Contains(body, "확인 필요") || strings.Contains(body, "까지"):
			kind = ExtractedTodo
			title = truncateRunes(body, 80)
		default:
			continue
		}
		if asString(row[1]) == string(VisibilityPartyPrivate) || strings.Contains(body, "[내부]") {
			vis = VisibilityPartyPrivate
		}
		title = truncateRunes(title, 120)
		if title == "" {
			continue
		}
		if _, dup := seenTitles[title]; dup {
			continue
		}
		item, err := s.CreateExtractedItem(ctx, roomID, kind, vis, partyID, title, body, "")
		if err != nil {
			continue
		}
		seenTitles[title] = struct{}{}
		created = append(created, item)
	}
	return created, nil
}
