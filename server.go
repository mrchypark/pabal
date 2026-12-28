package pabal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/mrchypark/rhiza/pkg/managedruntime"
)

const (
	GuestCookieName  = "pabal_chat_guest"
	GuestTokenHeader = "X-Pabal-Guest-Token"
	SeqHeader        = "X-Pabal-Seq"
	MinSeqHeader     = "X-Pabal-Min-Seq"
)

type roomSubscriber struct {
	participantID string
	ch            chan ChatEvent
	typingCh      chan string
	done          chan struct{}
	closeOnce     sync.Once
}

func (s *roomSubscriber) close() {
	s.closeOnce.Do(func() { close(s.done) })
}

type roomHub struct {
	mu   sync.Mutex
	subs map[string]map[*roomSubscriber]struct{}
}

func newRoomHub() *roomHub {
	return &roomHub{subs: make(map[string]map[*roomSubscriber]struct{})}
}

func (h *roomHub) subscribe(roomID, participantID string) *roomSubscriber {
	sub := &roomSubscriber{
		participantID: participantID,
		ch:            make(chan ChatEvent, 32),
		typingCh:      make(chan string, 8),
		done:          make(chan struct{}),
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[roomID] == nil {
		h.subs[roomID] = make(map[*roomSubscriber]struct{})
	}
	h.subs[roomID][sub] = struct{}{}
	return sub
}

func (h *roomHub) unsubscribe(roomID string, sub *roomSubscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if m := h.subs[roomID]; m != nil {
		delete(m, sub)
		if len(m) == 0 {
			delete(h.subs, roomID)
		}
	}
}

func (h *roomHub) broadcast(evt ChatEvent) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subs[evt.RoomID] {
		select {
		case sub.ch <- evt:
		default:
			sub.close()
		}
	}
}

func (h *roomHub) broadcastTyping(roomID, participantID, displayName string) {
	payload, _ := marshalJSONFast(map[string]string{
		"participant_id": participantID,
		"display_name":   displayName,
	})
	msg := string(payload)
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subs[roomID] {
		if sub.participantID == participantID {
			continue
		}
		select {
		case sub.typingCh <- msg:
		default:
		}
	}
}

func (h *roomHub) revokeParticipants(roomID string, participantIDs []string) {
	if len(participantIDs) == 0 {
		return
	}
	target := make(map[string]struct{}, len(participantIDs))
	for _, id := range participantIDs {
		target[id] = struct{}{}
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for sub := range h.subs[roomID] {
		if _, ok := target[sub.participantID]; ok {
			sub.close()
		}
	}
}

type rateBucket struct {
	windowStart time.Time
	count       int
}

type guestRateLimiter struct {
	mu      sync.Mutex
	buckets map[string]*rateBucket
}

func newGuestRateLimiter() *guestRateLimiter {
	return &guestRateLimiter{buckets: make(map[string]*rateBucket)}
}

func (l *guestRateLimiter) allow(key string, maxPerMin int) bool {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.buckets) > 256 {
		for k, v := range l.buckets {
			if now.Sub(v.windowStart) >= time.Minute {
				delete(l.buckets, k)
			}
		}
	}
	b, ok := l.buckets[key]
	if !ok || now.Sub(b.windowStart) >= time.Minute {
		l.buckets[key] = &rateBucket{windowStart: now, count: 1}
		return true
	}
	if b.count >= maxPerMin {
		return false
	}
	b.count++
	return true
}

// ServerConfig wires dependencies into a pabal HTTP/SSE Server.
type ServerConfig struct {
	Rhiza              *RhizaStore
	Blobs              BlobStore
	Authorizer         Authorizer
	Sink               EventSink
	Alerts             AlertDispatcher
	Agent              AgentInvoker
	Archive            ArchiveConfig
	InviteURLPrefix    string
	GuestCookieName    string
	GuestTokenHeader   string
	StreamTicketSecret string
	StreamTicketTTL    time.Duration
	StreamURLPrefix    string
}

// Server serves pabal's HTTP and SSE chat endpoints.
type Server struct {
	Store            *Store
	Blobs            BlobStore
	SegCache         *SegmentCache
	Authz            Authorizer
	Alerts           AlertDispatcher
	Agent            AgentInvoker
	inviteURLPrefix  string
	guestCookieName  string
	guestTokenHeader string
	hub              *roomHub
	limiter          *guestRateLimiter
	respCache        *eventsResponseCache
	metaCache        *authMetaCache
	ticketSigner     *streamTicketSigner
	cacheEnabled     atomic.Bool
	watchEpoch       atomic.Uint64
	stopWatch        func()
}

// NewServer constructs a pabal Server with a daramjwee + Rhiza SegmentCache.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Rhiza == nil {
		return nil, errors.New("Rhiza store is required")
	}
	if cfg.Authorizer == nil {
		cfg.Authorizer = TrustedHeaderAuthorizer{}
	}
	st, err := NewStore(cfg.Rhiza, cfg.Sink)
	if err != nil {
		return nil, err
	}
	archiveCfg := cfg.Archive
	if archiveCfg.CacheMaxBytes <= 0 {
		archiveCfg.CacheMaxBytes = DefaultCacheMaxBytes
	}
	if archiveCfg.CacheTTL <= 0 {
		archiveCfg.CacheTTL = DefaultCacheTTL
	}
	segCache, err := NewSegmentCache(cfg.Rhiza, archiveCfg)
	if err != nil {
		return nil, err
	}
	alerts := cfg.Alerts
	if alerts == nil && cfg.Sink != nil {
		alerts = &WebhookAlertDispatcher{Sink: cfg.Sink}
	}
	cookieName := strings.TrimSpace(cfg.GuestCookieName)
	if cookieName == "" {
		cookieName = GuestCookieName
	}
	tokenHeader := strings.TrimSpace(cfg.GuestTokenHeader)
	if tokenHeader == "" {
		tokenHeader = GuestTokenHeader
	}
	ticketSigner, err := newStreamTicketSigner(cfg.StreamTicketSecret, cfg.StreamTicketTTL, cfg.StreamURLPrefix)
	if err != nil {
		segCache.Close()
		return nil, err
	}
	srv := &Server{
		Store:            st,
		Blobs:            cfg.Blobs,
		SegCache:         segCache,
		Authz:            cfg.Authorizer,
		Alerts:           alerts,
		Agent:            cfg.Agent,
		inviteURLPrefix:  cfg.InviteURLPrefix,
		guestCookieName:  cookieName,
		guestTokenHeader: tokenHeader,
		hub:              newRoomHub(),
		limiter:          newGuestRateLimiter(),
		respCache:        newEventsResponseCache(defaultResponseCacheBytes),
		metaCache:        newAuthMetaCache(),
		ticketSigner:     ticketSigner,
	}
	if cfg.Rhiza.local {
		if ch, stop, wErr := cfg.Rhiza.WatchTables("pabal_chat_rooms", "pabal_chat_events", "pabal_chat_messages_view", "pabal_chat_reactions", "pabal_chat_pins", "pabal_chat_participants", "pabal_chat_hidden_messages", "pabal_chat_deleted_messages"); wErr == nil {
			srv.stopWatch = stop
			srv.cacheEnabled.Store(true)
			go func() {
				for range ch {
					srv.watchEpoch.Add(1)
				}
				// Watch stream closed: fail safe by disabling local mutable caches.
				srv.cacheEnabled.Store(false)
			}()
		}
	}
	return srv, nil
}

// Close releases cache and pub-sub resources.
func (s *Server) Close() {
	if s == nil {
		return
	}
	if s.stopWatch != nil {
		s.stopWatch()
	}
	if s.SegCache != nil {
		s.SegCache.Close()
	}
}

// Handler returns the HTTP handler for workspace and guest routes.
// When allowInternal is true, guest lifecycle routes (/validate, /join, /claim)
// and the sibling-pod cache endpoint (/api/v1/internal/cache/) are also mounted.
func (s *Server) Handler(allowInternal bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.HandleFunc("GET "+StreamTicketPath, s.handleTicketSSEStream)
	mux.HandleFunc("/api/v1/workspaces/", s.serveWorkspace)
	mux.HandleFunc("/api/v1/chats/guest/", func(w http.ResponseWriter, r *http.Request) {
		s.serveGuest(w, r, allowInternal)
	})
	if allowInternal && s.SegCache != nil {
		mux.HandleFunc(InternalCachePathPrefix, s.SegCache.ServeInternalCache)
	}
	return managedruntime.WithGuardProbe(withRequestDecompression(mux), s.Store.rhiza.App())
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if !s.Store.rhiza.Ready(r.Context()) {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]any{"status": "unavailable"})
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if err := s.Store.rhiza.CheckQuorum(r.Context()); err != nil {
		writeJSON(w, r, http.StatusServiceUnavailable, map[string]any{"status": "not_ready"})
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"status": "ready"})
}

func writeJSON(w http.ResponseWriter, r *http.Request, status int, payload any) {
	writeJSONNegotiated(w, r, status, payload)
}

func writeErr(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		http.Error(w, err.Error(), http.StatusNotFound)
	case errors.Is(err, ErrForbidden):
		http.Error(w, err.Error(), http.StatusForbidden)
	case errors.Is(err, ErrInviteRevoked):
		http.Error(w, err.Error(), http.StatusGone)
	case errors.Is(err, ErrQuotaExceeded):
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
	case errors.Is(err, ErrConflict), errors.Is(err, ErrAlreadyDeleted), errors.Is(err, ErrMessageArchived), errors.Is(err, ErrRoomArchived):
		http.Error(w, err.Error(), http.StatusConflict)
	case errors.Is(err, ErrInvalidInput):
		http.Error(w, err.Error(), http.StatusBadRequest)
	default:
		http.Error(w, "chat operation failed", http.StatusInternalServerError)
	}
}

func parseSeqParam(r *http.Request, name string) (int64, error) {
	rawVal := strings.TrimSpace(r.URL.Query().Get(name))
	if rawVal == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(rawVal, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: invalid %s", ErrInvalidInput, name)
	}
	return v, nil
}

func parseWorkspaceChatsPath(path string) (workspaceID, tail string, ok bool) {
	const prefix = "/api/v1/workspaces/"
	if !strings.HasPrefix(path, prefix) {
		return "", "", false
	}
	rest := strings.TrimPrefix(path, prefix)
	wsID, tail, found := strings.Cut(rest, "/")
	if !found || !ValidID(wsID) || (tail != "chats" && !strings.HasPrefix(tail, "chats/")) {
		return "", "", false
	}
	return wsID, tail, true
}

func (s *Server) publishTyping(ctx context.Context, roomID, participantID, displayName string) {
	payload, _ := marshalJSONFast(map[string]string{
		"participant_id": participantID,
		"display_name":   displayName,
	})
	if s.Store != nil && s.Store.rhiza != nil {
		if err := s.Store.rhiza.EphemeralPublish(ctx, "pabal:typing:"+roomID, payload); err == nil {
			return
		}
	}
	s.hub.broadcastTyping(roomID, participantID, displayName)
}

func (s *Server) publishRevoke(ctx context.Context, roomID string, participantIDs []string) {
	if len(participantIDs) == 0 {
		return
	}
	s.hub.revokeParticipants(roomID, participantIDs)
	if s.Store != nil && s.Store.rhiza != nil {
		payload, _ := marshalJSONFast(map[string][]string{"participant_ids": participantIDs})
		_ = s.Store.rhiza.EphemeralPublish(ctx, "pabal:revoke:"+roomID, payload)
	}
}

func (s *Server) dispatchAlertsAsync(roomID string, evt ChatEvent) {
	if s.Alerts == nil || (evt.Kind != KindPost && evt.Kind != KindEdit && evt.Kind != KindAttach) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	room, err := s.Store.GetRoomByID(ctx, roomID)
	if err != nil {
		return
	}
	targets, err := s.Store.ListAlertTargets(ctx, roomID, evt)
	if err != nil || len(targets) == 0 {
		return
	}
	s.Alerts.DispatchChatAlert(ctx, room, evt, targets)
}

func (s *Server) resolveMemberRoom(ctx context.Context, workspaceID, roomID, subject, displayName string) (Room, Participant, uint64, uint64, error) {
	caching := s.cacheEnabled.Load()
	roomVer := s.Store.RoomVersion(roomID)
	watchEp := s.watchEpoch.Load()
	if caching {
		if rm, part, ok := s.metaCache.getMember(workspaceID, roomID, subject, roomVer, watchEp); ok {
			return rm, part, roomVer, watchEp, nil
		}
	}
	rm, part, err := s.Store.EnsureMemberParticipantWithRoom(ctx, workspaceID, roomID, subject, displayName)
	if err != nil {
		return Room{}, Participant{}, 0, 0, err
	}
	// Only cache if neither local roomVer nor watchEp changed during the DB query,
	// preventing stale pre-mutation state from being stamped under a newer version.
	if caching && s.cacheEnabled.Load() && s.Store.RoomVersion(roomID) == roomVer && s.watchEpoch.Load() == watchEp {
		s.metaCache.putMember(workspaceID, roomID, subject, rm, part, roomVer, watchEp)
	}
	return rm, part, roomVer, watchEp, nil
}

func (s *Server) resolveGuestRoom(ctx context.Context, roomID, guestTok string) (Room, Participant, uint64, uint64, error) {
	if !ValidID(roomID) || strings.TrimSpace(guestTok) == "" {
		return Room{}, Participant{}, 0, 0, ErrForbidden
	}
	tokHash := HashToken(guestTok)
	caching := s.cacheEnabled.Load()
	roomVer := s.Store.RoomVersion(roomID)
	watchEp := s.watchEpoch.Load()
	if caching {
		if rm, part, ok := s.metaCache.getGuest(roomID, tokHash, roomVer, watchEp); ok {
			return rm, part, roomVer, watchEp, nil
		}
	}
	part, err := s.Store.AuthenticateGuest(ctx, roomID, guestTok)
	if err != nil {
		return Room{}, Participant{}, 0, 0, err
	}
	rm, err := s.Store.GetRoomByID(ctx, roomID)
	if err != nil {
		return Room{}, Participant{}, 0, 0, err
	}
	if caching && s.cacheEnabled.Load() && s.Store.RoomVersion(roomID) == roomVer && s.watchEpoch.Load() == watchEp {
		s.metaCache.putGuest(roomID, tokHash, rm, part, roomVer, watchEp)
	}
	return rm, part, roomVer, watchEp, nil
}

// ServeWorkspace handles /api/v1/workspaces/{workspace_id}/chats... requests.
func (s *Server) ServeWorkspace(w http.ResponseWriter, r *http.Request) {
	s.serveWorkspace(w, r)
}

// ServeGuest handles /api/v1/chats/guest/... requests.
func (s *Server) ServeGuest(w http.ResponseWriter, r *http.Request, allowInternal bool) {
	s.serveGuest(w, r, allowInternal)
}

func (s *Server) serveWorkspace(w http.ResponseWriter, r *http.Request) {
	workspaceID, tail, ok := parseWorkspaceChatsPath(r.URL.Path)
	if !ok {
		http.NotFound(w, r)
		return
	}
	actor, err := s.Authz.AuthorizeWorkspace(r.Context(), r, workspaceID)
	if err != nil {
		if errors.Is(err, ErrForbidden) {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if strings.TrimSpace(actor.Subject) == "" {
		http.Error(w, "unauthorized", http.StatusUnauthorized)
		return
	}
	if actor.DisplayName == "" {
		actor.DisplayName = actor.Subject
	}

	if tail == "chats" {
		switch r.Method {
		case http.MethodGet:
			rooms, err := s.Store.ListRoomsForActor(r.Context(), workspaceID, actor.Subject)
			if err != nil {
				writeErr(w, err)
				return
			}
			writeJSON(w, r, http.StatusOK, map[string]any{"rooms": rooms})
		case http.MethodPost:
			var req struct {
				Title      string   `json:"title"`
				Scope      string   `json:"scope"`
				Direct     bool     `json:"direct"`
				MemberRefs []string `json:"member_refs"`
			}
			if !decodeJSONBody(w, r, 16*1024, &req, false) {
				return
			}
			scope, err := NormalizeRoomScope(req.Scope)
			if err != nil {
				writeErr(w, err)
				return
			}
			if req.Direct && scope == RoomScopeInternalPrivate && len(req.MemberRefs) == 1 {
				targetRef := strings.TrimSpace(req.MemberRefs[0])
				if targetRef != "" && targetRef != actor.Subject {
					existing, found, fErr := s.Store.FindDirectPrivateRoom(r.Context(), workspaceID, actor.Subject, targetRef)
					if fErr != nil {
						writeErr(w, fErr)
						return
					}
					if found {
						writeJSON(w, r, http.StatusOK, map[string]any{
							"room":     existing,
							"existing": true,
						})
						return
					}
					if strings.TrimSpace(req.Title) == "" {
						req.Title = targetRef
					}
				}
			}
			room, inv, rawTok, err := s.Store.CreateRoomWithScope(r.Context(), workspaceID, req.Title, scope, actor.Subject, actor.DisplayName, req.MemberRefs)
			if err != nil {
				writeErr(w, err)
				return
			}
			resp := map[string]any{"room": room}
			if room.Scope.AllowsExternalInvites() && rawTok != "" {
				resp["invite_id"] = inv.InviteID
				resp["invite_token"] = rawTok
				if s.inviteURLPrefix != "" {
					resp["invite_url"] = s.inviteURLPrefix + rawTok
				}
			}
			writeJSON(w, r, http.StatusCreated, resp)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
		return
	}

	sub := strings.TrimPrefix(tail, "chats/")
	roomID, action, hasAction := strings.Cut(sub, "/")
	if !ValidID(roomID) {
		http.NotFound(w, r)
		return
	}

	room, part, roomVer, watchEp, err := s.resolveMemberRoom(r.Context(), workspaceID, roomID, actor.Subject, actor.DisplayName)
	if err != nil {
		writeErr(w, err)
		return
	}
	if !hasAction {
		if r.Method != http.MethodDelete {
			http.NotFound(w, r)
			return
		}
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may delete rooms", http.StatusForbidden)
			return
		}
		revoked, err := s.Store.SoftDeleteRoom(r.Context(), workspaceID, roomID, actor.Subject)
		if err != nil {
			writeErr(w, err)
			return
		}
		s.publishRevoke(r.Context(), roomID, revoked)
		writeJSON(w, r, http.StatusOK, map[string]any{"deleted": true, "room_id": roomID})
		return
	}

	switch {
	case r.Method == http.MethodGet && action == "events":
		s.handleListEvents(w, r, room, part.ParticipantID, false, roomVer, watchEp)
	case r.Method == http.MethodGet && action == "stream":
		s.handleSSEStream(w, r, roomID, part, false, 0)
	case r.Method == http.MethodPost && action == "stream-ticket":
		s.handleIssueStreamTicket(w, r, workspaceID, roomID, part, false)
	case r.Method == http.MethodPost && action == "messages":
		s.handlePostMessage(w, r, roomID, part.ParticipantID, part.Role, false)
	case r.Method == http.MethodGet && strings.HasPrefix(action, "messages/"):
		s.handleGetMessage(w, r, room, strings.TrimPrefix(action, "messages/"), part.ParticipantID, false)
	case r.Method == http.MethodPost && action == "attachments":
		s.handleUploadAttachment(w, r, workspaceID, roomID, part.ParticipantID, actor.Subject)
	case r.Method == http.MethodGet && strings.HasPrefix(action, "attachments/"):
		s.handleDownloadAttachment(w, r, workspaceID, room, strings.TrimPrefix(action, "attachments/"), false)
	case r.Method == http.MethodGet && action == "extracted":
		items, err := s.Store.ListExtractedItems(r.Context(), roomID, part.PartyID, false)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"items": items})
	case r.Method == http.MethodPost && action == "extracted":
		var req struct {
			Kind       ExtractedKind `json:"kind"`
			Visibility Visibility    `json:"visibility"`
			Title      string        `json:"title"`
			Body       string        `json:"body"`
			DueAt      string        `json:"due_at"`
		}
		if !decodeJSONBody(w, r, 32*1024, &req, false) {
			return
		}
		if req.Kind == "" {
			req.Kind = ExtractedTodo
		}
		if req.Visibility == "" {
			req.Visibility = VisibilityPartyPrivate
		}
		item, err := s.Store.CreateExtractedItem(r.Context(), roomID, req.Kind, req.Visibility, part.PartyID, req.Title, req.Body, req.DueAt)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusCreated, map[string]any{"item": item})
	case r.Method == http.MethodPost && action == "extract":
		items, err := s.Store.ExtractItemsFromRoom(r.Context(), roomID, part.PartyID)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"items": items, "count": len(items)})
	case r.Method == http.MethodPost && action == "members":
		var req struct {
			PrincipalRef string `json:"principal_ref"`
			DisplayName  string `json:"display_name"`
		}
		if !decodeJSONBody(w, r, 16*1024, &req, false) {
			return
		}
		added, err := s.Store.AddInternalMember(r.Context(), workspaceID, roomID, actor.Subject, req.PrincipalRef, req.DisplayName)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusCreated, map[string]any{"participant": added})
	case r.Method == http.MethodGet && action == "invites":
		invites, err := s.Store.ListInvites(r.Context(), workspaceID, roomID)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"invites": invites})
	case r.Method == http.MethodPost && action == "invites":
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may create invites", http.StatusForbidden)
			return
		}
		var req struct {
			TTLHours int `json:"ttl_hours"`
		}
		if !decodeJSONBody(w, r, 4*1024, &req, true) {
			return
		}
		var ttl time.Duration
		if req.TTLHours > 0 {
			ttl = time.Duration(req.TTLHours) * time.Hour
		}
		inv, rawTok, err := s.Store.CreateInvite(r.Context(), workspaceID, roomID, actor.Subject, ttl)
		if err != nil {
			writeErr(w, err)
			return
		}
		resp := map[string]any{
			"invite":       inv,
			"invite_id":    inv.InviteID,
			"invite_token": rawTok,
		}
		if s.inviteURLPrefix != "" {
			resp["invite_url"] = s.inviteURLPrefix + rawTok
		}
		writeJSON(w, r, http.StatusCreated, resp)
	case r.Method == http.MethodPost && action == "invites/revoke":
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may revoke invites", http.StatusForbidden)
			return
		}
		var req struct {
			RevokeID      string `json:"revoke_id"`
			InviteID      string `json:"invite_id"`
			ParticipantID string `json:"participant_id"`
			All           bool   `json:"all"`
		}
		if !decodeJSONBody(w, r, 16*1024, &req, false) {
			return
		}
		revoked, err := s.Store.RevokeInviteOrParticipant(r.Context(), workspaceID, roomID, req.RevokeID, req.InviteID, req.ParticipantID, req.All, actor.Subject)
		if err != nil {
			writeErr(w, err)
			return
		}
		s.publishRevoke(r.Context(), roomID, revoked)
		writeJSON(w, r, http.StatusOK, map[string]any{"revoked_participants": revoked})
	case r.Method == http.MethodPost && action == "notifications":
		s.handleUpdateNotificationPolicy(w, r, roomID, part.ParticipantID)
	case r.Method == http.MethodPost && action == "read":
		s.handleMarkRead(w, r, roomID, part.ParticipantID)
	case r.Method == http.MethodPost && action == "react":
		s.handleToggleReaction(w, r, roomID, part.ParticipantID, false)
	case r.Method == http.MethodPost && action == "pin":
		s.handleSetPinned(w, r, roomID, part.ParticipantID, false)
	case r.Method == http.MethodGet && action == "pins":
		pins, err := s.Store.ListPinnedMessages(r.Context(), roomID, false)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"items": pins})
	case r.Method == http.MethodGet && action == "search":
		rm, err := s.Store.GetRoomByID(r.Context(), roomID)
		if err != nil {
			writeErr(w, err)
			return
		}
		msgs, err := s.Store.SearchMessages(r.Context(), roomID, part.ParticipantID, r.URL.Query().Get("q"), false)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{
			"room_title":            rm.Title,
			"messages":              msgs,
			"viewer_participant_id": part.ParticipantID,
		})
	case r.Method == http.MethodGet && action == "participants":
		profiles, err := s.Store.ListParticipantProfilesForViewer(r.Context(), roomID, true)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"participants": profiles})
	case r.Method == http.MethodPost && action == "typing":
		s.publishTyping(r.Context(), roomID, part.ParticipantID, part.DisplayName)
		writeJSON(w, r, http.StatusOK, map[string]any{"ok": true})
	case r.Method == http.MethodPost && action == "seal":
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may seal segments", http.StatusForbidden)
			return
		}
		if s.Blobs == nil {
			http.Error(w, "blob store unavailable", http.StatusServiceUnavailable)
			return
		}
		seg, err := s.Store.SealRoomSegment(r.Context(), workspaceID, roomID, s.Blobs, actor.Subject)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusCreated, map[string]any{"segment": seg})
	case r.Method == http.MethodGet && action == "segments":
		segs, err := s.Store.ListSealedSegments(r.Context(), roomID)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"segments": segs})
	case r.Method == http.MethodPost && action == "archive":
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may archive rooms", http.StatusForbidden)
			return
		}
		rm, seg, err := s.Store.ArchiveRoom(r.Context(), workspaceID, roomID, s.Blobs, actor.Subject)
		if err != nil {
			writeErr(w, err)
			return
		}
		resp := map[string]any{"room": rm}
		if seg != nil {
			resp["segment"] = seg
		}
		writeJSON(w, r, http.StatusOK, resp)
	case r.Method == http.MethodPost && action == "unarchive":
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may unarchive rooms", http.StatusForbidden)
			return
		}
		rm, err := s.Store.UnarchiveRoom(r.Context(), workspaceID, roomID, actor.Subject)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"room": rm})
	case r.Method == http.MethodPost && action == "delete":
		if part.Role != RoleOwner {
			http.Error(w, "only room owners may delete rooms", http.StatusForbidden)
			return
		}
		revoked, err := s.Store.SoftDeleteRoom(r.Context(), workspaceID, roomID, actor.Subject)
		if err != nil {
			writeErr(w, err)
			return
		}
		s.publishRevoke(r.Context(), roomID, revoked)
		writeJSON(w, r, http.StatusOK, map[string]any{"deleted": true, "room_id": roomID})
	case r.Method == http.MethodPost && action == "agent":
		s.handleInvokeAgent(w, r, workspaceID, roomID, actor)
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) serveGuest(w http.ResponseWriter, r *http.Request, allowInternal bool) {
	const prefix = "/api/v1/chats/guest/"
	rest := strings.TrimPrefix(r.URL.Path, prefix)
	if allowInternal && r.Method == http.MethodGet && rest == "validate" {
		room, inv, err := s.Store.ValidateInvite(r.Context(), r.URL.Query().Get("token"))
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"room": room, "invite": inv})
		return
	}
	if allowInternal && r.Method == http.MethodPost && rest == "join" {
		var req struct {
			InviteToken string `json:"invite_token"`
			DisplayName string `json:"display_name"`
		}
		if !decodeJSONBody(w, r, 16*1024, &req, false) {
			return
		}
		if !s.limiter.allow("join:"+HashToken(req.InviteToken), 20) {
			http.Error(w, "guest join rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		room, part, guestTok, evt, err := s.Store.JoinGuest(r.Context(), req.InviteToken, req.DisplayName)
		if err != nil {
			writeErr(w, err)
			return
		}
		s.hub.broadcast(evt)
		writeJSON(w, r, http.StatusCreated, map[string]any{"room": room, "participant": part, "guest_token": guestTok})
		return
	}
	if allowInternal && r.Method == http.MethodPost && rest == "claim" {
		var req struct {
			RoomID       string `json:"room_id"`
			GuestToken   string `json:"guest_token"`
			PrincipalRef string `json:"principal_ref"`
			DisplayName  string `json:"display_name"`
		}
		if !decodeJSONBody(w, r, 16*1024, &req, false) {
			return
		}
		part, claimedTok, err := s.Store.ClaimGuestParticipant(r.Context(), req.RoomID, req.GuestToken, req.PrincipalRef, req.DisplayName)
		if err != nil {
			writeErr(w, err)
			return
		}
		s.publishRevoke(r.Context(), req.RoomID, []string{part.ParticipantID})
		writeJSON(w, r, http.StatusOK, map[string]any{"participant": part, "claimed_token": claimedTok})
		return
	}

	roomID, action, hasAction := strings.Cut(rest, "/")
	if !hasAction || !ValidID(roomID) {
		http.NotFound(w, r)
		return
	}

	guestTok := s.extractGuestToken(r)
	room, part, roomVer, watchEp, err := s.resolveGuestRoom(r.Context(), roomID, guestTok)
	if err != nil {
		writeErr(w, err)
		return
	}

	switch {
	case r.Method == http.MethodGet && action == "events":
		s.handleListEvents(w, r, room, part.ParticipantID, true, roomVer, watchEp)
	case r.Method == http.MethodGet && action == "stream":
		s.handleSSEStream(w, r, roomID, part, true, 0)
	case r.Method == http.MethodPost && action == "stream-ticket":
		if !s.limiter.allow("tkt:"+roomID+":"+HashToken(guestTok), 30) {
			http.Error(w, "guest stream-ticket rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		s.handleIssueStreamTicket(w, r, room.WorkspaceID, roomID, part, true)
	case r.Method == http.MethodPost && action == "messages":
		if !s.limiter.allow("msg:"+roomID+":"+HashToken(guestTok), 30) {
			http.Error(w, "guest message rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		s.handlePostMessage(w, r, roomID, part.ParticipantID, part.Role, true)
	case r.Method == http.MethodGet && strings.HasPrefix(action, "messages/"):
		s.handleGetMessage(w, r, room, strings.TrimPrefix(action, "messages/"), part.ParticipantID, true)
	case r.Method == http.MethodPost && action == "attachments":
		if !s.limiter.allow("att:"+roomID+":"+HashToken(guestTok), 10) {
			http.Error(w, "guest attachment rate limit exceeded", http.StatusTooManyRequests)
			return
		}
		s.handleUploadAttachment(w, r, room.WorkspaceID, roomID, part.ParticipantID, part.ParticipantID)
	case r.Method == http.MethodGet && strings.HasPrefix(action, "attachments/"):
		s.handleDownloadAttachment(w, r, room.WorkspaceID, room, strings.TrimPrefix(action, "attachments/"), true)
	case r.Method == http.MethodGet && action == "extracted":
		items, err := s.Store.ListExtractedItems(r.Context(), roomID, "", true)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"items": items})
	case r.Method == http.MethodPost && action == "notifications":
		s.handleUpdateNotificationPolicy(w, r, roomID, part.ParticipantID)
	case r.Method == http.MethodPost && action == "read":
		s.handleMarkRead(w, r, roomID, part.ParticipantID)
	case r.Method == http.MethodPost && action == "react":
		s.handleToggleReaction(w, r, roomID, part.ParticipantID, true)
	case r.Method == http.MethodPost && action == "pin":
		s.handleSetPinned(w, r, roomID, part.ParticipantID, true)
	case r.Method == http.MethodGet && action == "pins":
		pins, err := s.Store.ListPinnedMessages(r.Context(), roomID, true)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"items": pins})
	case r.Method == http.MethodGet && action == "search":
		msgs, err := s.Store.SearchMessages(r.Context(), roomID, part.ParticipantID, r.URL.Query().Get("q"), true)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{
			"room_title":            room.Title,
			"messages":              msgs,
			"viewer_participant_id": part.ParticipantID,
		})
	case r.Method == http.MethodGet && action == "participants":
		profiles, err := s.Store.ListParticipantProfilesForViewer(r.Context(), roomID, false)
		if err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"participants": profiles})
	case r.Method == http.MethodPost && action == "typing":
		s.publishTyping(r.Context(), roomID, part.ParticipantID, part.DisplayName)
		writeJSON(w, r, http.StatusOK, map[string]any{"ok": true})
	default:
		http.NotFound(w, r)
	}
}

func (s *Server) extractGuestToken(r *http.Request) string {
	if s.guestCookieName != "" {
		if c, err := r.Cookie(s.guestCookieName); err == nil && c.Value != "" {
			return c.Value
		}
	}
	if s.guestCookieName != GuestCookieName {
		if c, err := r.Cookie(GuestCookieName); err == nil && c.Value != "" {
			return c.Value
		}
	}
	if s.guestTokenHeader != "" {
		if tok := strings.TrimSpace(r.Header.Get(s.guestTokenHeader)); tok != "" {
			return tok
		}
	}
	if s.guestTokenHeader != GuestTokenHeader {
		if tok := strings.TrimSpace(r.Header.Get(GuestTokenHeader)); tok != "" {
			return tok
		}
	}
	return ""
}

func (s *Server) handleInvokeAgent(w http.ResponseWriter, r *http.Request, workspaceID, roomID string, actor Actor) {
	room, err := s.Store.GetRoom(r.Context(), workspaceID, roomID)
	if err != nil {
		writeErr(w, err)
		return
	}
	if room.Status == RoomArchived {
		writeErr(w, ErrRoomArchived)
		return
	}
	if room.Status != RoomOpen {
		writeErr(w, fmt.Errorf("%w: room is closed", ErrConflict))
		return
	}
	if !room.Scope.IsInternal() {
		http.Error(w, "agent invocation is disabled in external rooms", http.StatusForbidden)
		return
	}
	if s.Agent == nil {
		http.Error(w, "agent invoker is not configured", http.StatusServiceUnavailable)
		return
	}
	var req struct {
		Prompt          string `json:"prompt"`
		ConnectionID    string `json:"connection_id"`
		ParentMessageID string `json:"parent_message_id"`
	}
	if !decodeJSONBody(w, r, 64*1024, &req, false) {
		return
	}
	prompt := strings.TrimSpace(req.Prompt)
	if prompt == "" {
		writeErr(w, fmt.Errorf("%w: prompt is required", ErrInvalidInput))
		return
	}
	sessionKey := "chat-" + roomID
	if room.SessionEpoch > 0 {
		sessionKey = fmt.Sprintf("chat-%s-e%d", roomID, room.SessionEpoch)
	}
	res, err := s.Agent.Invoke(r.Context(), AgentInvokeRequest{
		WorkspaceID:     workspaceID,
		RoomID:          roomID,
		SessionKey:      sessionKey,
		ConnectionID:    strings.TrimSpace(req.ConnectionID),
		Actor:           actor,
		Prompt:          prompt,
		ParentMessageID: req.ParentMessageID,
		Request:         r,
	})
	if err != nil {
		http.Error(w, "agent invocation failed", http.StatusBadGateway)
		return
	}
	evt, err := s.Store.PostAgentMessage(r.Context(), workspaceID, roomID, res.AgentID, res.AgentName, req.ParentMessageID, res.ReplyText)
	if err != nil {
		writeErr(w, err)
		return
	}
	s.hub.broadcast(evt)
	go s.dispatchAlertsAsync(roomID, evt)
	writeJSON(w, r, http.StatusOK, map[string]any{"event": evt, "result": res.Meta})
}

func parseMinSeq(r *http.Request) (int64, error) {
	raw := strings.TrimSpace(r.URL.Query().Get("min_seq"))
	if raw == "" {
		raw = strings.TrimSpace(r.Header.Get(MinSeqHeader))
	}
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("%w: invalid min_seq", ErrInvalidInput)
	}
	return v, nil
}

func (s *Server) handleGetMessage(w http.ResponseWriter, r *http.Request, rm Room, messageID, viewerParticipantID string, sharedOnly bool) {
	if minSeq, err := parseMinSeq(r); err != nil {
		writeErr(w, err)
		return
	} else if minSeq > 0 && rm.LastSeq < minSeq {
		fresh, fErr := s.Store.GetRoomByID(r.Context(), rm.ID)
		if fErr != nil {
			writeErr(w, fErr)
			return
		}
		rm = fresh
	}
	msg, err := s.Store.GetMessageWithArchive(r.Context(), rm, messageID, viewerParticipantID, sharedOnly, s.Blobs, s.SegCache)
	if err != nil {
		writeErr(w, err)
		return
	}
	w.Header().Set(SeqHeader, strconv.FormatInt(rm.LastSeq, 10))
	writeJSON(w, r, http.StatusOK, map[string]any{"message": msg})
}

func (s *Server) handleListEvents(w http.ResponseWriter, r *http.Request, rm Room, viewerParticipantID string, sharedOnly bool, roomVer, watchEp uint64) {
	var (
		afterSeq        int64
		minSeq          int64
		limit           = DefaultEventPageLimit
		view            = "all"
		format          = ""
		maxBodyBytes    int
		includeEvents   = true
		includeMessages = true
	)
	if r.URL.RawQuery != "" || r.Header.Get(MinSeqHeader) != "" {
		q := r.URL.Query()
		if rawAfter := strings.TrimSpace(q.Get("after_seq")); rawAfter != "" {
			v, pErr := strconv.ParseInt(rawAfter, 10, 64)
			if pErr != nil || v < 0 {
				writeErr(w, fmt.Errorf("%w: invalid after_seq", ErrInvalidInput))
				return
			}
			afterSeq = v
		}
		if rawMin := strings.TrimSpace(q.Get("min_seq")); rawMin != "" {
			v, pErr := strconv.ParseInt(rawMin, 10, 64)
			if pErr != nil || v < 0 {
				writeErr(w, fmt.Errorf("%w: invalid min_seq", ErrInvalidInput))
				return
			}
			minSeq = v
		} else if hdrMin := strings.TrimSpace(r.Header.Get(MinSeqHeader)); hdrMin != "" {
			v, pErr := strconv.ParseInt(hdrMin, 10, 64)
			if pErr != nil || v < 0 {
				writeErr(w, fmt.Errorf("%w: invalid min_seq", ErrInvalidInput))
				return
			}
			minSeq = v
		}
		if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
			v, pErr := strconv.Atoi(rawLimit)
			if pErr != nil || v <= 0 {
				writeErr(w, fmt.Errorf("%w: invalid limit", ErrInvalidInput))
				return
			}
			if v < limit {
				limit = v
			}
		}
		if rawView := strings.ToLower(strings.TrimSpace(q.Get("view"))); rawView != "" && rawView != "all" {
			switch rawView {
			case "messages":
				view = "messages"
				includeEvents = false
			case "events":
				view = "events"
				includeMessages = false
			default:
				writeErr(w, fmt.Errorf("%w: invalid view %q", ErrInvalidInput, rawView))
				return
			}
		}
		if rawFmt := strings.ToLower(strings.TrimSpace(q.Get("format"))); rawFmt != "" {
			switch rawFmt {
			case "compact":
				format = "compact"
				view = "messages"
				includeEvents = false
				includeMessages = true
			case "full":
				format = ""
			default:
				writeErr(w, fmt.Errorf("%w: invalid format %q", ErrInvalidInput, rawFmt))
				return
			}
		}
		if rawPreview := strings.TrimSpace(q.Get("max_body_bytes")); rawPreview != "" {
			v, pErr := strconv.Atoi(rawPreview)
			if pErr != nil || v < 0 {
				writeErr(w, fmt.Errorf("%w: invalid max_body_bytes", ErrInvalidInput))
				return
			}
			maxBodyBytes = v
		}
	}

	bypassCache := false
	if minSeq > 0 && rm.LastSeq < minSeq {
		fresh, fErr := s.Store.GetRoomByID(r.Context(), rm.ID)
		if fErr != nil {
			writeErr(w, fErr)
			return
		}
		rm = fresh
		bypassCache = true
	}

	useCache := !bypassCache && s.cacheEnabled.Load() && isCacheableEventsQuery(maxBodyBytes)
	cacheKey := eventsCacheKey{
		roomID:       rm.ID,
		lastSeq:      rm.LastSeq,
		evictedSeq:   rm.EvictedThroughSeq,
		roomVersion:  roomVer,
		watchEpoch:   watchEp,
		afterSeq:     afterSeq,
		limit:        limit,
		view:         view,
		format:       format,
		maxBodyBytes: maxBodyBytes,
		sharedOnly:   sharedOnly,
		viewerPartID: viewerParticipantID,
	}
	if useCache {
		if entry, ok := s.respCache.get(cacheKey); ok {
			w.Header().Set(SeqHeader, strconv.FormatInt(rm.LastSeq, 10))
			entry.writeTo(w, r, s.respCache)
			return
		}
		etag := cacheKey.etag()
		if ifNoneMatchMatches(r, etag) {
			hdr := w.Header()
			hdr.Set(SeqHeader, strconv.FormatInt(rm.LastSeq, 10))
			hdr.Set("ETag", etag)
			hdr.Set("Cache-Control", "private, no-cache")
			addVaryHeader(hdr, "Accept-Encoding")
			w.WriteHeader(http.StatusNotModified)
			return
		}
	}

	evts, msgs, maxSeq, err := s.Store.ListEventsAfterWithArchiveOptions(
		r.Context(), rm, viewerParticipantID, afterSeq, sharedOnly, limit, s.Blobs, s.SegCache, includeEvents, includeMessages,
	)
	if err != nil {
		writeErr(w, err)
		return
	}
	if maxBodyBytes > 0 && len(msgs) > 0 {
		applyBodyPreview(msgs, maxBodyBytes)
	}

	var raw []byte
	if format == "compact" {
		raw, err = marshalJSONFast(buildCompactPayload(rm, viewerParticipantID, maxSeq, msgs))
	} else {
		resp := map[string]any{
			"room_title":            rm.Title,
			"last_seq":              maxSeq,
			"viewer_participant_id": viewerParticipantID,
		}
		if includeEvents {
			resp["events"] = evts
		}
		if includeMessages {
			resp["messages"] = msgs
		}
		raw, err = marshalJSONFast(resp)
	}
	if err != nil {
		http.Error(w, "json encode failed", http.StatusInternalServerError)
		return
	}
	seqHdr := rm.LastSeq
	if maxSeq > seqHdr {
		seqHdr = maxSeq
	}
	w.Header().Set(SeqHeader, strconv.FormatInt(seqHdr, 10))
	// Only populate cache and emit ETag if room state did not advance during the read.
	storeCache := useCache && s.cacheEnabled.Load() && s.Store.RoomVersion(rm.ID) == roomVer && s.watchEpoch.Load() == watchEp
	if !storeCache {
		writeRawJSON(w, r, http.StatusOK, raw)
		return
	}
	entry := s.respCache.put(cacheKey, raw, true)
	entry.writeTo(w, r, s.respCache)
}

func (s *Server) handleUpdateNotificationPolicy(w http.ResponseWriter, r *http.Request, roomID, participantID string) {
	var req struct {
		NotificationPolicy NotificationPolicy `json:"notification_policy"`
	}
	if !decodeJSONBody(w, r, 4*1024, &req, false) {
		return
	}
	if err := s.Store.UpdateNotificationPolicy(r.Context(), roomID, participantID, req.NotificationPolicy); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"room_id": roomID, "participant_id": participantID, "notification_policy": req.NotificationPolicy})
}

func (s *Server) handleMarkRead(w http.ResponseWriter, r *http.Request, roomID, participantID string) {
	var req struct {
		Seq int64 `json:"seq"`
	}
	if !decodeJSONBody(w, r, 4*1024, &req, false) {
		return
	}
	if err := s.Store.MarkRoomRead(r.Context(), roomID, participantID, req.Seq); err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, r, http.StatusOK, map[string]any{"room_id": roomID, "last_read_seq": req.Seq})
}

func (s *Server) handleToggleReaction(w http.ResponseWriter, r *http.Request, roomID, participantID string, sharedOnly bool) {
	var req struct {
		MessageID string `json:"message_id"`
		Emoji     string `json:"emoji"`
	}
	if !decodeJSONBody(w, r, 4*1024, &req, false) {
		return
	}
	added, evt, err := s.Store.ToggleReaction(r.Context(), roomID, req.MessageID, participantID, req.Emoji, sharedOnly)
	if err != nil {
		writeErr(w, err)
		return
	}
	s.hub.broadcast(evt)
	writeJSON(w, r, http.StatusOK, map[string]any{"added": added, "event": evt})
}

func (s *Server) handleSetPinned(w http.ResponseWriter, r *http.Request, roomID, participantID string, sharedOnly bool) {
	var req struct {
		MessageID string `json:"message_id"`
		Pinned    bool   `json:"pinned"`
	}
	if !decodeJSONBody(w, r, 4*1024, &req, false) {
		return
	}
	evt, err := s.Store.SetPinned(r.Context(), roomID, req.MessageID, participantID, req.Pinned, sharedOnly)
	if err != nil {
		writeErr(w, err)
		return
	}
	s.hub.broadcast(evt)
	writeJSON(w, r, http.StatusOK, map[string]any{"pinned": req.Pinned, "event": evt})
}

func (s *Server) handlePostMessage(w http.ResponseWriter, r *http.Request, roomID, participantID string, role ParticipantRole, sharedOnly bool) {
	var req struct {
		Op              string `json:"op"`
		MessageID       string `json:"message_id"`
		ParentMessageID string `json:"parent_message_id"`
		Body            string `json:"body"`
	}
	if !decodeJSONBody(w, r, 32*1024, &req, false) {
		return
	}
	var (
		evt ChatEvent
		err error
	)
	switch req.Op {
	case "", "post":
		evt, err = s.Store.PostReplyMessage(r.Context(), roomID, participantID, req.ParentMessageID, req.Body, sharedOnly)
	case "edit":
		evt, err = s.Store.EditMessage(r.Context(), roomID, participantID, req.MessageID, req.Body)
	case "delete":
		evt, err = s.Store.DeleteMessageWithArchive(r.Context(), roomID, participantID, role, req.MessageID, s.Blobs, s.SegCache)
	case "hide":
		if err := s.Store.HideMessageForParticipant(r.Context(), roomID, participantID, req.MessageID, sharedOnly); err != nil {
			writeErr(w, err)
			return
		}
		writeJSON(w, r, http.StatusOK, map[string]any{"ok": true, "hidden": true, "message_id": req.MessageID})
		return
	default:
		err = fmt.Errorf("%w: unsupported message op %q", ErrInvalidInput, req.Op)
	}
	if err != nil {
		writeErr(w, err)
		return
	}
	s.hub.broadcast(evt)
	go s.dispatchAlertsAsync(roomID, evt)
	writeJSON(w, r, http.StatusOK, map[string]any{"event": evt})
}

func verifySniffedMIME(declared string, data []byte) (string, error) {
	sniffed, _, _ := strings.Cut(strings.ToLower(http.DetectContentType(data)), ";")
	sniffed = strings.TrimSpace(sniffed)
	if declared == "" {
		return NormalizeMIME(sniffed)
	}
	cleanDeclared, err := NormalizeMIME(declared)
	if err != nil {
		return "", err
	}
	if cleanDeclared == "text/plain" && sniffed != "text/plain" {
		return "", fmt.Errorf("%w: content does not match declared text/plain", ErrInvalidInput)
	}
	if strings.HasPrefix(cleanDeclared, "image/") && sniffed != cleanDeclared {
		return "", fmt.Errorf("%w: image content mismatch (%s vs %s)", ErrInvalidInput, cleanDeclared, sniffed)
	}
	if cleanDeclared == "application/pdf" && sniffed != "application/pdf" {
		return "", fmt.Errorf("%w: PDF content mismatch (%s)", ErrInvalidInput, sniffed)
	}
	if strings.HasPrefix(cleanDeclared, "audio/") {
		audioOK := strings.HasPrefix(sniffed, "audio/") ||
			(cleanDeclared == "audio/ogg" && sniffed == "application/ogg") ||
			(cleanDeclared == "audio/mp4" && sniffed == "video/mp4")
		if !audioOK {
			return "", fmt.Errorf("%w: audio content mismatch (%s vs %s)", ErrInvalidInput, cleanDeclared, sniffed)
		}
	}
	return cleanDeclared, nil
}

func (s *Server) handleUploadAttachment(w http.ResponseWriter, r *http.Request, workspaceID, roomID, participantID, actor string) {
	if s.Blobs == nil {
		http.Error(w, "blob store unavailable", http.StatusServiceUnavailable)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, MaxAttachmentBytes+64*1024)
	if err := r.ParseMultipartForm(MaxAttachmentBytes); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			http.Error(w, "attachment exceeds limit", http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, "attachment exceeds limit or invalid multipart", http.StatusBadRequest)
		return
	}
	if r.MultipartForm != nil {
		defer func() { _ = r.MultipartForm.RemoveAll() }()
	}
	file, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "file field is required", http.StatusBadRequest)
		return
	}
	defer file.Close()

	data, err := io.ReadAll(io.LimitReader(file, MaxAttachmentBytes+1))
	if err != nil || int64(len(data)) == 0 || int64(len(data)) > MaxAttachmentBytes {
		http.Error(w, "attachment size must be 1..10MiB", http.StatusBadRequest)
		return
	}
	cleanMIME, err := verifySniffedMIME(header.Header.Get("Content-Type"), data)
	if err != nil {
		writeErr(w, err)
		return
	}
	if err := s.Store.CheckAttachmentQuota(r.Context(), roomID, int64(len(data))); err != nil {
		writeErr(w, err)
		return
	}
	name := filepath.Base(strings.TrimSpace(header.Filename))
	if name == "" || name == "." {
		name = "attachment"
	}
	asset, created, err := s.Blobs.Create(r.Context(), workspaceID, name, cleanMIME, actor, data, map[string]string{
		"chat_room_id": roomID,
	})
	if err != nil {
		http.Error(w, "failed to store attachment", http.StatusInternalServerError)
		return
	}
	evt, err := s.Store.AttachFile(r.Context(), roomID, participantID, AttachPayload{
		AssetID: asset.ID,
		SHA256:  asset.SHA256,
		Name:    name,
		MIME:    cleanMIME,
		Size:    int64(len(data)),
	})
	if err != nil {
		if created {
			_ = s.Blobs.Delete(r.Context(), workspaceID, asset.ID)
		}
		writeErr(w, err)
		return
	}
	s.hub.broadcast(evt)
	go s.dispatchAlertsAsync(roomID, evt)
	writeJSON(w, r, http.StatusCreated, map[string]any{"event": evt})
}

func (s *Server) handleDownloadAttachment(w http.ResponseWriter, r *http.Request, workspaceID string, room Room, assetID string, sharedOnly bool) {
	if s.Blobs == nil {
		http.Error(w, "blob store unavailable", http.StatusServiceUnavailable)
		return
	}
	ok, att, err := s.Store.HasAttachmentWithArchive(r.Context(), room, assetID, sharedOnly, s.Blobs, s.SegCache)
	if err != nil {
		writeErr(w, err)
		return
	}
	if !ok {
		http.NotFound(w, r)
		return
	}
	_, rc, err := s.Blobs.ContentRange(r.Context(), workspaceID, assetID, 0, att.Size)
	if err != nil {
		http.NotFound(w, r)
		return
	}
	defer rc.Close()

	w.Header().Set("Content-Type", att.MIME)
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", filepath.Base(att.Name)))
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, rc)
}

func (s *Server) handleIssueStreamTicket(w http.ResponseWriter, r *http.Request, workspaceID, roomID string, part Participant, sharedOnly bool) {
	var req struct {
		LastSeenSeq int64 `json:"last_seen_seq"`
	}
	if !decodeJSONBody(w, r, 4*1024, &req, true) {
		return
	}
	if req.LastSeenSeq < 0 {
		writeErr(w, fmt.Errorf("%w: invalid last_seen_seq", ErrInvalidInput))
		return
	}
	resp, err := s.ticketSigner.issue(workspaceID, roomID, part.ParticipantID, part.ClaimedAt, sharedOnly, req.LastSeenSeq)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, r, http.StatusCreated, resp)
}

func (s *Server) handleTicketSSEStream(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Referrer-Policy", "no-referrer")
	token := strings.TrimSpace(r.URL.Query().Get("ticket"))
	if token == "" {
		http.Error(w, "missing stream ticket", http.StatusUnauthorized)
		return
	}
	claims, err := s.ticketSigner.verify(token)
	if err != nil {
		http.Error(w, "invalid or expired stream ticket", http.StatusUnauthorized)
		return
	}
	if err := s.Store.ConsumeStreamTicket(r.Context(), claims); err != nil {
		if errors.Is(err, ErrStreamTicketUsed) {
			http.Error(w, "stream ticket already consumed", http.StatusUnauthorized)
			return
		}
		http.Error(w, "stream ticket verification failed", http.StatusInternalServerError)
		return
	}
	room, err := s.Store.GetRoom(r.Context(), claims.WorkspaceID, claims.RoomID)
	if err != nil {
		writeErr(w, err)
		return
	}
	part, err := s.Store.GetActiveParticipant(r.Context(), room.ID, claims.ParticipantID)
	if err != nil {
		writeErr(w, err)
		return
	}
	if part.ClaimedAt != claims.ClaimedAt {
		writeErr(w, ErrForbidden)
		return
	}
	s.handleSSEStream(w, r, room.ID, part, claims.SharedOnly, claims.LastSeenSeq)
}

func (s *Server) handleSSEStream(w http.ResponseWriter, r *http.Request, roomID string, part Participant, sharedOnly bool, defaultLastSeq int64) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	lastSeq := defaultLastSeq
	if r.URL.Query().Get("last_seen_seq") != "" {
		parsed, err := parseSeqParam(r, "last_seen_seq")
		if err != nil {
			writeErr(w, err)
			return
		}
		lastSeq = parsed
	} else if rawID := strings.TrimSpace(r.Header.Get("Last-Event-ID")); rawID != "" {
		if parsedID, pErr := strconv.ParseInt(rawID, 10, 64); pErr == nil && parsedID >= 0 {
			lastSeq = parsedID
		}
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-store, private")
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")

	sw := newSSEStreamWriter(w, r, flusher)
	defer sw.Close()

	sub := s.hub.subscribe(roomID, part.ParticipantID)
	defer s.hub.unsubscribe(roomID, sub)

	var watchCh <-chan uint64
	if ch, stopWatch, wErr := s.Store.rhiza.WatchTables("pabal_chat_events"); wErr == nil {
		watchCh = ch
		defer stopWatch()
	}
	var ephTypingCh, ephRevokeCh <-chan []byte
	if ch, stopTyping, tErr := s.Store.rhiza.EphemeralSubscribe("pabal:typing:" + roomID); tErr == nil {
		ephTypingCh = ch
		defer stopTyping()
	}
	if ch, stopRevoke, rErr := s.Store.rhiza.EphemeralSubscribe("pabal:revoke:" + roomID); rErr == nil {
		ephRevokeCh = ch
		defer stopRevoke()
	}

	names := s.Store.ListParticipantDisplayNames(r.Context(), roomID)
	sendEvent := func(evt ChatEvent, live bool) bool {
		if sharedOnly && evt.Visibility != VisibilityShared {
			return true
		}
		if evt.Seq <= lastSeq {
			return true
		}
		name := names[evt.ParticipantID]
		if name == "" {
			names = s.Store.ListParticipantDisplayNames(r.Context(), roomID)
			name = names[evt.ParticipantID]
		}
		payload := struct {
			ChatEvent
			ParticipantName string `json:"participant_name,omitempty"`
			IsSelf          bool   `json:"is_self,omitempty"`
			ShouldNotify    bool   `json:"should_notify"`
		}{
			ChatEvent:       evt,
			ParticipantName: name,
			IsSelf:          evt.ParticipantID != "" && evt.ParticipantID == part.ParticipantID,
			ShouldNotify:    live && ShouldNotifyEvent(part.NotificationPolicy, evt, part.ParticipantID, part.DisplayName),
		}
		data, err := marshalJSONFast(payload)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(sw, "event: chat_event\nid: %d\ndata: %s\n\n", evt.Seq, data); err != nil {
			return false
		}
		lastSeq = evt.Seq
		if err := sw.Flush(); err != nil {
			return false
		}
		return true
	}

	if evts, _, err := s.Store.ListEventsOnlyAfter(r.Context(), roomID, lastSeq, sharedOnly, DefaultEventPageLimit); err == nil {
		for _, evt := range evts {
			if !sendEvent(evt, false) {
				return
			}
		}
	}
	if err := sw.Flush(); err != nil {
		return
	}

	ticker := time.NewTicker(25 * time.Second)
	defer ticker.Stop()

	drainEvents := func(live bool) bool {
		evts, _, err := s.Store.ListEventsOnlyAfter(r.Context(), roomID, lastSeq, sharedOnly, DefaultEventPageLimit)
		if err != nil {
			return false
		}
		for _, evt := range evts {
			if !sendEvent(evt, live) {
				return false
			}
		}
		return true
	}

	for {
		select {
		case <-r.Context().Done():
			return
		case <-sub.done:
			return
		case evt := <-sub.ch:
			if !sendEvent(evt, true) {
				return
			}
		case _, ok := <-watchCh:
			if !ok {
				watchCh = nil
				continue
			}
			if !drainEvents(true) {
				return
			}
		case raw, ok := <-ephTypingCh:
			if !ok {
				ephTypingCh = nil
				continue
			}
			var tp struct {
				ParticipantID string `json:"participant_id"`
			}
			if unmarshalJSONFast(raw, &tp) == nil && tp.ParticipantID == part.ParticipantID {
				continue
			}
			if _, err := fmt.Fprintf(sw, "event: typing\ndata: %s\n\n", string(raw)); err != nil {
				return
			}
			if err := sw.Flush(); err != nil {
				return
			}
		case raw, ok := <-ephRevokeCh:
			if !ok {
				ephRevokeCh = nil
				continue
			}
			var rv struct {
				ParticipantIDs []string `json:"participant_ids"`
			}
			if unmarshalJSONFast(raw, &rv) == nil {
				for _, id := range rv.ParticipantIDs {
					if id == part.ParticipantID {
						return
					}
				}
			}
		case typingJSON := <-sub.typingCh:
			if _, err := fmt.Fprintf(sw, "event: typing\ndata: %s\n\n", typingJSON); err != nil {
				return
			}
			if err := sw.Flush(); err != nil {
				return
			}
		case <-ticker.C:
			if !drainEvents(true) {
				return
			}
		}
	}
}
