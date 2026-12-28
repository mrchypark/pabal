package pabal

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/mrchypark/rhiza"
	"github.com/mrchypark/rhiza/pkg/managedruntime"
)

// Actor identifies an already-authenticated workspace caller.
// Authentication and authorization are out of scope for pabal and must be
// enforced by an external gateway / authorizer.
type Actor struct {
	Subject     string
	DisplayName string
}

// Authorizer resolves the caller identity and verifies workspace access.
// Implementations delegate to an external authz / gateway layer.
type Authorizer interface {
	AuthorizeWorkspace(ctx context.Context, r *http.Request, workspaceID string) (Actor, error)
}

// TrustedHeaderAuthorizer reads caller identity from gateway-injected headers
// (X-Pabal-Subject and optional X-Pabal-Display-Name). Only use behind a
// trusted gateway that strips untrusted client headers.
type TrustedHeaderAuthorizer struct {
	SubjectHeader     string
	DisplayNameHeader string
}

func (a TrustedHeaderAuthorizer) AuthorizeWorkspace(_ context.Context, r *http.Request, _ string) (Actor, error) {
	subHdr := a.SubjectHeader
	if subHdr == "" {
		subHdr = "X-Pabal-Subject"
	}
	nameHdr := a.DisplayNameHeader
	if nameHdr == "" {
		nameHdr = "X-Pabal-Display-Name"
	}
	sub := strings.TrimSpace(r.Header.Get(subHdr))
	if sub == "" || !ValidID(sub) {
		return Actor{}, ErrForbidden
	}
	name := strings.TrimSpace(r.Header.Get(nameHdr))
	if name == "" {
		name = sub
	}
	return Actor{Subject: sub, DisplayName: truncateRunes(name, 80)}, nil
}

// BlobMeta describes an immutable stored object (attachment or cold archive segment).
type BlobMeta struct {
	ID     string
	SHA256 string
	Size   int64
	MIME   string
}

// BlobStore is the pluggable object storage interface for chat attachments and
// cold NDJSON archive segments.
type BlobStore interface {
	Create(ctx context.Context, workspaceID, name, mimeType, actor string, body []byte, metadata map[string]string) (BlobMeta, bool, error)
	Get(ctx context.Context, workspaceID, assetID string) (BlobMeta, error)
	ContentRange(ctx context.Context, workspaceID, assetID string, offset, length int64) (BlobMeta, io.ReadCloser, error)
	Delete(ctx context.Context, workspaceID, assetID string) error
	PutDerivative(ctx context.Context, workspaceID, assetID, kind, mimeType, producer string, body []byte) error
}

// LifecycleEvent is emitted to an optional EventSink on major room lifecycle transitions.
type LifecycleEvent struct {
	EventType   string
	WorkspaceID string
	RoomID      string
	Actor       string
	OperationID string
	CreatedAt   time.Time
}

// EventSink optionally receives room lifecycle and alert events.
type EventSink interface {
	Emit(ctx context.Context, ev LifecycleEvent) error
}

// AgentInvokeRequest carries a prompt invoked inside an internal room.
type AgentInvokeRequest struct {
	WorkspaceID     string
	RoomID          string
	SessionKey      string
	ConnectionID    string
	Actor           Actor
	Prompt          string
	ParentMessageID string
	Request         *http.Request
}

// AgentInvokeResult is the response returned by an optional AgentInvoker.
type AgentInvokeResult struct {
	AgentID   string
	AgentName string
	ReplyText string
	Meta      any
}

// AgentInvoker optionally integrates an external assistant/bot into internal rooms.
type AgentInvoker interface {
	Invoke(ctx context.Context, req AgentInvokeRequest) (AgentInvokeResult, error)
}

// MemBlobStore is a thread-safe in-memory BlobStore suitable for development and tests.
type MemBlobStore struct {
	mu    sync.RWMutex
	blobs map[string]memBlobEntry
}

type memBlobEntry struct {
	meta BlobMeta
	data []byte
}

func NewMemBlobStore() *MemBlobStore {
	return &MemBlobStore{blobs: make(map[string]memBlobEntry)}
}

func (m *MemBlobStore) Create(_ context.Context, workspaceID, _, mimeType, _ string, body []byte, _ map[string]string) (BlobMeta, bool, error) {
	id, err := newRandomID("blob")
	if err != nil {
		return BlobMeta{}, false, err
	}
	sum := sha256.Sum256(body)
	meta := BlobMeta{
		ID:     id,
		SHA256: hex.EncodeToString(sum[:]),
		Size:   int64(len(body)),
		MIME:   mimeType,
	}
	m.mu.Lock()
	m.blobs[workspaceID+"\x00"+id] = memBlobEntry{meta: meta, data: bytes.Clone(body)}
	m.mu.Unlock()
	return meta, true, nil
}

func (m *MemBlobStore) Get(_ context.Context, workspaceID, assetID string) (BlobMeta, error) {
	m.mu.RLock()
	e, ok := m.blobs[workspaceID+"\x00"+assetID]
	m.mu.RUnlock()
	if !ok {
		return BlobMeta{}, ErrNotFound
	}
	return e.meta, nil
}

func (m *MemBlobStore) ContentRange(_ context.Context, workspaceID, assetID string, offset, length int64) (BlobMeta, io.ReadCloser, error) {
	m.mu.RLock()
	e, ok := m.blobs[workspaceID+"\x00"+assetID]
	m.mu.RUnlock()
	if !ok {
		return BlobMeta{}, nil, ErrNotFound
	}
	if offset < 0 {
		offset = 0
	}
	if offset > int64(len(e.data)) {
		offset = int64(len(e.data))
	}
	end := offset + length
	if length <= 0 || end > int64(len(e.data)) {
		end = int64(len(e.data))
	}
	return e.meta, io.NopCloser(bytes.NewReader(e.data[offset:end])), nil
}

func (m *MemBlobStore) Delete(_ context.Context, workspaceID, assetID string) error {
	m.mu.Lock()
	delete(m.blobs, workspaceID+"\x00"+assetID)
	m.mu.Unlock()
	return nil
}

func (m *MemBlobStore) PutDerivative(_ context.Context, _, _, _, _, _ string, _ []byte) error {
	return nil
}

// RhizaStore wraps an embedded *rhiza.DB or managedruntime.App with pabal's SQL schema.
type RhizaStore struct {
	db    managedruntime.App
	local bool
}

type directRhizaApp struct {
	*rhiza.DB
}

func (a directRhizaApp) Ready(ctx context.Context) error {
	if a.DB == nil || !a.DB.Ready() {
		return rhiza.ErrNotReady
	}
	return ctx.Err()
}

// OpenLocalRhiza opens an embedded single-node Rhiza database at dir and applies migrations.
func OpenLocalRhiza(ctx context.Context, dir string) (*RhizaStore, error) {
	return OpenLocalRhizaWithConfig(ctx, rhiza.Config{
		Local:   true,
		DataDir: dir,
		NodeID:  "pabal-1",
	})
}

// OpenLocalRhizaWithConfig opens an embedded single-node Rhiza database with custom
// rhiza v0.55+ runtime tuning (WALSyncInterval, WALGroupCommitDelay, etc.) and applies migrations.
func OpenLocalRhizaWithConfig(ctx context.Context, cfg rhiza.Config) (*RhizaStore, error) {
	cfg.Local = true
	if strings.TrimSpace(cfg.NodeID) == "" {
		cfg.NodeID = "pabal-1"
	}
	db, err := rhiza.Open(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open rhiza: %w", err)
	}
	rs, err := NewRhizaStore(ctx, directRhizaApp{DB: db}, true)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return rs, nil
}

func hasAnyRhizaEnv() bool {
	for _, kv := range os.Environ() {
		if k, v, ok := strings.Cut(kv, "="); ok && strings.HasPrefix(k, "RHIZA_") && strings.TrimSpace(v) != "" {
			return true
		}
	}
	return false
}

func hasManagedRuntimeEnv() bool {
	for _, key := range []string{"RHIZA_APP_MODE", "RHIZA_CLUSTER_NAME", "RHIZA_CLUSTER_UID", "RHIZA_PVC_CONFIG"} {
		if strings.TrimSpace(os.Getenv(key)) != "" {
			return true
		}
	}
	return false
}

// OpenRhizaFromEnv opens Rhiza from managedruntime or any RHIZA_* environment
// variables when configured, falling back to an embedded local store at defaultDir.
// When managed-runtime / operator env vars are present, startup errors fail closed.
func OpenRhizaFromEnv(ctx context.Context, defaultDir string) (*RhizaStore, error) {
	if hasManagedRuntimeEnv() {
		app, err := managedruntime.OpenAppFromEnvironment(ctx)
		if err != nil {
			return nil, fmt.Errorf("open rhiza managedruntime: %w", err)
		}
		isLocal := false
		if cfg, cErr := managedruntime.AppConfigFromEnvironment(); cErr == nil && cfg != nil {
			isLocal = cfg.Local
		}
		rs, err := NewRhizaStore(ctx, app, isLocal)
		if err != nil {
			return nil, errors.Join(err, app.Close())
		}
		return rs, nil
	}
	if !hasAnyRhizaEnv() {
		return OpenLocalRhiza(ctx, defaultDir)
	}
	cfg, err := rhiza.ConfigFromEnv()
	if err != nil {
		return nil, fmt.Errorf("rhiza config from env: %w", err)
	}
	if strings.TrimSpace(os.Getenv("RHIZA_DATA_DIR")) == "" && defaultDir != "" {
		cfg.DataDir = defaultDir
	}
	if len(cfg.Members) == 0 {
		cfg.Local = true
		if strings.TrimSpace(cfg.NodeID) == "" {
			cfg.NodeID = "pabal-1"
		}
		// rhiza.ConfigFromEnv defaults BindAddr/PeerAddr for clustered mode;
		// clear them when auto-selecting local mode unless explicitly set by env.
		if strings.TrimSpace(os.Getenv("RHIZA_BIND_ADDR")) == "" {
			cfg.BindAddr = ""
		}
		if strings.TrimSpace(os.Getenv("RHIZA_PEER_ADDR")) == "" {
			cfg.PeerAddr = ""
		}
	}
	db, err := rhiza.Open(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("open rhiza from env: %w", err)
	}
	rs, err := NewRhizaStore(ctx, directRhizaApp{DB: db}, cfg.Local)
	if err != nil {
		return nil, errors.Join(err, db.Close())
	}
	return rs, nil
}

// NewRhizaStore wraps an existing managedruntime.App (or *rhiza.DB via WrapRhizaDB)
// and applies pabal's schema migrations.
func NewRhizaStore(ctx context.Context, app managedruntime.App, local bool) (*RhizaStore, error) {
	if app == nil {
		return nil, errors.New("rhiza app is required")
	}
	s := &RhizaStore{db: app, local: local}
	deadline := time.Now().Add(30 * time.Second)
	for {
		if app.Ready(ctx) == nil {
			break
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return nil, errors.New("rhiza store did not become ready")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := s.migrate(ctx); err != nil {
		return nil, err
	}
	return s, nil
}

// WrapRhizaDB adapts *rhiza.DB to managedruntime.App.
func WrapRhizaDB(db *rhiza.DB) managedruntime.App {
	return directRhizaApp{DB: db}
}

func (s *RhizaStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *RhizaStore) Ready(ctx context.Context) bool {
	return s != nil && s.db != nil && s.db.Ready(ctx) == nil
}

func (s *RhizaStore) CheckQuorum(ctx context.Context) error {
	if s == nil || s.db == nil {
		return errors.New("rhiza store is not open")
	}
	if err := s.db.Ready(ctx); err != nil {
		return err
	}
	_, err := s.db.Query(ctx, rhiza.QueryRequest{
		SQL:         "SELECT 1",
		Consistency: s.readConsistency(),
	})
	return err
}

func (s *RhizaStore) readConsistency() string {
	if s != nil && !s.local {
		return rhiza.ConsistencyLinearizable
	}
	return rhiza.ConsistencyLocal
}

// ExecuteAsync executes a write with rhiza.WithAsyncWrite (skips foreground
// object-store/local-backup barriers while retaining quorum/local WAL durability).
func (s *RhizaStore) ExecuteAsync(ctx context.Context, req rhiza.ExecuteRequest) (rhiza.ExecuteResponse, error) {
	if s == nil || s.db == nil {
		return rhiza.ExecuteResponse{}, errors.New("rhiza store is not open")
	}
	return s.db.Execute(rhiza.WithAsyncWrite(ctx), req)
}

// App returns the underlying managedruntime.App for operator guard-probe integration.
func (s *RhizaStore) App() managedruntime.App {
	if s == nil {
		return nil
	}
	return s.db
}

// ObjectStoreStats returns Rhiza object-store statistics when backed by an embedded *rhiza.DB.
func (s *RhizaStore) ObjectStoreStats() (rhiza.ObjectStoreStats, bool) {
	if s == nil || s.db == nil {
		return rhiza.ObjectStoreStats{}, false
	}
	if st, ok := s.db.(interface {
		ObjectStoreStats() (rhiza.ObjectStoreStats, bool)
	}); ok {
		return st.ObjectStoreStats()
	}
	return rhiza.ObjectStoreStats{}, false
}

// EphemeralDrops returns the count of dropped ephemeral pub/sub messages when supported.
func (s *RhizaStore) EphemeralDrops() uint64 {
	if s == nil || s.db == nil {
		return 0
	}
	if d, ok := s.db.(interface{ EphemeralDrops() uint64 }); ok {
		return d.EphemeralDrops()
	}
	return 0
}

func (s *RhizaStore) WatchTables(tables ...string) (<-chan uint64, func(), error) {
	if s == nil || s.db == nil {
		return nil, nil, errors.New("rhiza store is not open")
	}
	if w, ok := s.db.(interface {
		WatchTables(tables ...string) (<-chan uint64, func(), error)
	}); ok {
		return w.WatchTables(tables...)
	}
	return nil, nil, errors.New("WatchTables unsupported by rhiza backend")
}

func (s *RhizaStore) EphemeralPublish(ctx context.Context, topic string, payload []byte) error {
	if s == nil || s.db == nil {
		return errors.New("rhiza store is not open")
	}
	if ep, ok := s.db.(interface {
		EphemeralPublish(context.Context, string, []byte) error
	}); ok {
		return ep.EphemeralPublish(ctx, topic, payload)
	}
	return errors.New("EphemeralPublish unsupported by rhiza backend")
}

func (s *RhizaStore) EphemeralSubscribe(topic string) (<-chan []byte, func(), error) {
	if s == nil || s.db == nil {
		return nil, nil, errors.New("rhiza store is not open")
	}
	if es, ok := s.db.(interface {
		EphemeralSubscribe(string) (<-chan []byte, func(), error)
	}); ok {
		return es.EphemeralSubscribe(topic)
	}
	return nil, nil, errors.New("EphemeralSubscribe unsupported by rhiza backend")
}

func (s *RhizaStore) migrate(ctx context.Context) error {
	return s.db.Migrate(ctx, []rhiza.Migration{
		{
			Version: 1,
			Name:    "pabal_chat_core",
			Statements: []rhiza.SQLStatement{
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_rooms (
    id TEXT PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    title TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    scope TEXT NOT NULL DEFAULT 'external',
    last_seq INTEGER NOT NULL DEFAULT 0,
    evicted_through_seq INTEGER NOT NULL DEFAULT 0,
    session_epoch INTEGER NOT NULL DEFAULT 0,
    attachment_bytes_total INTEGER NOT NULL DEFAULT 0,
    archived_at TEXT NOT NULL DEFAULT '',
    deleted_at TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL
)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_invites (
    invite_id TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    expires_at TEXT NOT NULL,
    revoked_at TEXT NOT NULL DEFAULT '',
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS idx_pabal_invites_room ON pabal_chat_invites(room_id, revoked_at)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_participants (
    room_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    party_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    principal_ref TEXT NOT NULL DEFAULT '',
    guest_token_hash TEXT NOT NULL DEFAULT '',
    display_name TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'participant',
    notification_policy TEXT NOT NULL DEFAULT 'all_messages',
    last_read_seq INTEGER NOT NULL DEFAULT 0,
    revoked_at TEXT NOT NULL DEFAULT '',
    claimed_at TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    PRIMARY KEY (room_id, participant_id)
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS idx_pabal_participants_token ON pabal_chat_participants(guest_token_hash) WHERE guest_token_hash != ''`},
				{SQL: `CREATE UNIQUE INDEX IF NOT EXISTS idx_pabal_participants_principal ON pabal_chat_participants(room_id, principal_ref) WHERE principal_ref != '' AND revoked_at = ''`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_events (
    room_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    event_id TEXT NOT NULL,
    message_id TEXT NOT NULL DEFAULT '',
    parent_message_id TEXT NOT NULL DEFAULT '',
    participant_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    visibility TEXT NOT NULL DEFAULT 'shared',
    payload_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (room_id, seq),
    UNIQUE (room_id, event_id)
)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_messages_view (
    room_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    parent_message_id TEXT NOT NULL DEFAULT '',
    participant_id TEXT NOT NULL,
    visibility TEXT NOT NULL DEFAULT 'shared',
    body TEXT NOT NULL DEFAULT '',
    attachment_asset_id TEXT NOT NULL DEFAULT '',
    attachment_sha256 TEXT NOT NULL DEFAULT '',
    attachment_name TEXT NOT NULL DEFAULT '',
    attachment_mime TEXT NOT NULL DEFAULT '',
    attachment_size INTEGER NOT NULL DEFAULT 0,
    edited_at TEXT NOT NULL DEFAULT '',
    deleted_at TEXT NOT NULL DEFAULT '',
    created_seq INTEGER NOT NULL DEFAULT 0,
    last_seq INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (room_id, message_id)
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS idx_pabal_messages_room_seq ON pabal_chat_messages_view(room_id, last_seq DESC)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_extracted_items (
    id TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    visibility TEXT NOT NULL,
    party_id TEXT NOT NULL,
    title TEXT NOT NULL,
    body TEXT NOT NULL DEFAULT '',
    due_at TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open',
    created_at TEXT NOT NULL
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS idx_pabal_extracted_room_vis ON pabal_chat_extracted_items(room_id, visibility, party_id, created_at DESC)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_reactions (
    room_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    emoji TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (room_id, message_id, participant_id, emoji)
)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_pins (
    room_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    pinned_by TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (room_id, message_id)
)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_segments (
    room_id TEXT NOT NULL,
    segment_id TEXT NOT NULL PRIMARY KEY,
    seq_start INTEGER NOT NULL,
    seq_end INTEGER NOT NULL,
    sealed_asset_id TEXT NOT NULL,
    event_count INTEGER NOT NULL,
    created_at TEXT NOT NULL
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS idx_pabal_segments_room ON pabal_chat_segments(room_id, seq_end DESC)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_hidden_messages (
    room_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (room_id, message_id, participant_id)
)`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_deleted_messages (
    room_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    deleted_by TEXT NOT NULL,
    deleted_at TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT 'user_deleted',
    PRIMARY KEY (room_id, message_id)
)`},
			},
		},
		{
			Version: 2,
			Name:    "pabal_chat_segment_bloom_and_worker_leases",
			Statements: []rhiza.SQLStatement{
				{SQL: `ALTER TABLE pabal_chat_segments ADD COLUMN bloom_b64 TEXT NOT NULL DEFAULT ''`},
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_worker_leases (
    lease_name TEXT PRIMARY KEY,
    holder_id TEXT NOT NULL,
    lease_epoch INTEGER NOT NULL DEFAULT 0,
    expires_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
)`},
			},
		},
		{
			Version: 3,
			Name:    "pabal_chat_stream_tickets",
			Statements: []rhiza.SQLStatement{
				{SQL: `CREATE TABLE IF NOT EXISTS pabal_chat_stream_tickets (
    jti TEXT PRIMARY KEY,
    room_id TEXT NOT NULL,
    participant_id TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    consumed_at TEXT NOT NULL
)`},
				{SQL: `CREATE INDEX IF NOT EXISTS idx_pabal_stream_tickets_exp ON pabal_chat_stream_tickets(expires_at)`},
			},
		},
	})
}

func newRandomID(prefix string) (string, error) {
	var b [12]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return prefix + "_" + hex.EncodeToString(b[:]), nil
}

func requestID(prefix, key string) string {
	var b [8]byte
	_, _ = rand.Read(b[:])
	if key == "" {
		return prefix + "-" + hex.EncodeToString(b[:])
	}
	return prefix + "-" + key + "-" + hex.EncodeToString(b[:4])
}

func int64Ptr(v int64) *int64 { return &v }

func asString(v any) string {
	if v == nil {
		return ""
	}
	switch x := v.(type) {
	case string:
		return x
	case []byte:
		return string(x)
	default:
		return fmt.Sprint(x)
	}
}

func asInt64(v any) int64 {
	switch x := v.(type) {
	case int64:
		return x
	case int:
		return int64(x)
	case float64:
		return int64(x)
	case uint64:
		return int64(x)
	default:
		return 0
	}
}

func truncateRunes(s string, max int) string {
	if max <= 0 {
		return ""
	}
	n := 0
	for i := range s {
		if n == max {
			return s[:i]
		}
		n++
	}
	return s
}
