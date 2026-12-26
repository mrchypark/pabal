package pabal

import (
	"bufio"
	"bytes"
	"container/list"
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	kitlog "github.com/go-kit/log"
	"github.com/mrchypark/daramjwee"
	"github.com/mrchypark/daramjwee/pkg/policy"
	"github.com/mrchypark/daramjwee/pkg/store/filestore"
	"github.com/mrchypark/daramjwee/pkg/store/memstore"
)

const (
	DefaultArchiveMinEvents       = 500
	DefaultArchiveMaxAge          = 7 * 24 * time.Hour
	DefaultArchiveHotWindow       = 100
	DefaultArchiveSweepEvery      = 5 * time.Minute
	DefaultCacheMaxBytes          = int64(64 << 20)  // 64 MiB Tier-0 RAM
	DefaultCacheDiskMaxBytes      = int64(256 << 20) // 256 MiB Tier-1 Disk (when enabled)
	DefaultCacheTTL               = 15 * time.Minute
	DefaultCompactMinSegments     = 4
	DefaultCompactSmallThreshold  = 200
	DefaultCompactMaxEvents       = 2000
	DefaultWorkerLeaseTTL         = 2 * time.Minute
	cacheDirEphemeralTopic        = "pabal:cache:dir"
	InternalCachePathPrefix       = "/api/v1/internal/cache/"
	InternalCacheTokenHeader      = "X-Pabal-Internal-Token"
)

// ArchiveConfig controls automatic cold segment sealing, compaction, and
// pod-local daramjwee Tier-0/Tier-1 caching with Rhiza peer cache discovery.
type ArchiveConfig struct {
	SealMinEvents              int
	SealMaxAge                 time.Duration
	HotWindowEvents            int
	SweepInterval              time.Duration
	CacheMaxBytes              int64
	CacheDiskDir               string
	CacheDiskMaxBytes          int64
	CacheTTL                   time.Duration
	PeerAdvertiseURL           string
	InternalToken              string
	CompactMinSegments         int
	CompactSmallEventThreshold int
	CompactMaxEvents           int
	WorkerLeaseTTL             time.Duration
}

// DefaultArchiveConfig returns default sealing, compaction, and caching thresholds.
func DefaultArchiveConfig() ArchiveConfig {
	return ArchiveConfig{
		SealMinEvents:              DefaultArchiveMinEvents,
		SealMaxAge:                 DefaultArchiveMaxAge,
		HotWindowEvents:            DefaultArchiveHotWindow,
		SweepInterval:              DefaultArchiveSweepEvery,
		CacheMaxBytes:              DefaultCacheMaxBytes,
		CacheDiskMaxBytes:          DefaultCacheDiskMaxBytes,
		CacheTTL:                   DefaultCacheTTL,
		CompactMinSegments:         DefaultCompactMinSegments,
		CompactSmallEventThreshold: DefaultCompactSmallThreshold,
		CompactMaxEvents:           DefaultCompactMaxEvents,
		WorkerLeaseTTL:             DefaultWorkerLeaseTTL,
	}
}

// ArchiveConfigFromEnv reads ArchiveConfig overrides from PABAL_* environment variables.
func ArchiveConfigFromEnv() ArchiveConfig {
	cfg := DefaultArchiveConfig()
	if v := strings.TrimSpace(os.Getenv("PABAL_ARCHIVE_MIN_EVENTS")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			cfg.SealMinEvents = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("PABAL_ARCHIVE_MAX_AGE")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.SealMaxAge = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("PABAL_ARCHIVE_HOT_WINDOW")); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n >= 0 {
			cfg.HotWindowEvents = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("PABAL_ARCHIVE_SWEEP_INTERVAL")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.SweepInterval = d
		}
	}
	if v := strings.TrimSpace(os.Getenv("PABAL_CACHE_MAX_BYTES")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			cfg.CacheMaxBytes = n
		}
	}
	if v := strings.TrimSpace(os.Getenv("PABAL_CACHE_TTL")); v != "" {
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			cfg.CacheTTL = d
		}
	}
	cfg.CacheDiskDir = strings.TrimSpace(os.Getenv("PABAL_CACHE_DISK_DIR"))
	if v := strings.TrimSpace(os.Getenv("PABAL_CACHE_DISK_MAX_BYTES")); v != "" {
		if n, err := strconv.ParseInt(v, 10, 64); err == nil && n > 0 {
			cfg.CacheDiskMaxBytes = n
		}
	}
	cfg.InternalToken = strings.TrimSpace(os.Getenv("PABAL_INTERNAL_TOKEN"))
	cfg.PeerAdvertiseURL = strings.TrimRight(strings.TrimSpace(os.Getenv("PABAL_ADVERTISE_URL")), "/")
	if cfg.PeerAdvertiseURL == "" {
		if podIP := strings.TrimSpace(os.Getenv("POD_IP")); podIP != "" {
			addr := strings.TrimSpace(os.Getenv("PABAL_ADDR"))
			if addr == "" {
				addr = "0.0.0.0:8082"
			}
			_, port, err := net.SplitHostPort(addr)
			if err != nil || port == "" {
				port = "8082"
			}
			cfg.PeerAdvertiseURL = "http://" + net.JoinHostPort(podIP, port)
		}
	}
	return cfg
}

type peerCacheHint struct {
	SegmentID string `json:"segment_id"`
	PeerURL   string `json:"peer_url"`
	ExpiresAt int64  `json:"expires_at"`
}

type decodedSegEntry struct {
	segmentID string
	events    []ChatEvent
	sizeBytes int64
	expiresAt time.Time
	elem      *list.Element
}

// SegmentCache provides pod-local stream-through caching of sealed NDJSON
// segments using daramjwee (MemStore + SIEVE) and cross-pod cache reuse via
// Rhiza EphemeralPublish / EphemeralSubscribe.
type SegmentCache struct {
	cfg        ArchiveConfig
	cache      daramjwee.Cache
	rhiza      *RhizaStore
	httpClient *http.Client

	mu        sync.RWMutex
	peers     map[string]map[string]time.Time // segment_id -> peerURL -> expiresAt
	stopSub   func()
	closeOnce sync.Once

	decMu        sync.RWMutex
	decoded      map[string]*decodedSegEntry
	decodedOrder *list.List
	decodedBytes int64
	decodedMax   int64
}

// NewSegmentCache creates a daramjwee-backed SegmentCache wired to Rhiza's
// ephemeral peer pub-sub when store is non-nil.
func NewSegmentCache(store *RhizaStore, cfg ArchiveConfig) (*SegmentCache, error) {
	if cfg.CacheMaxBytes <= 0 {
		cfg.CacheMaxBytes = DefaultCacheMaxBytes
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = DefaultCacheTTL
	}
	tier0 := memstore.New(cfg.CacheMaxBytes, policy.NewSieve())
	tiers := []daramjwee.Store{tier0}
	if dir := strings.TrimSpace(cfg.CacheDiskDir); dir != "" {
		diskMax := cfg.CacheDiskMaxBytes
		if diskMax <= 0 {
			diskMax = DefaultCacheDiskMaxBytes
		}
		tier1, fErr := filestore.New(
			dir,
			kitlog.NewNopLogger(),
			filestore.WithCapacity(diskMax),
			filestore.WithEviction(policy.NewSieve()),
		)
		if fErr != nil {
			return nil, fmt.Errorf("init daramjwee tier-1 disk cache: %w", fErr)
		}
		tiers = append(tiers, tier1)
	}
	dj, err := daramjwee.New(
		kitlog.NewNopLogger(),
		daramjwee.WithTiers(tiers...),
		daramjwee.WithFreshness(cfg.CacheTTL, 30*time.Second),
		daramjwee.WithOpTimeout(10*time.Second),
	)
	if err != nil {
		return nil, fmt.Errorf("init daramjwee segment cache: %w", err)
	}
	decMax := cfg.CacheMaxBytes / 2
	if decMax < 8<<20 {
		decMax = 8 << 20
	}
	c := &SegmentCache{
		cfg:          cfg,
		cache:        dj,
		rhiza:        store,
		httpClient:   &http.Client{Timeout: 3 * time.Second},
		peers:        make(map[string]map[string]time.Time),
		decoded:      make(map[string]*decodedSegEntry),
		decodedOrder: list.New(),
		decodedMax:   decMax,
	}
	if store != nil {
		if ch, stop, sErr := store.EphemeralSubscribe(cacheDirEphemeralTopic); sErr == nil {
			c.stopSub = stop
			go c.watchPeerHints(ch)
		}
	}
	return c, nil
}

// Close shuts down the underlying daramjwee cache and Rhiza subscription.
func (c *SegmentCache) Close() {
	if c == nil {
		return
	}
	c.closeOnce.Do(func() {
		if c.stopSub != nil {
			c.stopSub()
		}
		if c.cache != nil {
			c.cache.Close()
		}
	})
}

func (c *SegmentCache) watchPeerHints(ch <-chan []byte) {
	for rawMsg := range ch {
		var hint peerCacheHint
		if unmarshalJSONFast(rawMsg, &hint) != nil {
			continue
		}
		c.recordPeerHint(hint)
	}
}

func (c *SegmentCache) recordPeerHint(hint peerCacheHint) {
	segID := strings.TrimSpace(hint.SegmentID)
	peerURL := strings.TrimRight(strings.TrimSpace(hint.PeerURL), "/")
	if segID == "" || peerURL == "" || peerURL == c.cfg.PeerAdvertiseURL {
		return
	}
	exp := time.Unix(hint.ExpiresAt, 0)
	if time.Now().After(exp) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.peers[segID] == nil {
		c.peers[segID] = make(map[string]time.Time)
	}
	c.peers[segID][peerURL] = exp
}

func (c *SegmentCache) lookupPeers(segmentID string) []string {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.peers[segmentID]
	if len(m) == 0 {
		return nil
	}
	out := make([]string, 0, len(m))
	for peerURL, exp := range m {
		if now.After(exp) {
			delete(m, peerURL)
			continue
		}
		out = append(out, peerURL)
	}
	if len(m) == 0 {
		delete(c.peers, segmentID)
	}
	return out
}

func (c *SegmentCache) dropPeer(segmentID, peerURL string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m := c.peers[segmentID]; m != nil {
		delete(m, peerURL)
		if len(m) == 0 {
			delete(c.peers, segmentID)
		}
	}
}

func (c *SegmentCache) advertiseCached(ctx context.Context, segmentID string) {
	if c == nil || c.rhiza == nil || c.cfg.PeerAdvertiseURL == "" || segmentID == "" {
		return
	}
	payload, err := marshalJSONFast(peerCacheHint{
		SegmentID: segmentID,
		PeerURL:   c.cfg.PeerAdvertiseURL,
		ExpiresAt: time.Now().Add(c.cfg.CacheTTL).Unix(),
	})
	if err != nil {
		return
	}
	_ = c.rhiza.EphemeralPublish(ctx, cacheDirEphemeralTopic, payload)
}

type localOnlyFetcher struct{}

func (localOnlyFetcher) Fetch(context.Context, *daramjwee.Metadata) (*daramjwee.FetchResult, error) {
	return nil, daramjwee.ErrNotFound
}

// ServeInternalCache serves a segment strictly from this pod's local daramjwee
// Tier-0 cache so sibling pods can reuse warm segments without cascading.
func (c *SegmentCache) ServeInternalCache(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if c == nil || c.cache == nil {
		http.NotFound(w, r)
		return
	}
	if c.cfg.InternalToken != "" {
		got := strings.TrimSpace(r.Header.Get(InternalCacheTokenHeader))
		if subtle.ConstantTimeCompare([]byte(got), []byte(c.cfg.InternalToken)) != 1 {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
	}
	segID := strings.TrimSpace(strings.TrimPrefix(r.URL.Path, InternalCachePathPrefix))
	if !ValidID(segID) {
		http.NotFound(w, r)
		return
	}
	resp, err := c.cache.Get(r.Context(), segID, daramjwee.GetRequest{}, localOnlyFetcher{})
	if err != nil || resp == nil || resp.Body == nil {
		http.NotFound(w, r)
		return
	}
	defer resp.Close()
	w.Header().Set("Content-Type", "application/x-ndjson+zstd")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, resp)
}

type segmentOriginFetcher struct {
	cache       *SegmentCache
	workspaceID string
	segment     SealedSegment
	blobs       BlobStore
}

func (f *segmentOriginFetcher) Fetch(ctx context.Context, _ *daramjwee.Metadata) (*daramjwee.FetchResult, error) {
	// 1. Try sibling pods discovered via Rhiza Ephemeral cache directory.
	for _, peerURL := range f.cache.lookupPeers(f.segment.SegmentID) {
		rc, ok := f.fetchFromPeer(ctx, peerURL)
		if ok {
			return &daramjwee.FetchResult{
				Body:     rc,
				Metadata: &daramjwee.Metadata{CacheTag: f.segment.SealedAssetID},
			}, nil
		}
		f.cache.dropPeer(f.segment.SegmentID, peerURL)
	}
	// 2. Fallback to cold BlobStore origin (stream-through into daramjwee Tier 0).
	if f.blobs == nil {
		return nil, daramjwee.ErrNotFound
	}
	meta, err := f.blobs.Get(ctx, f.workspaceID, f.segment.SealedAssetID)
	if err != nil {
		return nil, err
	}
	if meta.Size <= 0 {
		return &daramjwee.FetchResult{
			Body:     io.NopCloser(bytes.NewReader(nil)),
			Metadata: &daramjwee.Metadata{CacheTag: f.segment.SealedAssetID},
		}, nil
	}
	_, rc, err := f.blobs.ContentRange(ctx, f.workspaceID, f.segment.SealedAssetID, 0, meta.Size)
	if err != nil {
		return nil, err
	}
	return &daramjwee.FetchResult{
		Body:     rc,
		Metadata: &daramjwee.Metadata{CacheTag: f.segment.SealedAssetID},
	}, nil
}

func (f *segmentOriginFetcher) fetchFromPeer(ctx context.Context, peerURL string) (io.ReadCloser, bool) {
	reqURL := peerURL + InternalCachePathPrefix + url.PathEscape(f.segment.SegmentID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, false
	}
	if f.cache.cfg.InternalToken != "" {
		req.Header.Set(InternalCacheTokenHeader, f.cache.cfg.InternalToken)
	}
	resp, err := f.cache.httpClient.Do(req)
	if err != nil {
		return nil, false
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		return nil, false
	}
	return resp.Body, true
}

func (c *SegmentCache) getDecoded(segmentID string) ([]ChatEvent, bool) {
	if c == nil || segmentID == "" {
		return nil, false
	}
	c.decMu.RLock()
	entry, ok := c.decoded[segmentID]
	c.decMu.RUnlock()
	if !ok {
		return nil, false
	}
	if time.Now().After(entry.expiresAt) {
		c.decMu.Lock()
		if e, still := c.decoded[segmentID]; still && time.Now().After(e.expiresAt) {
			delete(c.decoded, segmentID)
			if e.elem != nil {
				c.decodedOrder.Remove(e.elem)
				e.elem = nil
			}
			c.decodedBytes -= e.sizeBytes
		}
		c.decMu.Unlock()
		return nil, false
	}
	return entry.events, true
}

func estimateEventsBytes(evts []ChatEvent) int64 {
	var total int64 = 128
	for i := range evts {
		total += int64(len(evts[i].PayloadJSON) + len(evts[i].EventID) + len(evts[i].MessageID) + 128)
	}
	return total
}

func (c *SegmentCache) putDecoded(segmentID string, evts []ChatEvent) {
	if c == nil || segmentID == "" || c.decodedMax <= 0 {
		return
	}
	sz := estimateEventsBytes(evts)
	if sz > c.decodedMax {
		return
	}
	exp := time.Now().Add(c.cfg.CacheTTL)
	c.decMu.Lock()
	defer c.decMu.Unlock()
	if old, exists := c.decoded[segmentID]; exists {
		c.decodedBytes -= old.sizeBytes
		if old.elem != nil {
			c.decodedOrder.Remove(old.elem)
			old.elem = nil
		}
	}
	entry := &decodedSegEntry{
		segmentID: segmentID,
		events:    evts,
		sizeBytes: sz,
		expiresAt: exp,
	}
	entry.elem = c.decodedOrder.PushBack(entry)
	c.decoded[segmentID] = entry
	c.decodedBytes += sz
	for c.decodedBytes > c.decodedMax && c.decodedOrder.Len() > 0 {
		front := c.decodedOrder.Front()
		ev := front.Value.(*decodedSegEntry)
		if ev.segmentID == segmentID && c.decodedOrder.Len() == 1 {
			break
		}
		c.decodedOrder.Remove(front)
		ev.elem = nil
		if cur, ok := c.decoded[ev.segmentID]; ok && cur == ev {
			delete(c.decoded, ev.segmentID)
			c.decodedBytes -= ev.sizeBytes
		}
	}
}

// FetchSegmentEvents reads a sealed NDJSON segment through daramjwee (Tier-0 hit,
// sibling pod cache via Rhiza Ephemeral directory, or cold BlobStore passthrough)
// and advertises the warmed segment to sibling pods.
func (c *SegmentCache) FetchSegmentEvents(ctx context.Context, workspaceID string, seg SealedSegment, blobs BlobStore) ([]ChatEvent, error) {
	if c == nil || c.cache == nil {
		return fetchSegmentEventsDirect(ctx, workspaceID, seg, blobs)
	}
	if evts, ok := c.getDecoded(seg.SegmentID); ok {
		return evts, nil
	}
	fetcher := &segmentOriginFetcher{
		cache:       c,
		workspaceID: workspaceID,
		segment:     seg,
		blobs:       blobs,
	}
	resp, err := c.cache.Get(ctx, seg.SegmentID, daramjwee.GetRequest{}, fetcher)
	if err != nil {
		return nil, err
	}
	rawBytes, readErr := io.ReadAll(resp)
	closeErr := resp.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil && !errors.Is(closeErr, daramjwee.ErrTopWriteInvalidated) {
		return nil, closeErr
	}
	evts, parseErr := parseNDJSONEvents(rawBytes)
	if parseErr != nil {
		return nil, parseErr
	}
	c.putDecoded(seg.SegmentID, evts)
	c.advertiseCached(ctx, seg.SegmentID)
	return evts, nil
}

func fetchSegmentEventsDirect(ctx context.Context, workspaceID string, seg SealedSegment, blobs BlobStore) ([]ChatEvent, error) {
	if blobs == nil {
		return nil, errors.New("blob store unavailable")
	}
	meta, err := blobs.Get(ctx, workspaceID, seg.SealedAssetID)
	if err != nil {
		return nil, err
	}
	if meta.Size <= 0 {
		return nil, nil
	}
	_, rc, err := blobs.ContentRange(ctx, workspaceID, seg.SealedAssetID, 0, meta.Size)
	if err != nil {
		return nil, err
	}
	defer rc.Close()
	rawBytes, err := io.ReadAll(rc)
	if err != nil {
		return nil, err
	}
	return parseNDJSONEvents(rawBytes)
}

func (c *SegmentCache) getFromLocalTiers(ctx context.Context, segmentID string) ([]ChatEvent, bool) {
	if c == nil || c.cache == nil || segmentID == "" {
		return nil, false
	}
	resp, err := c.cache.Get(ctx, segmentID, daramjwee.GetRequest{}, localOnlyFetcher{})
	if err != nil || resp == nil || resp.Body == nil {
		return nil, false
	}
	rawBytes, readErr := io.ReadAll(resp)
	_ = resp.Close()
	if readErr != nil {
		return nil, false
	}
	evts, parseErr := parseNDJSONEvents(rawBytes)
	if parseErr != nil {
		return nil, false
	}
	c.putDecoded(segmentID, evts)
	return evts, true
}

// FetchSegmentEventsForKey uses the segment's Bloom filter (0 I/O skip when absent),
// local decoded/daramjwee tiers, and PABALSEG per-block Bloom + ContentRange partial
// reads on cache miss so point lookups only download matching blocks.
func (c *SegmentCache) FetchSegmentEventsForKey(ctx context.Context, workspaceID string, seg SealedSegment, blobs BlobStore, bloomKey string) ([]ChatEvent, error) {
	if bloomKey != "" && seg.BloomB64 != "" {
		if bf := decodeBloomBase64(seg.BloomB64); bf != nil && !bf.MayContain(bloomKey) {
			return nil, nil
		}
	}
	if evts, ok := c.getDecoded(seg.SegmentID); ok {
		return evts, nil
	}
	if evts, ok := c.getFromLocalTiers(ctx, seg.SegmentID); ok {
		return evts, nil
	}
	if blobs != nil && bloomKey != "" {
		footer, ok, err := fetchSegmentFooterRange(ctx, workspaceID, seg.SealedAssetID, blobs)
		if err != nil {
			return nil, err
		}
		if ok {
			if bf := decodeBloomBase64(footer.BloomB64); bf != nil && !bf.MayContain(bloomKey) {
				return nil, nil
			}
			matched := filterBlocksByBloom(footer.Blocks, bloomKey)
			if len(matched) == 0 {
				return nil, nil
			}
			if len(matched) < len(footer.Blocks) {
				return fetchSegmentBlocksRange(ctx, workspaceID, seg.SealedAssetID, blobs, matched)
			}
		}
	}
	return c.FetchSegmentEvents(ctx, workspaceID, seg, blobs)
}

// FetchSegmentEventsAfter uses local decoded/daramjwee tiers first, then PABALSEG
// block indexes + ContentRange partial reads when afterSeq falls inside a segment.
func (c *SegmentCache) FetchSegmentEventsAfter(ctx context.Context, workspaceID string, seg SealedSegment, blobs BlobStore, afterSeq int64) ([]ChatEvent, error) {
	if seg.SeqEnd <= afterSeq {
		return nil, nil
	}
	if evts, ok := c.getDecoded(seg.SegmentID); ok {
		return evts, nil
	}
	if evts, ok := c.getFromLocalTiers(ctx, seg.SegmentID); ok {
		return evts, nil
	}
	if blobs != nil && afterSeq >= seg.SeqStart {
		footer, ok, err := fetchSegmentFooterRange(ctx, workspaceID, seg.SealedAssetID, blobs)
		if err != nil {
			return nil, err
		}
		if ok {
			matched := filterBlocksBySeq(footer.Blocks, afterSeq)
			if len(matched) == 0 {
				return nil, nil
			}
			if len(matched) < len(footer.Blocks) {
				return fetchSegmentBlocksRange(ctx, workspaceID, seg.SealedAssetID, blobs, matched)
			}
		}
	}
	return c.FetchSegmentEvents(ctx, workspaceID, seg, blobs)
}

func parseNDJSONEvents(data []byte) ([]ChatEvent, error) {
	return parseNDJSONEventsAuto(data)
}

func parseNDJSONEventsRaw(data []byte) ([]ChatEvent, error) {
	if len(data) == 0 {
		return nil, nil
	}
	if isZstd(data) {
		dec, err := decompressZstd(data)
		if err != nil {
			return nil, fmt.Errorf("decompress zstd segment: %w", err)
		}
		data = dec
	}
	estLines := bytes.Count(data, []byte{'\n'})
	if estLines < 16 {
		estLines = 16
	}
	out := make([]ChatEvent, 0, estLines)
	scanner := bufio.NewScanner(bytes.NewReader(data))
	scanner.Buffer(make([]byte, 0, 64*1024), 4<<20)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		var ev ChatEvent
		if unmarshalJSONFast(line, &ev) == nil && ev.RoomID != "" && ev.Seq > 0 {
			out = append(out, ev)
		}
	}
	return out, scanner.Err()
}

func projectSegmentEventsToMessages(evts []ChatEvent, softDeletes map[string]string, hidden map[string]bool, sharedOnly bool) []MessageView {
	order := make([]string, 0, len(evts))
	byID := make(map[string]*MessageView, len(evts))

	for _, ev := range evts {
		if sharedOnly && ev.Visibility != VisibilityShared {
			continue
		}
		switch ev.Kind {
		case KindPost:
			var p TextPayload
			_ = unmarshalJSONFast([]byte(ev.PayloadJSON), &p)
			mv := &MessageView{
				RoomID:          ev.RoomID,
				MessageID:       ev.MessageID,
				ParentMessageID: ev.ParentMessageID,
				ParticipantID:   ev.ParticipantID,
				Visibility:      ev.Visibility,
				Body:            p.Body,
				CreatedSeq:      ev.Seq,
				LastSeq:         ev.Seq,
				CreatedAt:       ev.CreatedAt,
			}
			byID[ev.MessageID] = mv
			order = append(order, ev.MessageID)
		case KindAttach:
			var p AttachPayload
			_ = unmarshalJSONFast([]byte(ev.PayloadJSON), &p)
			mv := &MessageView{
				RoomID:            ev.RoomID,
				MessageID:         ev.MessageID,
				ParentMessageID:   ev.ParentMessageID,
				ParticipantID:     ev.ParticipantID,
				Visibility:        ev.Visibility,
				AttachmentAssetID: p.AssetID,
				AttachmentSHA256:  p.SHA256,
				AttachmentName:    p.Name,
				AttachmentMIME:    p.MIME,
				AttachmentSize:    p.Size,
				CreatedSeq:        ev.Seq,
				LastSeq:           ev.Seq,
				CreatedAt:         ev.CreatedAt,
			}
			byID[ev.MessageID] = mv
			order = append(order, ev.MessageID)
		case KindEdit:
			if mv, ok := byID[ev.MessageID]; ok && mv.DeletedAt == "" {
				var p TextPayload
				_ = unmarshalJSONFast([]byte(ev.PayloadJSON), &p)
				mv.Body = p.Body
				mv.EditedAt = ev.CreatedAt
				mv.LastSeq = ev.Seq
			}
		case KindDelete:
			if mv, ok := byID[ev.MessageID]; ok {
				mv.Body = ""
				mv.DeletedAt = ev.CreatedAt
				mv.LastSeq = ev.Seq
			}
		}
	}

	out := make([]MessageView, 0, len(order))
	for _, id := range order {
		if hidden[id] {
			continue
		}
		mv := byID[id]
		if delAt, ok := softDeletes[id]; ok && delAt != "" {
			mv.Body = ""
			mv.DeletedAt = delAt
		}
		out = append(out, *mv)
	}
	return out
}
