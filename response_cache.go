package pabal

import (
	"container/list"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

const defaultResponseCacheBytes int64 = 16 << 20 // 16 MiB

type eventsCacheKey struct {
	roomID       string
	lastSeq      int64
	evictedSeq   int64
	roomVersion  uint64
	watchEpoch   uint64
	afterSeq     int64
	limit        int
	view         string
	format       string
	maxBodyBytes int
	sharedOnly   bool
	viewerPartID string
}

// etag returns an RFC 9110 weak ETag valid across content-coding representations.
func (k eventsCacheKey) etag() string {
	sharedFlag := byte('0')
	if k.sharedOnly {
		sharedFlag = '1'
	}
	return fmt.Sprintf(`W/"%s-%d-%d-%d-%d-%d-%d-%s-%s-%d-%c-%s"`,
		k.roomID, k.lastSeq, k.evictedSeq, k.roomVersion, k.watchEpoch,
		k.afterSeq, k.limit, k.view, k.format, k.maxBodyBytes, sharedFlag, k.viewerPartID)
}

// etagMatches implements RFC 9110 §13.1.2 weak comparison for If-None-Match.
func etagMatches(ifNoneMatch, etag string) bool {
	if ifNoneMatch == "" || etag == "" {
		return false
	}
	if ifNoneMatch == etag {
		return true
	}
	target := strings.TrimPrefix(etag, "W/")
	for len(ifNoneMatch) > 0 {
		var tok string
		if idx := strings.IndexByte(ifNoneMatch, ','); idx >= 0 {
			tok = ifNoneMatch[:idx]
			ifNoneMatch = ifNoneMatch[idx+1:]
		} else {
			tok = ifNoneMatch
			ifNoneMatch = ""
		}
		tok = strings.TrimSpace(tok)
		if tok == "*" {
			return true
		}
		if strings.TrimPrefix(tok, "W/") == target {
			return true
		}
	}
	return false
}

func ifNoneMatchMatches(r *http.Request, etag string) bool {
	if r == nil || etag == "" {
		return false
	}
	for _, v := range r.Header.Values("If-None-Match") {
		if etagMatches(v, etag) {
			return true
		}
	}
	return false
}

type cachedEventsEntry struct {
	key        eventsCacheKey
	etag       string
	rawJSON    []byte
	rawLenStr  string
	zstdJSON   []byte
	zstdLenStr string

	mu         sync.Mutex
	gzipJSON   []byte
	gzipLenStr string
	size       int64
	elem       *list.Element
}

func (e *cachedEventsEntry) getOrBuildGzip(owner *eventsResponseCache) ([]byte, string, error) {
	e.mu.Lock()
	if e.gzipJSON != nil {
		gz, gzLen := e.gzipJSON, e.gzipLenStr
		e.mu.Unlock()
		return gz, gzLen, nil
	}
	e.mu.Unlock()

	gz, err := compressGzipFast(e.rawJSON)
	if err != nil {
		return nil, "", err
	}
	gzLen := strconv.Itoa(len(gz))

	e.mu.Lock()
	if e.gzipJSON != nil {
		existing, existingLen := e.gzipJSON, e.gzipLenStr
		e.mu.Unlock()
		return existing, existingLen, nil
	}
	e.gzipJSON = gz
	e.gzipLenStr = gzLen
	e.mu.Unlock()

	if owner != nil {
		owner.accountExtraBytes(e, int64(len(gz)))
	}
	return gz, gzLen, nil
}

func (e *cachedEventsEntry) writeTo(w http.ResponseWriter, r *http.Request, owner *eventsResponseCache) {
	hdr := w.Header()
	hdr.Set("ETag", e.etag)
	hdr.Set("Cache-Control", "private, no-cache")
	addVaryHeader(hdr, "Accept-Encoding")

	if ifNoneMatchMatches(r, e.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}

	hdr.Set("Content-Type", "application/json")
	enc := negotiateEncoding(r)
	if len(e.rawJSON) >= minCompressBytes {
		switch enc {
		case "zstd":
			if len(e.zstdJSON) > 0 {
				hdr.Set("Content-Encoding", "zstd")
				hdr.Set("Content-Length", e.zstdLenStr)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(e.zstdJSON)
				return
			}
		case "gzip":
			if gz, gzLen, err := e.getOrBuildGzip(owner); err == nil {
				hdr.Set("Content-Encoding", "gzip")
				hdr.Set("Content-Length", gzLen)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(gz)
				return
			}
		}
	}
	hdr.Set("Content-Length", e.rawLenStr)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(e.rawJSON)
}

// eventsResponseCache caches pre-serialized and pre-compressed GET /events
// responses keyed by exact room state with O(1) container/list FIFO eviction.
type eventsResponseCache struct {
	mu       sync.RWMutex
	entries  map[eventsCacheKey]*cachedEventsEntry
	order    *list.List
	curBytes int64
	maxBytes int64
}

func newEventsResponseCache(maxBytes int64) *eventsResponseCache {
	if maxBytes <= 0 {
		maxBytes = defaultResponseCacheBytes
	}
	return &eventsResponseCache{
		entries:  make(map[eventsCacheKey]*cachedEventsEntry),
		order:    list.New(),
		maxBytes: maxBytes,
	}
}

func (c *eventsResponseCache) get(k eventsCacheKey) (*cachedEventsEntry, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	e, ok := c.entries[k]
	c.mu.RUnlock()
	return e, ok
}

func (c *eventsResponseCache) put(k eventsCacheKey, rawJSON []byte, storeInCache bool) *cachedEventsEntry {
	var zstdBytes []byte
	var zstdLenStr string
	if len(rawJSON) >= minCompressBytes {
		zstdBytes = compressZstdFast(rawJSON)
		zstdLenStr = strconv.Itoa(len(zstdBytes))
	}
	entry := &cachedEventsEntry{
		key:        k,
		etag:       k.etag(),
		rawJSON:    rawJSON,
		rawLenStr:  strconv.Itoa(len(rawJSON)),
		zstdJSON:   zstdBytes,
		zstdLenStr: zstdLenStr,
		size:       int64(len(rawJSON) + len(zstdBytes) + 128),
	}
	if !storeInCache || c == nil || entry.size > c.maxBytes {
		return entry
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if old, exists := c.entries[k]; exists {
		c.curBytes -= old.size
		if old.elem != nil {
			c.order.Remove(old.elem)
		}
	}
	entry.elem = c.order.PushBack(entry)
	c.entries[k] = entry
	c.curBytes += entry.size
	c.evictLocked(k)
	return entry
}

func (c *eventsResponseCache) accountExtraBytes(target *cachedEventsEntry, delta int64) {
	if c == nil || target == nil || delta <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if cur, ok := c.entries[target.key]; ok && cur == target {
		cur.size += delta
		c.curBytes += delta
		c.evictLocked(target.key)
	}
}

func (c *eventsResponseCache) evictLocked(keep eventsCacheKey) {
	for c.curBytes > c.maxBytes && c.order.Len() > 0 {
		front := c.order.Front()
		ev := front.Value.(*cachedEventsEntry)
		if ev.key == keep && c.order.Len() == 1 {
			break
		}
		c.order.Remove(front)
		ev.elem = nil
		if cur, ok := c.entries[ev.key]; ok && cur == ev {
			delete(c.entries, ev.key)
			c.curBytes -= ev.size
		}
	}
}

// isCacheableEventsQuery prevents cache thrashing from arbitrary max_body_bytes sweeps.
func isCacheableEventsQuery(maxBodyBytes int) bool {
	switch maxBodyBytes {
	case 0, 64, 128, 256, 512, 1024:
		return true
	default:
		return false
	}
}

// truncateUTF8Bytes returns the longest valid UTF-8 prefix of s with byte length <= maxBytes.
func truncateUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	i := maxBytes
	for i > 0 && !utf8.RuneStart(s[i]) {
		i--
	}
	return s[:i]
}

// applyBodyPreview truncates large message bodies to maxBodyBytes in place,
// recording BodyBytes and BodyTruncated so clients can fetch full text on demand.
func applyBodyPreview(msgs []MessageView, maxBodyBytes int) {
	if maxBodyBytes <= 0 {
		return
	}
	for i := range msgs {
		if len(msgs[i].Body) > maxBodyBytes {
			msgs[i].BodyBytes = len(msgs[i].Body)
			msgs[i].Body = truncateUTF8Bytes(msgs[i].Body, maxBodyBytes)
			msgs[i].BodyTruncated = true
		}
	}
}

type compactParticipant struct {
	ID   string          `json:"i"`
	Name string          `json:"n,omitempty"`
	Kind ParticipantKind `json:"k,omitempty"`
}

type compactMessage struct {
	ID         string          `json:"i"`
	ParentID   string          `json:"p,omitempty"`
	AuthorIdx  int             `json:"a"`
	Body       string          `json:"b,omitempty"`
	BodyBytes  int             `json:"bb,omitempty"`
	Truncated  bool            `json:"tr,omitempty"`
	AttachID   string          `json:"ai,omitempty"`
	AttachName string          `json:"an,omitempty"`
	AttachMIME string          `json:"am,omitempty"`
	AttachSize int64           `json:"as,omitempty"`
	Reactions  []ReactionCount `json:"r,omitempty"`
	Pinned     bool            `json:"pn,omitempty"`
	ReadCount  int             `json:"rc,omitempty"`
	EditedAt   string          `json:"e,omitempty"`
	DeletedAt  string          `json:"d,omitempty"`
	Seq        int64           `json:"s"`
	CreatedAt  string          `json:"t"`
}

type compactEventsPayload struct {
	RoomID       string               `json:"r"`
	RoomTitle    string               `json:"rt"`
	LastSeq      int64                `json:"ls"`
	ViewerPartID string               `json:"v"`
	Participants []compactParticipant `json:"ps"`
	Messages     []compactMessage     `json:"ms"`
}

// buildCompactPayload interns participant metadata and strips repeated keys/room_id.
func buildCompactPayload(rm Room, viewerPartID string, maxSeq int64, msgs []MessageView) compactEventsPayload {
	pIdx := make(map[string]int, 16)
	parts := make([]compactParticipant, 0, 16)
	cMsgs := make([]compactMessage, len(msgs))
	for i := range msgs {
		m := &msgs[i]
		idx, ok := pIdx[m.ParticipantID]
		if !ok {
			idx = len(parts)
			pIdx[m.ParticipantID] = idx
			parts = append(parts, compactParticipant{
				ID:   m.ParticipantID,
				Name: m.ParticipantName,
				Kind: m.ParticipantKind,
			})
		}
		cMsgs[i] = compactMessage{
			ID:         m.MessageID,
			ParentID:   m.ParentMessageID,
			AuthorIdx:  idx,
			Body:       m.Body,
			BodyBytes:  m.BodyBytes,
			Truncated:  m.BodyTruncated,
			AttachID:   m.AttachmentAssetID,
			AttachName: m.AttachmentName,
			AttachMIME: m.AttachmentMIME,
			AttachSize: m.AttachmentSize,
			Reactions:  m.Reactions,
			Pinned:     m.Pinned,
			ReadCount:  m.ReadByCount,
			EditedAt:   m.EditedAt,
			DeletedAt:  m.DeletedAt,
			Seq:        m.LastSeq,
			CreatedAt:  m.CreatedAt,
		}
	}
	return compactEventsPayload{
		RoomID:       rm.ID,
		RoomTitle:    rm.Title,
		LastSeq:      maxSeq,
		ViewerPartID: viewerPartID,
		Participants: parts,
		Messages:     cMsgs,
	}
}
