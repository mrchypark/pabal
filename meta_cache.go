package pabal

import (
	"sync"
)

const maxMetaCacheEntries = 4096

type memberCacheKey struct {
	workspaceID  string
	roomID       string
	principalRef string
}

type memberCacheEntry struct {
	room       Room
	part       Participant
	roomVer    uint64
	watchEpoch uint64
}

type guestCacheKey struct {
	roomID    string
	tokenHash string
}

type guestCacheEntry struct {
	room       Room
	part       Participant
	roomVer    uint64
	watchEpoch uint64
}

// authMetaCache caches room + participant lookups for hot HTTP/SSE reads.
// Entries are validated against both local Store.RoomVersion(roomID) and
// cross-pod Server.watchEpoch so any local or remote write invalidates immediately.
type authMetaCache struct {
	mu      sync.RWMutex
	members map[memberCacheKey]memberCacheEntry
	guests  map[guestCacheKey]guestCacheEntry
}

func newAuthMetaCache() *authMetaCache {
	return &authMetaCache{
		members: make(map[memberCacheKey]memberCacheEntry, 128),
		guests:  make(map[guestCacheKey]guestCacheEntry, 64),
	}
}

func (c *authMetaCache) getMember(wsID, roomID, principalRef string, roomVer, watchEpoch uint64) (Room, Participant, bool) {
	if c == nil {
		return Room{}, Participant{}, false
	}
	k := memberCacheKey{workspaceID: wsID, roomID: roomID, principalRef: principalRef}
	c.mu.RLock()
	e, ok := c.members[k]
	c.mu.RUnlock()
	if !ok || e.roomVer != roomVer || e.watchEpoch != watchEpoch {
		return Room{}, Participant{}, false
	}
	return e.room, e.part, true
}

func (c *authMetaCache) putMember(wsID, roomID, principalRef string, room Room, part Participant, roomVer, watchEpoch uint64) {
	if c == nil {
		return
	}
	k := memberCacheKey{workspaceID: wsID, roomID: roomID, principalRef: principalRef}
	c.mu.Lock()
	if len(c.members) >= maxMetaCacheEntries {
		clear(c.members)
	}
	c.members[k] = memberCacheEntry{
		room:       room,
		part:       part,
		roomVer:    roomVer,
		watchEpoch: watchEpoch,
	}
	c.mu.Unlock()
}

func (c *authMetaCache) getGuest(roomID, tokenHash string, roomVer, watchEpoch uint64) (Room, Participant, bool) {
	if c == nil {
		return Room{}, Participant{}, false
	}
	k := guestCacheKey{roomID: roomID, tokenHash: tokenHash}
	c.mu.RLock()
	e, ok := c.guests[k]
	c.mu.RUnlock()
	if !ok || e.roomVer != roomVer || e.watchEpoch != watchEpoch {
		return Room{}, Participant{}, false
	}
	return e.room, e.part, true
}

func (c *authMetaCache) putGuest(roomID, tokenHash string, room Room, part Participant, roomVer, watchEpoch uint64) {
	if c == nil {
		return
	}
	k := guestCacheKey{roomID: roomID, tokenHash: tokenHash}
	c.mu.Lock()
	if len(c.guests) >= maxMetaCacheEntries {
		clear(c.guests)
	}
	c.guests[k] = guestCacheEntry{
		room:       room,
		part:       part,
		roomVer:    roomVer,
		watchEpoch: watchEpoch,
	}
	c.mu.Unlock()
}
