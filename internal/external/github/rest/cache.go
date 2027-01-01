package rest

import (
	"bytes"
	"sync"
)

// Budget of the conditional-read cache: a body over cacheEntryLimit bytes is
// not stored, and stored bodies total at most cacheTotalLimit bytes.
const (
	cacheEntryLimit = 1 << 20
	cacheTotalLimit = 16 << 20
)

// cache keeps the ETag and body of replies to conditional reads in memory,
// keyed by the full request URL, and evicts the least recently used entry
// first. It is safe for concurrent use.
type cache struct {
	mu         sync.Mutex
	entryLimit int
	totalLimit int
	total      int
	entries    map[string]*cacheEntry
	// ring is the sentinel of a circular list in order of use: ring.next is
	// the most recently used entry, ring.prev the least recently used.
	ring cacheEntry
}

type cacheEntry struct {
	key        string
	etag       string
	body       []byte
	prev, next *cacheEntry
}

func newCache(entryLimit, totalLimit int) *cache {
	c := &cache{entryLimit: entryLimit, totalLimit: totalLimit, entries: make(map[string]*cacheEntry)}
	c.ring.prev, c.ring.next = &c.ring, &c.ring
	return c
}

// lookup returns the ETag and a copy of the body stored for key, and marks the
// entry most recently used.
func (c *cache) lookup(key string) (etag string, body []byte, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return "", nil, false
	}
	e.unlink()
	c.pushFront(e)
	return e.etag, bytes.Clone(e.body), true
}

// store replaces the entry for key with etag and a copy of body, then evicts
// the least recently used entries until the stored bodies fit the total
// limit. A body over the entry limit is not stored and drops the earlier
// entry.
func (c *cache) store(key, etag string, body []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drop(key)
	if len(body) > c.entryLimit {
		return
	}
	e := &cacheEntry{key: key, etag: etag, body: bytes.Clone(body)}
	c.entries[key] = e
	c.pushFront(e)
	c.total += len(body)
	for c.total > c.totalLimit {
		c.drop(c.ring.prev.key)
	}
}

// remove drops the entry for key.
func (c *cache) remove(key string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drop(key)
}

func (c *cache) drop(key string) {
	e, ok := c.entries[key]
	if !ok {
		return
	}
	e.unlink()
	delete(c.entries, key)
	c.total -= len(e.body)
}

func (c *cache) pushFront(e *cacheEntry) {
	e.prev, e.next = &c.ring, c.ring.next
	c.ring.next.prev = e
	c.ring.next = e
}

func (e *cacheEntry) unlink() {
	e.prev.next, e.next.prev = e.next, e.prev
}
