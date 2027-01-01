package rest

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
)

const cacheURL = "https://api.github.com/repos/o/r/git/ref/heads/main"

func TestCacheStoreAndLookup(t *testing.T) {
	c := newCache(cacheEntryLimit, cacheTotalLimit)
	if _, _, ok := c.lookup(cacheURL); ok {
		t.Fatal("lookup in an empty cache found an entry")
	}
	body := []byte(`{"sha":"abc"}`)
	c.store(cacheURL, `"etag-1"`, body)
	etag, got, ok := c.lookup(cacheURL)
	if !ok || etag != `"etag-1"` || !bytes.Equal(got, body) {
		t.Fatalf("lookup = %q, %q, %v; want the stored entry", etag, got, ok)
	}
	if _, _, ok := c.lookup(cacheURL + "?page=2"); ok {
		t.Error("lookup with another query found the entry of the bare URL")
	}

	body[0] = 'X'
	got[1] = 'X'
	if _, again, _ := c.lookup(cacheURL); !bytes.Equal(again, []byte(`{"sha":"abc"}`)) {
		t.Errorf("stored body changed with the caller's slices: %q", again)
	}

	c.store(cacheURL+"/empty", `"etag-2"`, nil)
	if etag, got, ok := c.lookup(cacheURL + "/empty"); !ok || etag != `"etag-2"` || len(got) != 0 {
		t.Errorf("lookup of an empty body = %q, %q, %v", etag, got, ok)
	}
}

func TestCacheEvictsLeastRecentlyUsed(t *testing.T) {
	t.Run("order of use", func(t *testing.T) {
		c := newCache(10, 30)
		for _, k := range []string{"a", "b", "c"} {
			c.store(k, k, make([]byte, 10))
		}
		c.lookup("a")
		c.store("d", "d", make([]byte, 10))
		assertCached(t, c, []string{"a", "c", "d"}, []string{"b"})
		c.store("e", "e", make([]byte, 10))
		assertCached(t, c, []string{"a", "d", "e"}, []string{"b", "c"})
	})
	t.Run("until the bodies fit", func(t *testing.T) {
		c := newCache(10, 20)
		c.store("a", "a", make([]byte, 5))
		c.store("b", "b", make([]byte, 5))
		c.store("c", "c", make([]byte, 10))
		c.store("d", "d", make([]byte, 6))
		assertCached(t, c, []string{"c", "d"}, []string{"a", "b"})
		if c.total != 16 {
			t.Errorf("total = %d, want 16", c.total)
		}
	})
	t.Run("production budget", func(t *testing.T) {
		c := newCache(cacheEntryLimit, cacheTotalLimit)
		var keys []string
		for i := range 16 {
			keys = append(keys, fmt.Sprintf("k%d", i))
			c.store(keys[i], "e", make([]byte, 1<<20))
		}
		assertCached(t, c, keys, nil)
		c.store("k16", "e", make([]byte, 1<<20))
		assertCached(t, c, append(keys[1:], "k16"), []string{"k0"})
	})
}

func TestCacheSkipsLargeBodies(t *testing.T) {
	c := newCache(cacheEntryLimit, cacheTotalLimit)
	c.store("limit", "e", make([]byte, 1<<20))
	c.store("large", "e", make([]byte, 1<<20+1))
	assertCached(t, c, []string{"limit"}, []string{"large"})

	c.store("limit", "e2", make([]byte, 1<<20+1))
	assertCached(t, c, nil, []string{"limit", "large"})
	if c.total != 0 {
		t.Errorf("total = %d after the only entry was replaced by a large body, want 0", c.total)
	}
}

func TestCacheReplaceAndRemove(t *testing.T) {
	c := newCache(10, 10)
	c.store("k", `"v1"`, []byte("0123456789"))
	c.store("k", `"v2"`, []byte("abcdefghij"))
	etag, body, ok := c.lookup("k")
	if !ok || etag != `"v2"` || string(body) != "abcdefghij" {
		t.Fatalf("lookup after replace = %q, %q, %v; want the second entry", etag, body, ok)
	}
	if c.total != 10 {
		t.Errorf("total = %d after replace, want 10", c.total)
	}

	c.remove("k")
	c.remove("missing")
	assertCached(t, c, nil, []string{"k"})
	if c.total != 0 {
		t.Errorf("total = %d after remove, want 0", c.total)
	}
}

func TestCacheConcurrentUse(t *testing.T) {
	c := newCache(64, 512)
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for i := range 500 {
				key := fmt.Sprintf("k%d", (g+i)%40)
				switch i % 4 {
				case 0, 1:
					c.store(key, key, bytes.Repeat([]byte{byte(i)}, i%70))
				case 2:
					if etag, _, ok := c.lookup(key); ok && etag != key {
						t.Errorf("lookup(%q) returned the ETag %q", key, etag)
					}
				case 3:
					c.remove(key)
				}
			}
		})
	}
	wg.Wait()

	n, sum := 0, 0
	for e := c.ring.next; e != &c.ring; e = e.next {
		if e.next.prev != e || c.entries[e.key] != e {
			t.Fatalf("entry %q is not linked consistently", e.key)
		}
		n++
		sum += len(e.body)
	}
	if n != len(c.entries) || sum != c.total || c.total > 512 {
		t.Errorf("list holds %d entries of %d bytes; map %d entries, total %d, limit 512", n, sum, len(c.entries), c.total)
	}
}

// assertCached checks which keys hold an entry without changing the order of
// use.
func assertCached(t *testing.T, c *cache, present, absent []string) {
	t.Helper()
	for _, k := range present {
		if _, ok := c.entries[k]; !ok {
			t.Errorf("%q is not cached", k)
		}
	}
	for _, k := range absent {
		if _, ok := c.entries[k]; ok {
			t.Errorf("%q is still cached", k)
		}
	}
}
