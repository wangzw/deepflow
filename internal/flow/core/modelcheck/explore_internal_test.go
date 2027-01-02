package modelcheck

import (
	"hash/fnv"
	"testing"
)

// TestKeyHashIsFNV128a checks the hash the explorer keeps of a key against
// hash/fnv's New128a, for every length up to three words and a long key.
func TestKeyHashIsFNV128a(t *testing.T) {
	b := make([]byte, 1000)
	for i := range b {
		b[i] = byte(i*131 + i>>5)
	}
	for n := range 1001 {
		if n > 24 && n < 1000 {
			continue
		}
		h := fnv.New128a()
		h.Write(b[:n])
		var want [16]byte
		h.Sum(want[:0])
		if got := fnv128a(b[:n]); got != want {
			t.Errorf("%d bytes: hash %x, want %x", n, got, want)
		}
	}
}
