package store

import (
	"math"
	"testing"

	"github.com/wangzw/deepflow/internal/train"
)

// TestEntryIDText checks that entry ids are the decimal text of sequence
// numbers, round-trip through EntrySeqOf, and that any other text is
// refused.
func TestEntryIDText(t *testing.T) {
	for _, n := range []int64{1, 9, 10, 42, math.MaxInt64} {
		id := EntryIDOf(n)
		if got, ok := EntrySeqOf(id); !ok || got != n {
			t.Errorf("EntrySeqOf(EntryIDOf(%d) = %q) = %d, %v; want %d, true", n, id, got, ok, n)
		}
	}
	if id := EntryIDOf(42); id != "42" {
		t.Errorf("EntryIDOf(42) = %q, want \"42\"", id)
	}
	for _, n := range []int64{0, -1, math.MinInt64} {
		if id := EntryIDOf(n); id != "" {
			t.Errorf("EntryIDOf(%d) = %q, want the empty id", n, id)
		}
	}
	for _, id := range []train.EntryID{"", "0", "00", "01", "-1", "+1", " 1", "1 ", "1.0", "1e3", "x", "9223372036854775808"} {
		if n, ok := EntrySeqOf(id); ok {
			t.Errorf("EntrySeqOf(%q) = %d, true; want false", id, n)
		}
	}
}
