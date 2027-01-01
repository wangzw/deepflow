package store

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// collectIDs calls next n times and checks that each value is canonical UUID
// text of type T and that none was seen before.
func collectIDs[T ids.ID](t *testing.T, seen map[string]string, method string, n int, next func() T) {
	t.Helper()
	for range n {
		v := next()
		if _, err := ids.Parse[T](string(v)); err != nil {
			t.Fatalf("%s gave %q: %v", method, v, err)
		}
		if other, ok := seen[string(v)]; ok {
			t.Fatalf("%s gave %q, which %s gave before", method, v, other)
		}
		seen[string(v)] = method
	}
}

// TestIDsAreDistinctUUIDs checks that every method of IDs gives canonical UUID
// text of its type, distinct across calls and methods.
func TestIDsAreDistinctUUIDs(t *testing.T) {
	const n = 200
	var source IDs
	seen := map[string]string{}
	collectIDs(t, seen, "ItemID", n, source.ItemID)
	collectIDs(t, seen, "EventID", n, source.EventID)
	collectIDs(t, seen, "HoldID", n, source.HoldID)
	collectIDs(t, seen, "SubmissionID", n, source.SubmissionID)
	collectIDs(t, seen, "ApprovalID", n, source.ApprovalID)
	collectIDs(t, seen, "DecisionID", n, source.DecisionID)
	collectIDs(t, seen, "PendingID", n, source.PendingID)
	if len(seen) != 7*n {
		t.Errorf("got %d distinct identifiers, want %d", len(seen), 7*n)
	}
}
