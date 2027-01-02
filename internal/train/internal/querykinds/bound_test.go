package querykinds

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"unicode/utf8"
)

type boundEntry struct {
	Name   string `json:"name"`
	Detail string `json:"detail,omitempty"`
}

func encodedLen(t *testing.T, v any) int {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return len(b)
}

// TestBoundList checks that boundList keeps the longest prefix whose
// encoding fits the budget, exactly at the boundary too, never nil, with the
// uncut length as the total, and that cutText cuts text to a limit on a
// UTF-8 boundary.
func TestBoundList(t *testing.T) {
	list := make([]boundEntry, 200)
	for i := range list {
		list[i] = boundEntry{Name: fmt.Sprintf("check-%03d", i), Detail: strings.Repeat("é", i%50)}
	}
	kept, total, err := boundList(list, listBudget)
	if err != nil || total != 200 || len(kept) == 0 || len(kept) >= 200 || !reflect.DeepEqual(kept, list[:len(kept)]) {
		t.Errorf("boundList of 200 entries kept %d of total %d, %v; want a proper prefix and total 200", len(kept), total, err)
	}
	if n := encodedLen(t, kept); n > listBudget {
		t.Errorf("the kept list encodes to %d bytes, over the budget %d", n, listBudget)
	}
	if n := encodedLen(t, list[:len(kept)+1]); n <= listBudget {
		t.Errorf("one more entry encodes to %d bytes, within the budget %d; the prefix is not the longest", n, listBudget)
	}

	whole := encodedLen(t, list[:5])
	for _, c := range []struct {
		name     string
		list     []boundEntry
		budget   int
		wantKept int
	}{
		{"whole list at its exact size", list[:5], whole, 5},
		{"one byte short", list[:5], whole - 1, 4},
		{"first entry over the budget", list, 5, 0},
		{"nil list", nil, listBudget, 0},
	} {
		kept, total, err := boundList(c.list, c.budget)
		if err != nil || kept == nil || len(kept) != c.wantKept || total != len(c.list) {
			t.Errorf("%s: boundList kept %#v of total %d, %v; want %d entries, not nil, of %d", c.name, kept, total, err, c.wantKept, len(c.list))
		}
		if b, _ := json.Marshal(kept); b[0] != '[' {
			t.Errorf("%s: the kept list encodes as %s, want a JSON array", c.name, b)
		}
	}
	if _, _, err := boundList([]any{1, make(chan int)}, listBudget); err == nil {
		t.Error("boundList of an entry that cannot be encoded succeeded, want an error")
	}

	for _, c := range []struct {
		s     string
		limit int
		want  string
	}{
		{"héllo", 2, "h"},
		{"héllo", 3, "hé"},
		{"héllo", 6, "héllo"},
		{"héllo", 100, "héllo"},
		{"𝄞x", 3, ""},
		{"𝄞x", 4, "𝄞"},
		{"abc", 0, ""},
		{"", 5, ""},
	} {
		got := cutText(c.s, c.limit)
		if got != c.want || !utf8.ValidString(got) {
			t.Errorf("cutText(%q, %d) = %q, want %q", c.s, c.limit, got, c.want)
		}
	}
	long := strings.Repeat("é", entryTextLimit)
	if got := cutText(long, entryTextLimit); len(got) != entryTextLimit || !strings.HasPrefix(long, got) {
		t.Errorf("cutText of %d bytes to %d kept %d bytes, want exactly the limit", len(long), entryTextLimit, len(got))
	}
}
