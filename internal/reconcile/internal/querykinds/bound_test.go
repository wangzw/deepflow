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
	ID     string `json:"id"`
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

// TestBoundedListKeepsWithinBudget checks that boundList keeps the longest
// prefix whose encoding fits the budget, exactly at the boundary too, and
// reports the uncut length.
func TestBoundedListKeepsWithinBudget(t *testing.T) {
	list := make([]boundEntry, 200)
	for i := range list {
		list[i] = boundEntry{ID: fmt.Sprintf("item-%03d", i), Detail: strings.Repeat("é", i%50)}
	}
	kept, total, err := boundList(list, listBudget)
	if err != nil {
		t.Fatalf("boundList: %v", err)
	}
	if total != 200 || len(kept) == 0 || len(kept) >= 200 || !reflect.DeepEqual(kept, list[:len(kept)]) {
		t.Fatalf("boundList of 200 entries kept %d of total %d; want a proper prefix and total 200", len(kept), total)
	}
	if n := encodedLen(t, kept); n > listBudget {
		t.Errorf("the kept list encodes to %d bytes, over the budget %d", n, listBudget)
	}
	if n := encodedLen(t, list[:len(kept)+1]); n <= listBudget {
		t.Errorf("one more entry encodes to %d bytes, within the budget %d; the prefix is not the longest", n, listBudget)
	}

	whole := encodedLen(t, list[:5])
	cases := []struct {
		name     string
		list     []boundEntry
		budget   int
		wantKept int
	}{
		{"whole list at its exact size", list[:5], whole, 5},
		{"one byte short", list[:5], whole - 1, 4},
		{"first entry over the budget", list, 5, 0},
		{"empty list", nil, listBudget, 0},
	}
	for _, c := range cases {
		kept, total, err := boundList(c.list, c.budget)
		if err != nil || len(kept) != c.wantKept || total != len(c.list) {
			t.Errorf("%s: boundList kept %d of total %d, %v; want %d of %d", c.name, len(kept), total, err, c.wantKept, len(c.list))
		}
	}

	if _, _, err := boundList([]any{1, make(chan int)}, listBudget); err == nil {
		t.Error("boundList of an entry that cannot be encoded succeeded, want an error")
	}
}

// TestCutTextOnRuneBoundary checks that cutText keeps the longest prefix
// within the limit that ends on a UTF-8 boundary.
func TestCutTextOnRuneBoundary(t *testing.T) {
	cases := []struct {
		s     string
		limit int
		want  string
	}{
		{"héllo", 2, "h"},
		{"héllo", 3, "hé"},
		{"中文字", 4, "中"},
		{"中文字", 6, "中文"},
		{"😀x", 3, ""},
		{"short", 5, "short"},
		{"short", 100, "short"},
		{strings.Repeat("é", 300), entryTextLimit, strings.Repeat("é", 256)},
		{strings.Repeat("中", 200), entryTextLimit, strings.Repeat("中", 170)},
	}
	for _, c := range cases {
		if got := cutText(c.s, c.limit); got != c.want {
			t.Errorf("cutText(%q, %d) = %q, want %q", c.s, c.limit, got, c.want)
		}
	}

	mixed := "a中é😀b" + strings.Repeat("文x", 5)
	for limit := 0; limit <= len(mixed); limit++ {
		got := cutText(mixed, limit)
		if len(got) > limit || !strings.HasPrefix(mixed, got) || !utf8.ValidString(got) {
			t.Fatalf("cutText(%q, %d) = %q, want a valid prefix of at most %d bytes", mixed, limit, got, limit)
		}
		if _, size := utf8.DecodeRuneInString(mixed[len(got):]); len(got) < len(mixed) && len(got)+size <= limit {
			t.Fatalf("cutText(%q, %d) = %q, which leaves out a rune that fits", mixed, limit, got)
		}
	}
}
