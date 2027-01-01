package reads

import (
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// itemID returns the item identifier with ordinal n; identifiers ascend with n.
func itemID(n int) ids.ItemID {
	return ids.ItemID(fmt.Sprintf("00000000-0000-7000-8000-%012d", n))
}

func itemIDs(ns ...int) []ids.ItemID {
	out := make([]ids.ItemID, len(ns))
	for i, n := range ns {
		out[i] = itemID(n)
	}
	return out
}

// TestCursorRoundTrip checks that a cursor given for a method resumes after
// its identifier and that an empty cursor asks for the first page.
func TestCursorRoundTrip(t *testing.T) {
	q, err := newPageRequest[ids.ItemID]("ListItems", encodeCursor("ListItems", itemID(7)), 10)
	if err != nil || q.after != itemID(7) || q.limit != 10 {
		t.Fatalf("item cursor = %+v, %v; want after %s, limit 10", q, err, itemID(7))
	}
	decision := ids.DecisionID(itemID(3))
	d, err := newPageRequest[ids.DecisionID]("Decisions", encodeCursor("Decisions", decision), 1)
	if err != nil || d.after != decision {
		t.Fatalf("decision cursor = %+v, %v; want after %s", d, err, decision)
	}
	first, err := newPageRequest[ids.ItemID]("ListItems", "", 1000)
	if err != nil || first.after != "" {
		t.Fatalf("first page = %+v, %v; want no identifier", first, err)
	}
}

// TestCursorRejectsForeign checks that a cursor another method gave, or one
// no method gave, is an invalid query.
func TestCursorRejectsForeign(t *testing.T) {
	raw := func(s string) string { return base64.RawURLEncoding.EncodeToString([]byte(s)) }
	cases := map[string]string{
		"another method's":    encodeCursor("Pendings", itemID(1)),
		"not base64":          "!not-a-cursor!",
		"without identifier":  raw("ListItems"),
		"identifier not UUID": raw("ListItems\nitem-1"),
		"identifier in upper": raw("ListItems\n00000000-0000-7000-8000-00000000000A"),
	}
	for name, cursor := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := newPageRequest[ids.ItemID]("ListItems", cursor, 10)
			if !errors.Is(err, ledger.ErrInvalidQuery) {
				t.Fatalf("error = %v, want one wrapping ErrInvalidQuery", err)
			}
		})
	}
}

// TestLimitRange checks that a limit from 1 to 1000 is accepted and any other
// is an invalid query.
func TestLimitRange(t *testing.T) {
	for _, limit := range []int{1, 1000} {
		if _, err := newPageRequest[ids.ItemID]("ListItems", "", limit); err != nil {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
	for _, limit := range []int{-1, 0, 1001} {
		if _, err := newPageRequest[ids.ItemID]("ListItems", "", limit); !errors.Is(err, ledger.ErrInvalidQuery) {
			t.Errorf("limit %d: error = %v, want one wrapping ErrInvalidQuery", limit, err)
		}
	}
}

// walk returns the pages of sorted at limit, following each Next.
func walk(t *testing.T, sorted []ids.ItemID, limit int) []page[ids.ItemID] {
	t.Helper()
	var pages []page[ids.ItemID]
	cursor := ""
	for range len(sorted) + 2 {
		q, err := newPageRequest[ids.ItemID]("ListItems", cursor, limit)
		if err != nil {
			t.Fatalf("cursor %q: %v", cursor, err)
		}
		p := q.slice(sorted)
		pages = append(pages, p)
		if p.Next == "" {
			return pages
		}
		cursor = p.Next
	}
	t.Fatalf("paging %d identifiers at limit %d does not end", len(sorted), limit)
	return nil
}

// TestPageSlicing checks that the pages of an ascending list concatenate to
// the list, each carrying its total, the last one with no Next.
func TestPageSlicing(t *testing.T) {
	for _, c := range []struct {
		sorted []ids.ItemID
		limit  int
		want   [][]ids.ItemID
	}{
		{itemIDs(1, 2, 3, 4, 5), 2, [][]ids.ItemID{itemIDs(1, 2), itemIDs(3, 4), itemIDs(5)}},
		{itemIDs(1, 2, 3, 4), 2, [][]ids.ItemID{itemIDs(1, 2), itemIDs(3, 4)}},
		{itemIDs(1, 2, 3), 1000, [][]ids.ItemID{itemIDs(1, 2, 3)}},
		{nil, 3, [][]ids.ItemID{nil}},
	} {
		pages := walk(t, c.sorted, c.limit)
		if len(pages) != len(c.want) {
			t.Fatalf("%v at limit %d: %d pages, want %d", c.sorted, c.limit, len(pages), len(c.want))
		}
		for i, p := range pages {
			if !slices.Equal(p.IDs, c.want[i]) || p.Total != len(c.sorted) {
				t.Errorf("%v at limit %d, page %d = %v total %d; want %v total %d",
					c.sorted, c.limit, i, p.IDs, p.Total, c.want[i], len(c.sorted))
			}
		}
	}
	q, err := newPageRequest[ids.ItemID]("ListItems", encodeCursor("ListItems", itemID(3)), 10)
	if err != nil {
		t.Fatal(err)
	}
	if p := q.slice(itemIDs(1, 2, 4, 5)); !slices.Equal(p.IDs, itemIDs(4, 5)) || p.Next != "" {
		t.Errorf("after an identifier no longer listed = %v next %q; want %v", p.IDs, p.Next, itemIDs(4, 5))
	}
}
