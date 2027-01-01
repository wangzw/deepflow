package querykinds

import (
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

func TestFilterReads(t *testing.T) {
	f := map[string]any{
		"one":   "a",
		"many":  []any{"a", "b"},
		"kind":  []any{"task", "unit"},
		"flag":  true,
		"when":  "2027-01-01T08:00:00+08:00",
		"count": float64(7),
	}
	if v, err := idValue[ids.ItemID](f, "one"); err != nil || v != "a" {
		t.Errorf("idValue: %q, %v", v, err)
	}
	if v, err := idValue[ids.ItemID](f, "absent"); err != nil || v != "" {
		t.Errorf("idValue absent: %q, %v", v, err)
	}
	if v, err := idValues[ids.ItemID](f, "many"); err != nil || !slices.Equal(v, []ids.ItemID{"a", "b"}) {
		t.Errorf("idValues array: %q, %v", v, err)
	}
	if v, err := idValues[ids.ItemID](f, "one"); err != nil || !slices.Equal(v, []ids.ItemID{"a"}) {
		t.Errorf("idValues scalar: %q, %v", v, err)
	}
	if v, err := idValues[ids.ItemID](f, "absent"); err != nil || v != nil {
		t.Errorf("idValues absent: %q, %v", v, err)
	}
	if v, err := enumValues(f, "kind", ledger.ItemKind("").Values()); err != nil ||
		!slices.Equal(v, []ledger.ItemKind{ledger.ItemTask, ledger.ItemUnit}) {
		t.Errorf("enumValues: %q, %v", v, err)
	}
	if v, err := boolValue(f, "flag"); err != nil || v == nil || !*v {
		t.Errorf("boolValue: %v, %v", v, err)
	}
	if v, err := boolValue(f, "absent"); err != nil || v != nil {
		t.Errorf("boolValue absent: %v, %v", v, err)
	}
	if v, err := timeValue(f, "when"); err != nil || !v.Equal(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)) || v.Location() != time.UTC {
		t.Errorf("timeValue: %v, %v", v, err)
	}
	if v, err := timeValue(f, "absent"); err != nil || !v.IsZero() {
		t.Errorf("timeValue absent: %v, %v", v, err)
	}
	if v, ok, err := intValue(f, "count"); err != nil || !ok || v != 7 {
		t.Errorf("intValue: %d, %v, %v", v, ok, err)
	}
	if _, ok, err := intValue(f, "absent"); err != nil || ok {
		t.Errorf("intValue absent: %v, %v", ok, err)
	}

	bad := map[string]any{
		"text":  5.0,
		"list":  []any{"a", 1.0},
		"enum":  []any{"task", "epic"},
		"flag":  "yes",
		"when":  "yesterday",
		"count": "7",
		"frac":  1.5,
	}
	check := func(name string, err error) {
		t.Helper()
		if !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("%s: got %v, want ErrInvalidFilter", name, err)
		}
	}
	_, err := idValue[ids.ItemID](bad, "text")
	check("id of a number", err)
	_, err = idValues[ids.ItemID](bad, "list")
	check("list with a number", err)
	_, err = enumValues(bad, "enum", ledger.ItemKind("").Values())
	check("unknown enumerated value", err)
	_, err = boolValue(bad, "flag")
	check("text as boolean", err)
	_, err = timeValue(bad, "when")
	check("bad time", err)
	_, _, err = intValue(bad, "count")
	check("text as integer", err)
	_, _, err = intValue(bad, "frac")
	check("fraction as integer", err)
	if err != nil && !strings.Contains(err.Error(), "frac") {
		t.Errorf("error does not name the key: %v", err)
	}
}

func TestClampLimit(t *testing.T) {
	for in, want := range map[int]int{-3: 1, 0: 1, 1: 1, 50: 50, 1000: 1000, 1001: 1000, 5000: 1000} {
		if got := clampLimit(in); got != want {
			t.Errorf("clampLimit(%d) = %d, want %d", in, got, want)
		}
	}
}

func numKey(n int) []string { return []string{strconv.Itoa(n)} }

func numAfter(n int, key []string) bool {
	last, _ := strconv.Atoi(key[0])
	return n > last
}

func TestWindowProperty(t *testing.T) {
	rng := rand.New(rand.NewSource(20270101))
	for round := range 200 {
		all := make([]int, rng.Intn(60))
		next := 0
		for i := range all {
			next += 1 + rng.Intn(5)
			all[i] = next
		}
		limit := 1 + rng.Intn(25)
		var seen []int
		cursor := ""
		for pages := 0; ; pages++ {
			if pages > len(all)+1 {
				t.Fatalf("round %d: paging does not end", round)
			}
			page, total, nextCursor, err := window("ledger.item", all, 1, cursor, limit, numKey, numAfter)
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			if total != len(all) {
				t.Fatalf("round %d: total %d, want %d", round, total, len(all))
			}
			if len(page) > limit {
				t.Fatalf("round %d: page of %d over limit %d", round, len(page), limit)
			}
			seen = append(seen, page...)
			if nextCursor == "" {
				break
			}
			if len(page) == 0 {
				t.Fatalf("round %d: empty page with a cursor", round)
			}
			cursor = nextCursor
		}
		if !slices.Equal(seen, all) {
			t.Fatalf("round %d: visited %v, want %v", round, seen, all)
		}
	}
}

func TestWindowEdges(t *testing.T) {
	all := []int{2, 4, 6}
	page, total, next, err := window("ledger.item", all, 1, "", 3, numKey, numAfter)
	if err != nil || len(page) != 3 || total != 3 || next != "" {
		t.Errorf("exact fit: %v, %d, %q, %v", page, total, next, err)
	}
	page, _, next, err = window("ledger.item", all, 1, encodeCursor("ledger.item", "3"), 5, numKey, numAfter)
	if err != nil || !slices.Equal(page, []int{4, 6}) || next != "" {
		t.Errorf("after a missing key: %v, %q, %v", page, next, err)
	}
	_, _, _, err = window("ledger.item", all, 1, encodeCursor("ledger.event", "3"), 5, numKey, numAfter)
	if !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("foreign cursor: %v", err)
	}
	page, total, next, err = window("ledger.item", []int(nil), 1, "", 5, numKey, numAfter)
	if err != nil || len(page) != 0 || total != 0 || next != "" {
		t.Errorf("empty: %v, %d, %q, %v", page, total, next, err)
	}
}

func TestErrorMapping(t *testing.T) {
	invalid := fmt.Errorf("reads: limit: %w", ledger.ErrInvalidQuery)
	if err := readError(invalid); !errors.Is(err, querykind.ErrInvalidFilter) || !errors.Is(err, ledger.ErrInvalidQuery) {
		t.Errorf("invalid query: %v", err)
	}
	other := errors.New("database is closed")
	if err := readError(other); !errors.Is(err, other) || errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("other error changed: %v", err)
	}
	if err := readError(nil); err != nil {
		t.Errorf("nil: %v", err)
	}
	missing := fmt.Errorf("items: %w", &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "x"})
	if err := getError(missing); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("not found: %v", err)
	}
	if err := getError(other); !errors.Is(err, other) || errors.Is(err, querykind.ErrInvalidFilter) || errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("get passes other errors through: %v", err)
	}
	if err := getError(invalid); !errors.Is(err, querykind.ErrInvalidFilter) {
		t.Errorf("get invalid query: %v", err)
	}
}
