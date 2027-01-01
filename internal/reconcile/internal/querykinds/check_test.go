package querykinds

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

// kindList lists k for the tenant in ctx, in a read-only transaction as
// intake runs a kind.
func (f *fixture) kindList(ctx context.Context, k querykind.Kind, filter map[string]any, cursor string, limit int) (querykind.Page, error) {
	var page querykind.Page
	err := f.read(ctx, func(tx *gorm.DB) error {
		var err error
		page, err = k.List(ctx, tx, querykind.ListRequest{Filter: filter, Cursor: cursor, Limit: limit})
		return err
	})
	return page, err
}

// kindGet gets the record id of k for the tenant in ctx.
func (f *fixture) kindGet(ctx context.Context, k querykind.Kind, id string) (querykind.Record, error) {
	var rec querykind.Record
	err := f.read(ctx, func(tx *gorm.DB) error {
		var err error
		rec, err = k.Get(ctx, tx, id)
		return err
	})
	return rec, err
}

// wantJSON fails the test when got and want do not encode to the same JSON.
func wantJSON(t *testing.T, what string, got, want any) {
	t.Helper()
	g, err := json.Marshal(got)
	if err != nil {
		t.Fatalf("encoding %s: %v", what, err)
	}
	w, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("encoding the wanted %s: %v", what, err)
	}
	if string(g) != string(w) {
		t.Errorf("%s = %s\nwant %s", what, g, w)
	}
}

// wantDeclaredKeys fails the test when the keys of rec are not exactly the
// field names that k declares.
func wantDeclaredKeys(t *testing.T, k querykind.Kind, rec querykind.Record) {
	t.Helper()
	var declared, got []string
	for _, fd := range k.Descriptor().Fields {
		declared = append(declared, fd.Name)
	}
	for key := range rec {
		got = append(got, key)
	}
	slices.Sort(declared)
	slices.Sort(got)
	if !slices.Equal(got, declared) {
		t.Errorf("%s record has keys %v, want exactly %v", k.Descriptor().Name, got, declared)
	}
}

// checkSummary is the summary the check kind lists for status and checked.
func checkSummary(status string, checked time.Time) querykind.Summary {
	return querykind.Summary{ID: "check", Title: "check", Status: status, Time: checked}
}

// TestCheckKindBeforeAndAfterFirstCheck checks that the check record exists
// with empty values before anything is written and follows the alive instant,
// the check time and the last position as they are written.
func TestCheckKindBeforeAndAfterFirstCheck(t *testing.T) {
	f := newFixture(t)
	k := checkKind{}
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	want := func(t *testing.T, summary querykind.Summary, record querykind.Record) {
		t.Helper()
		page, err := f.kindList(f.ctx, k, nil, "", 50)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		if page.Total != 1 || page.Next != "" || len(page.Items) != 1 || page.Items[0] != summary {
			t.Errorf("List = %+v, want only %+v", page, summary)
		}
		rec, err := f.kindGet(f.ctx, k, "check")
		if err != nil {
			t.Fatalf("Get(check): %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		wantJSON(t, "Get(check)", rec, record)
	}

	t.Run("nothing written", func(t *testing.T) {
		want(t, checkSummary("never_checked", time.Time{}),
			querykind.Record{"checked_at": nil, "alive_at": nil, "last_position": 0})
	})
	t.Run("alive before the first check", func(t *testing.T) {
		f.recordAlive(t, f.ctx, at(1), nil)
		want(t, checkSummary("never_checked", time.Time{}),
			querykind.Record{"checked_at": nil, "alive_at": timeText(at(1)), "last_position": 0})
	})
	t.Run("first check", func(t *testing.T) {
		credA := mustKey(t)(reconcile.CredentialKey("a"))
		f.saveCheck(t, f.ctx, store.CheckResult{At: at(2), Found: []reconcile.Anomaly{finding(credA, projectID(1), 1, 1)}})
		want(t, checkSummary("checked", at(2)),
			querykind.Record{"checked_at": timeText(at(2)), "alive_at": timeText(at(1)), "last_position": 1})
	})
	t.Run("second check clears", func(t *testing.T) {
		f.saveCheck(t, f.ctx, store.CheckResult{At: at(3)})
		want(t, checkSummary("checked", at(3)),
			querykind.Record{"checked_at": timeText(at(3)), "alive_at": timeText(at(1)), "last_position": 2})
	})
}

// TestCheckKindUnknownID checks that any id but check is not found and that
// List refuses a filter key or a cursor, before and after the first check.
func TestCheckKindUnknownID(t *testing.T) {
	f := newFixture(t)
	k := checkKind{}
	refuse := func(t *testing.T) {
		t.Helper()
		for _, id := range []string{"", "Check", "check ", "checks", "1", "check:1"} {
			if rec, err := f.kindGet(f.ctx, k, id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get(%q) = %v, %v; want ErrNotFound", id, rec, err)
			}
		}
		for _, cursor := range []string{"x", encodeCursor(checkKindName), encodeCursor(checkKindName, "check")} {
			if page, err := f.kindList(f.ctx, k, nil, cursor, 50); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("List with cursor %q = %+v, %v; want ErrInvalidFilter", cursor, page, err)
			}
		}
		if page, err := f.kindList(f.ctx, k, map[string]any{"project": string(projectID(1))}, "", 50); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List with a filter = %+v, %v; want ErrInvalidFilter", page, err)
		}
	}
	t.Run("before", refuse)
	f.saveCheck(t, f.ctx, store.CheckResult{At: at(2)})
	t.Run("after", refuse)
}
