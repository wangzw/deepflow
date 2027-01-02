package querykinds_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

func TestEventKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.EventKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	a := func(n string) string { return recID(projectA, n) }
	b := func(n string) string { return recID(projectB, n) }
	all := []string{a("1"), a("2"), a("3"), a("4"), a("5"), a("6"), b("1"), b("2")}

	t.Run("list and paging", func(t *testing.T) {
		wantList(t, f.ctx, k, "", all)
		page, _ := list(f.ctx, k, "", "", 10)
		if len(page.Items) != len(all) || page.Items[2] != (querykind.Summary{ID: a("3"), Title: "landed", Time: at(5)}) {
			t.Errorf("summaries = %+v, want the third to be the landed event 3", page.Items)
		}
		wantPagesWalk(t, f.ctx, k, all)
	})

	t.Run("filters", func(t *testing.T) {
		wantList(t, f.ctx, k, `{"project": "`+string(projectB)+`"}`, []string{b("1"), b("2")})
		wantList(t, f.ctx, k, `{"kind": "landed"}`, []string{a("3")})
		wantList(t, f.ctx, k, `{"kind": ["yielded", "target-recovered"]}`, []string{a("5"), b("1"), b("2")})
		wantList(t, f.ctx, k, `{"kind": []}`, nil)
		wantList(t, f.ctx, k, `{"target": "release"}`, []string{a("5"), b("1")})
		wantList(t, f.ctx, k, `{"target": ["main"], "kind": "needs-judgement"}`, []string{a("2")})
		wantBadRequests(t, f.ctx, k, []string{`{"nope": 1}`, `{"kind": "flew"}`, `{"project": "x"}`, `{"target": 1}`})
	})

	t.Run("tenants", func(t *testing.T) {
		wantList(t, f.other, k, "", []string{recID(projectC, "1"), recID(projectC, "2")})
		wantNotFound(t, f.other, k, a("1"))
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a("1"))
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, "boarded", "kind")
		wantValue(t, m, 1, "seq")
		wantValue(t, m, timeText(at(1)), "at")
		wantValue(t, m, store.EntryIDOf(1), "entry", "id")
		wantValue(t, m, itemID(1), "entry", "unit")
		wantValue(t, m, approvalID(1), "entry", "approval")
		wantValue(t, m, "main", "entry", "target")
		wantValue(t, m, store.SegmentIDOf(1), "segment", "id")
		wantValue(t, m, commit('2'), "segment", "tip")
		if p, _ := m["payload"].(string); !strings.Contains(p, `"Branch"`) && !strings.Contains(p, `"branch"`) {
			t.Errorf("payload = %q, want the boarded payload as JSON text", p)
		}
		rec, err = k.Get(f.ctx, nil, a("4"))
		if err != nil {
			t.Fatalf("Get target-broken: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, nil, "entry")
		wantValue(t, m, nil, "segment")
		wantValue(t, m, "target-broken", "kind")
	})

	t.Run("not found", func(t *testing.T) {
		wantNotFound(t, f.ctx, k, a("7"), a("0"), a("01"), a("-1"), a("x"), string(projectA), b("3"), recID(projectC, "1"))
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("store down")
		broken := querykinds.EventKind(eventFailingReads{ReadRepository: f.store, err: fail})
		if _, err := broken.Get(f.ctx, nil, a("1")); !errors.Is(err, fail) || errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
	})
}

// eventFailingReads is a ReadRepository whose reads of events fail with err.
type eventFailingReads struct {
	store.ReadRepository
	err error
}

func (r eventFailingReads) Events(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) {
	return nil, r.err
}

func (r eventFailingReads) EventPage(context.Context, *gorm.DB, store.EventFilter, *store.Position, int) ([]train.Event, int, error) {
	return nil, 0, r.err
}

// TestEventTargetFilterBranchEvents checks that the target filter returns
// the events of the boarding entries of the target and the events that
// belong to the target branch, but no sandbox event, and that the total is
// the number of rows.
func TestEventTargetFilterBranchEvents(t *testing.T) {
	f := newFixture(t)
	err := f.store.Transact(f.ctx, func(ctx context.Context, tx *gorm.DB) error {
		_, err := f.store.AppendEvents(ctx, tx, projectA, []train.Event{
			{Kind: train.EventLandedContentGone, At: at(60), Payload: train.LandedContentGonePayload{Target: "main", OldTip: commit('2'), NewTip: commit('3')}},
			{Kind: train.EventLandedContentGone, At: at(61), Payload: train.LandedContentGonePayload{Target: "other", OldTip: commit('2'), NewTip: commit('3')}},
		})
		return err
	})
	if err != nil {
		t.Fatalf("AppendEvents: %v", err)
	}
	k := querykinds.EventKind(f.store)
	a := func(n string) string { return recID(projectA, n) }
	want := []string{a("1"), a("2"), a("3"), a("4"), a("7"), recID(projectB, "2")}
	wantList(t, f.ctx, k, `{"target": "main"}`, want)
	wantList(t, f.ctx, k, `{"target": "other"}`, []string{a("8")})
	wantList(t, f.ctx, k, `{"target": "release", "kind": "target-recovered"}`, nil)
}
