package querykinds_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

func TestPeriodKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.PeriodKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	a1, a2, a3, b1 := recID(projectA, "1"), recID(projectA, "2"), recID(projectA, "3"), recID(projectB, "1")
	all := []string{a1, a2, a3, b1}

	t.Run("list and paging", func(t *testing.T) {
		wantList(t, f.ctx, k, "", all)
		page, _ := list(f.ctx, k, "", "", 10)
		want := []querykind.Summary{
			{ID: a1, Title: "main", Status: "full", Time: at(10)},
			{ID: a2, Title: "", Status: "paused", Time: at(50)},
			{ID: a3, Title: "release", Status: "broken", Time: at(25)},
			{ID: b1, Title: "main", Status: "broken", Time: at(1)},
		}
		if !slices.Equal(page.Items, want) {
			t.Errorf("summaries = %+v, want %+v", page.Items, want)
		}
		wantPagesWalk(t, f.ctx, k, all)
	})

	t.Run("filters", func(t *testing.T) {
		wantList(t, f.ctx, k, `{"project": "`+string(projectB)+`"}`, []string{b1})
		wantList(t, f.ctx, k, `{"target": ""}`, []string{a2})
		wantList(t, f.ctx, k, `{"target": "main"}`, []string{a1, b1})
		wantList(t, f.ctx, k, `{"target": ["", "release"]}`, []string{a2, a3})
		wantList(t, f.ctx, k, `{"reason": "paused"}`, []string{a2})
		wantList(t, f.ctx, k, `{"reason": ["broken", "full"]}`, []string{a1, a3, b1})
		wantList(t, f.ctx, k, `{"reason": []}`, nil)
		wantList(t, f.ctx, k, `{"open": true}`, []string{a2, a3, b1})
		wantList(t, f.ctx, k, `{"open": false}`, all)
		wantList(t, f.ctx, k, `{"since": "`+timeText(at(21))+`"}`, []string{a2, a3, b1})
		wantList(t, f.ctx, k, `{"since": "`+timeText(at(19))+`"}`, all)
		wantList(t, f.ctx, k, `{"until": "`+timeText(at(11))+`"}`, []string{a1, b1})
		wantList(t, f.ctx, k, `{"since": "`+timeText(at(21))+`", "until": "`+timeText(at(30))+`", "open": true}`, []string{a3, b1})
		wantBadRequests(t, f.ctx, k, []string{`{"nope": 1}`, `{"reason": "sleepy"}`, `{"since": "yesterday"}`, `{"until": 5}`, `{"open": "yes"}`})
	})

	t.Run("tenants", func(t *testing.T) {
		wantList(t, f.other, k, "", []string{recID(projectC, "1")})
		wantNotFound(t, f.other, k, a1)
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a1)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, projectA, "project")
		wantValue(t, m, 1, "no")
		wantValue(t, m, "main", "target")
		wantValue(t, m, "full", "reason")
		wantValue(t, m, timeText(at(10)), "started_at")
		wantValue(t, m, timeText(at(20)), "ended_at")
		wantValue(t, m, false, "open")
		rec, err = k.Get(f.ctx, nil, a2)
		if err != nil {
			t.Fatalf("Get 2: %v", err)
		}
		m = decoded(t, rec)
		wantValue(t, m, "", "target")
		wantValue(t, m, nil, "ended_at")
		wantValue(t, m, true, "open")
	})

	t.Run("not found", func(t *testing.T) {
		wantNotFound(t, f.ctx, k, recID(projectA, "4"), recID(projectA, "0"), recID(projectA, "03"), recID(projectA, "x"), string(projectA), recID(projectB, "2"), recID(projectC, "1"))
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("store down")
		broken := querykinds.PeriodKind(periodFailingReads{ReadRepository: f.store, err: fail})
		if _, err := broken.Get(f.ctx, nil, a1); !errors.Is(err, fail) || errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
	})
}

// periodFailingReads is a ReadRepository whose page read of periods fails
// with err.
type periodFailingReads struct {
	store.ReadRepository
	err error
}

func (r periodFailingReads) PeriodPage(context.Context, *gorm.DB, store.PeriodFilter, *store.Position, int) ([]store.PeriodRecord, int, error) {
	return nil, 0, r.err
}
