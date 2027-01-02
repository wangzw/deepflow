package querykinds_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

func TestBaseCheckKind(t *testing.T) {
	f := newFixture(t)
	k := querykinds.BaseCheckKind(f.store)
	if err := querykind.Validate(k.Descriptor()); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	one, e := string(commit('1')), string(commit('e'))
	a1 := recID(projectA, one+"/digest-1")
	a2 := recID(projectA, e+"/digest-1")
	a3 := recID(projectA, e+"/digest-2")
	b1 := recID(projectB, one+"/digest-1")
	all := []string{a1, a2, a3, b1}

	t.Run("list and paging", func(t *testing.T) {
		wantList(t, f.ctx, k, "", all)
		page, _ := list(f.ctx, k, "", "", 10)
		want := []querykind.Summary{
			{ID: a1, Title: one, Status: "passed", Time: at(0)},
			{ID: a2, Title: e, Status: "passed", Time: at(38)},
			{ID: a3, Title: e, Status: "failed", Time: at(39)},
			{ID: b1, Title: one, Status: "failed", Time: at(0)},
		}
		if !slices.Equal(page.Items, want) {
			t.Errorf("summaries = %+v, want %+v", page.Items, want)
		}
		wantPagesWalk(t, f.ctx, k, all)
	})

	t.Run("filters", func(t *testing.T) {
		wantList(t, f.ctx, k, `{"project": "`+string(projectB)+`"}`, []string{b1})
		wantList(t, f.ctx, k, `{"passed": true}`, []string{a1, a2})
		wantList(t, f.ctx, k, `{"passed": false}`, []string{a3, b1})
		wantList(t, f.ctx, k, `{"project": []}`, nil)
		wantBadRequests(t, f.ctx, k, []string{`{"nope": 1}`, `{"passed": "yes"}`, `{"project": "x"}`})
	})

	t.Run("tenants", func(t *testing.T) {
		wantList(t, f.other, k, "", []string{recID(projectC, one+"/digest-1")})
		wantNotFound(t, f.other, k, a1)
	})

	t.Run("get", func(t *testing.T) {
		rec, err := k.Get(f.ctx, nil, a3)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, projectA, "project")
		wantValue(t, m, e, "base")
		wantValue(t, m, "digest-2", "command_digest")
		wantValue(t, m, false, "passed")
		wantValue(t, m, "go vet failed", "failure_summary")
		wantValue(t, m, timeText(at(39)), "recorded_at")
	})

	t.Run("not found", func(t *testing.T) {
		wantNotFound(t, f.ctx, k, recID(projectA, e), recID(projectA, e+"/"), recID(projectA, "/digest-1"), recID(projectA, e+"/digest-3"),
			recID(projectB, e+"/digest-1"), recID(projectC, one+"/digest-1"), string(projectA))
	})

	t.Run("failures are not not-found", func(t *testing.T) {
		fail := errors.New("store down")
		broken := querykinds.BaseCheckKind(baseCheckFailingReads{ReadRepository: f.store, err: fail})
		if _, err := broken.Get(f.ctx, nil, a1); !errors.Is(err, fail) || errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get with a failing store = %v, want the store's error and not ErrNotFound", err)
		}
		if _, err := list(f.ctx, broken, "", "", 3); !errors.Is(err, fail) {
			t.Errorf("List with a failing store = %v, want the store's error", err)
		}
	})
}

// baseCheckFailingReads is a ReadRepository whose reads of basic check
// results fail with err.
type baseCheckFailingReads struct {
	store.ReadRepository
	err error
}

func (r baseCheckFailingReads) BaseCheck(context.Context, *gorm.DB, ids.ProjectID, train.Commit, string) (store.BaseCheckRecord, bool, error) {
	return store.BaseCheckRecord{}, false, r.err
}

func (r baseCheckFailingReads) BaseCheckPage(context.Context, *gorm.DB, store.BaseCheckFilter, *store.Position, int) ([]store.BaseCheckRecord, int, error) {
	return nil, 0, r.err
}
