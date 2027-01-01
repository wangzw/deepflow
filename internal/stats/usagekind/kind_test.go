package usagekind

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port/porttest"
	"github.com/wangzw/deepflow/internal/stats/statstest"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

func tenantCtx(tb testing.TB) context.Context {
	tb.Helper()
	return tenanttest.Enter(tb, context.Background(), "t1")
}

func summaryIDs(items []querykind.Summary) []string {
	var out []string
	for _, s := range items {
		out = append(out, s.ID)
	}
	return out
}

func TestStatsQueryKind(t *testing.T) {
	ctx := tenantCtx(t)
	txMark := &gorm.DB{}

	t.Run("descriptor", func(t *testing.T) {
		d := New(&statsFake, &porttest.Fake{}).Descriptor()
		if err := querykind.Validate(d); err != nil {
			t.Fatal(err)
		}
		if d.Name != "stats.usage" || d.Module != "stats" {
			t.Errorf("name %q module %q", d.Name, d.Module)
		}
		if len(d.Tables) != 0 || d.OwnTransaction {
			t.Errorf("tables %v own transaction %v", d.Tables, d.OwnTransaction)
		}
		if len(d.Filters) != 0 {
			t.Errorf("filters %v", d.Filters)
		}
	})

	projects := &porttest.Fake{}
	projects.AddProject(tally.ProjectFact{ID: "p-b", Name: "beta"})
	projects.AddProject(tally.ProjectFact{ID: "p-z", Name: "alpha"})
	projects.AddProject(tally.ProjectFact{ID: "p-a", Name: "alpha"})
	k := New(&statstest.Fake{}, projects)

	t.Run("list order and paging", func(t *testing.T) {
		want := []string{"service", "project:p-a", "project:p-z", "project:p-b"}
		page, err := k.List(ctx, txMark, querykind.ListRequest{Limit: 10})
		if err != nil {
			t.Fatal(err)
		}
		if got := summaryIDs(page.Items); !reflect.DeepEqual(got, want) || page.Total != 4 || page.Next != "" {
			t.Errorf("page = %v total %d next %q", got, page.Total, page.Next)
		}
		if page.Items[1].Title != "alpha" {
			t.Errorf("title %q", page.Items[1].Title)
		}
		var got []string
		cursor := ""
		for range 10 {
			p, err := k.List(ctx, txMark, querykind.ListRequest{Limit: 3, Cursor: cursor})
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, summaryIDs(p.Items)...)
			if p.Total != 4 {
				t.Errorf("total %d", p.Total)
			}
			if cursor = p.Next; cursor == "" {
				break
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("paged = %v, want %v", got, want)
		}
	})

	t.Run("list passes the caller's tx", func(t *testing.T) {
		calls := projects.Calls()
		last := calls[len(calls)-1]
		if last.Method != "Projects" || last.Tx != txMark || !last.HasTenant {
			t.Errorf("last call %+v", last)
		}
	})

	t.Run("bad cursor and filter", func(t *testing.T) {
		for _, c := range []string{"x", "o", "o0", "o4", "o9", "o01", "o-1", "o1 ", "3"} {
			if _, err := k.List(ctx, nil, querykind.ListRequest{Limit: 3, Cursor: c}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("cursor %q: err = %v", c, err)
			}
		}
		_, err := k.List(ctx, nil, querykind.ListRequest{Limit: 3, Filter: map[string]any{"name": "x"}})
		if !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("filter: err = %v", err)
		}
		if _, err := k.List(ctx, nil, querykind.ListRequest{}); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("zero limit: err = %v", err)
		}
	})

	t.Run("list failure passes through", func(t *testing.T) {
		boom := errors.New("boom")
		bad := &porttest.Fake{}
		bad.Fail("Projects", boom)
		if _, err := New(&statstest.Fake{}, bad).List(ctx, nil, querykind.ListRequest{Limit: 3}); !errors.Is(err, boom) {
			t.Errorf("err = %v", err)
		}
	})

	t.Run("get passes the caller's tx and dates", func(t *testing.T) {
		svc := &statstest.Fake{}
		rng := &stats.DateRange{From: stats.Date{Year: 2026, Month: 3, Day: 1}, To: stats.Date{Year: 2026, Month: 3, Day: 31}}
		svc.Set(stats.UnitScope("u1"), rng, stats.Result{Scope: stats.UnitScope("u1"), Dates: rng, Unit: &stats.UnitDetail{ID: "u1"}})
		rec, err := New(svc, projects).Get(ctx, txMark, "unit:u1@2026-03-01..2026-03-31")
		if err != nil {
			t.Fatal(err)
		}
		if rec["scope"] != "unit" || rec["from"] != "2026-03-01" || rec["to"] != "2026-03-31" {
			t.Errorf("record %v", rec)
		}
		calls := svc.Calls()
		if len(calls) != 1 || calls[0].Tx != txMark || calls[0].Scope != stats.UnitScope("u1") || calls[0].Dates == nil || *calls[0].Dates != *rng {
			t.Errorf("calls %+v", calls)
		}
	})

	t.Run("get error mapping", func(t *testing.T) {
		boom := errors.New("boom")
		cases := []struct {
			name     string
			err      error
			notFound bool
		}{
			{"not found", fmt.Errorf("x: %w", stats.ErrNotFound), true},
			{"invalid", fmt.Errorf("x: %w", stats.ErrInvalid), true},
			{"other", boom, false},
		}
		for _, c := range cases {
			svc := &statstest.Fake{}
			svc.Fail(c.err)
			_, err := New(svc, projects).Get(ctx, nil, "service")
			if got := errors.Is(err, querykind.ErrNotFound); got != c.notFound {
				t.Errorf("%s: ErrNotFound = %v, err %v", c.name, got, err)
			}
			if !c.notFound && !errors.Is(err, boom) {
				t.Errorf("%s: err = %v", c.name, err)
			}
		}
		svc := &statstest.Fake{}
		if _, err := New(svc, projects).Get(ctx, nil, "bogus"); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("malformed id: err = %v", err)
		}
		if len(svc.Calls()) != 0 {
			t.Errorf("a malformed id reached the service: %+v", svc.Calls())
		}
	})
}

var statsFake statstest.Fake

func TestScopeID(t *testing.T) {
	rng := &stats.DateRange{From: stats.Date{Year: 2026, Month: 3, Day: 1}, To: stats.Date{Year: 2026, Month: 3, Day: 31}}
	scopes := []stats.Scope{
		stats.ServiceScope(),
		stats.ProjectScope(ids.ProjectID("p1")),
		stats.TaskScope(ids.ItemID("t1")),
		stats.UnitScope(ids.ItemID("u1")),
	}
	wantText := map[stats.ScopeKind]string{
		stats.ScopeService: "service", stats.ScopeProject: "project:p1",
		stats.ScopeTask: "task:t1", stats.ScopeUnit: "unit:u1",
	}
	for _, s := range scopes {
		for _, r := range []*stats.DateRange{nil, rng} {
			id := formatID(s, r)
			want := wantText[s.Kind]
			if r != nil {
				want += "@2026-03-01..2026-03-31"
			}
			if id != want {
				t.Errorf("format %+v = %q, want %q", s, id, want)
			}
			gs, gr, err := parseID(id)
			if err != nil || gs != s || !reflect.DeepEqual(gr, r) {
				t.Errorf("parse %q = %+v %v %v", id, gs, gr, err)
			}
		}
	}

	bad := []string{
		"", "@", "foo", "foo:x", "Service", "service:", "service:x", "project", "project:", "task:", "unit:",
		"project:@2026-03-01..2026-03-02",
		"service@", "service@2026-03-01", "service@2026-03-01..", "service@..2026-03-01",
		"service@2026-03-01...2026-03-02",
		"service@2026-03-02..2026-03-01",
		"service@2026-02-30..2026-03-01",
		"service@2026-3-1..2026-03-02",
		"service@2026-03-01..2026-03-02@x",
		"service@x..y",
	}
	for _, id := range bad {
		if _, _, err := parseID(id); !errors.Is(err, errBadID) {
			t.Errorf("parse %q: err = %v", id, err)
		}
	}
}
