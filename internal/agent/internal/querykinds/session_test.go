package querykinds

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// listIDs returns the identifiers of every page of the kind's selection.
func listIDs(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, filter map[string]any) []string {
	t.Helper()
	var got []string
	f.read(t, ctx, func(tx *gorm.DB) {
		page, err := k.List(ctx, tx, querykind.ListRequest{Filter: filter, Limit: 1000})
		if err != nil {
			t.Fatalf("List %v: %v", filter, err)
		}
		if page.Total != len(page.Items) || page.Next != "" {
			t.Fatalf("List %v: total %d items %d next %q", filter, page.Total, len(page.Items), page.Next)
		}
		for _, it := range page.Items {
			got = append(got, it.ID)
		}
	})
	return got
}

func getRecord(t *testing.T, f *fixture, ctx context.Context, k querykind.Kind, id string) (querykind.Record, error) {
	t.Helper()
	var rec querykind.Record
	var err error
	f.read(t, ctx, func(tx *gorm.DB) { rec, err = k.Get(ctx, tx, id) })
	return rec, err
}

func declaredFields(k querykind.Kind) []string {
	var names []string
	for _, fl := range k.Descriptor().Fields {
		names = append(names, fl.Name)
	}
	slices.Sort(names)
	return names
}

func recordKeys(rec querykind.Record) []string {
	var keys []string
	for k := range rec {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

type sessionSet struct {
	architect, engineer, reviewer, ended *store.SessionRow
}

func seedSessions(t *testing.T, f *fixture, ctx context.Context) sessionSet {
	t.Helper()
	s := sessionSet{
		architect: newSession(agent.KindArchitect, "p1", "", t0),
		engineer:  newSession(agent.KindEngineer, "p1", "i1", t0.Add(time.Hour)),
		reviewer:  newSession(agent.KindReviewer, "p2", "i2", t0.Add(2*time.Hour)),
		ended:     newSession(agent.KindEngineer, "p2", "i3", t0.Add(3*time.Hour)),
	}
	s.engineer.SandboxID = "sb1"
	s.engineer.BriefVersion = "v1"
	s.engineer.Launch = &port.LaunchConfig{
		Image: "img", WorkDir: "/w", Env: map[string]string{"A": "b"},
		Mounts: []port.Mount{{Host: "/h", Sandbox: "/s", ReadOnly: true}},
	}
	s.reviewer.State = agent.SessionRunning
	s.ended.State = agent.SessionEnded
	end := t0.Add(4 * time.Hour)
	s.ended.EndedAt = &end
	f.put(t, ctx, s.architect, s.engineer, s.reviewer, s.ended)
	return s
}

func TestSessionKindListAndGet(t *testing.T) {
	f := newFixture(t)
	k := sessionKind{}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		s := seedSessions(t, f, ctx)
		id := func(r *store.SessionRow) string { return string(r.ID) }
		r1 := newRun(s.engineer.ID, t0.Add(10*time.Minute))
		r2 := newRun(s.engineer.ID, t0.Add(5*time.Minute))
		f.put(t, ctx, r1, r2)

		cases := []struct {
			name   string
			filter map[string]any
			want   []*store.SessionRow
		}{
			{"none", nil, []*store.SessionRow{s.architect, s.engineer, s.reviewer, s.ended}},
			{"project", map[string]any{"project": "p1"}, []*store.SessionRow{s.architect, s.engineer}},
			{"projects", map[string]any{"project": []any{"p1", "p2"}}, []*store.SessionRow{s.architect, s.engineer, s.reviewer, s.ended}},
			{"item", map[string]any{"item": "i2"}, []*store.SessionRow{s.reviewer}},
			{"sandbox", map[string]any{"sandbox": "sb1"}, []*store.SessionRow{s.engineer}},
			{"kind", map[string]any{"kind": "engineer"}, []*store.SessionRow{s.engineer, s.ended}},
			{"kinds", map[string]any{"kind": []any{"architect", "reviewer"}}, []*store.SessionRow{s.architect, s.reviewer}},
			{"state", map[string]any{"state": "running"}, []*store.SessionRow{s.reviewer}},
			{"empty list", map[string]any{"state": []any{}}, nil},
			{"combined", map[string]any{"project": "p2", "kind": "engineer", "state": "ended"}, []*store.SessionRow{s.ended}},
			{"no match", map[string]any{"project": "p1", "state": "ended"}, nil},
		}
		for _, c := range cases {
			var want []string
			for _, r := range c.want {
				want = append(want, id(r))
			}
			if got := listIDs(t, f, ctx, k, c.filter); !slices.Equal(got, want) {
				t.Errorf("%s: got %v want %v", c.name, got, want)
			}
		}

		f.read(t, ctx, func(tx *gorm.DB) {
			for _, bad := range []map[string]any{{"nope": "x"}, {"kind": "boss"}, {"state": true}} {
				if _, err := k.List(ctx, tx, querykind.ListRequest{Filter: bad, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
					t.Errorf("filter %v: want ErrInvalidFilter, got %v", bad, err)
				}
			}
			page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 2})
			if err != nil || len(page.Items) != 2 || page.Total != 4 || page.Next == "" {
				t.Fatalf("first page: %+v %v", page, err)
			}
			if it := page.Items[1]; it.Status != "idle" || !it.Time.Equal(s.engineer.CreatedAt) || it.Title == "" {
				t.Errorf("summary: %+v", it)
			}
		})

		rec, err := getRecord(t, f, ctx, k, id(s.engineer))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := recordKeys(rec), declaredFields(k); !slices.Equal(got, want) {
			t.Errorf("record keys %v, declared %v", got, want)
		}
		if rec["kind"] != "engineer" || rec["layer"] != "unit" || rec["sandbox"] != "sb1" || rec["brief_version"] != "v1" {
			t.Errorf("record: %v", rec)
		}
		if owner := rec["owner"].(map[string]any); owner["project"] != "p1" || owner["item"] != "i1" || len(owner) != 2 {
			t.Errorf("owner: %v", owner)
		}
		if runs := rec["runs"].([]string); !slices.Equal(runs, []string{string(r2.ID), string(r1.ID)}) {
			t.Errorf("runs %v, want start order", runs)
		}
		if launch := rec["launch"].(map[string]any); launch["image"] != "img" || len(launch["mounts"].([]any)) != 1 {
			t.Errorf("launch: %v", launch)
		}
		ended, err := getRecord(t, f, ctx, k, id(s.ended))
		if err != nil || ended["ended_at"] == nil || ended["launch"] != nil || len(ended["runs"].([]string)) != 0 {
			t.Errorf("ended record: %v %v", ended, err)
		}
		for _, bad := range []string{"", "nope", "a:b", "../x"} {
			if _, err := getRecord(t, f, ctx, k, bad); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get %q: want ErrNotFound, got %v", bad, err)
			}
		}
	}
}

func TestSessionRunKindsTenantScoped(t *testing.T) {
	f := newFixture(t)
	sk, rk := sessionKind{}, runKind{}
	sa := newSession(agent.KindEngineer, "p1", "i1", t0)
	ra := newRun(sa.ID, t0)
	sb := newSession(agent.KindEngineer, "p1", "i1", t0)
	rb := newRun(sb.ID, t0)
	f.put(t, f.ctxA, sa, ra)
	f.put(t, f.ctxB, sb, rb)

	for _, c := range []struct {
		ctx              context.Context
		own, other       ids.SessionID
		ownRun, otherRun ids.RunID
	}{{f.ctxA, sa.ID, sb.ID, ra.ID, rb.ID}, {f.ctxB, sb.ID, sa.ID, rb.ID, ra.ID}} {
		if got := listIDs(t, f, c.ctx, sk, nil); !slices.Equal(got, []string{string(c.own)}) {
			t.Errorf("sessions %v, want only %s", got, c.own)
		}
		if got := listIDs(t, f, c.ctx, rk, map[string]any{"project": "p1"}); !slices.Equal(got, []string{string(c.ownRun)}) {
			t.Errorf("runs by project %v, want only %s", got, c.ownRun)
		}
		if got := listIDs(t, f, c.ctx, rk, map[string]any{"session": string(c.other)}); len(got) != 0 {
			t.Errorf("runs of the other tenant's session: %v", got)
		}
		if _, err := getRecord(t, f, c.ctx, sk, string(c.other)); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("session Get of the other tenant: %v", err)
		}
		if _, err := getRecord(t, f, c.ctx, rk, string(c.otherRun)); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("run Get of the other tenant: %v", err)
		}
	}
}
