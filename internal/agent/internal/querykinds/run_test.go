package querykinds

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

func TestRunKindListAndGet(t *testing.T) {
	f := newFixture(t)
	k := runKind{}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		arch := newSession(agent.KindArchitect, "p1", "", t0)
		eng := newSession(agent.KindEngineer, "p1", "i1", t0)
		rev := newSession(agent.KindReviewer, "p2", "i2", t0)
		f.put(t, ctx, arch, eng, rev)
		outcome := func(kind agent.OutcomeKind, ended time.Time) func(r *store.RunRow) {
			return func(r *store.RunRow) {
				r.OutcomeKind = &kind
				r.Outcome = &agent.Outcome{Kind: kind}
				r.EndedAt = &ended
			}
		}
		mk := func(s *store.SessionRow, at time.Duration, opts ...func(*store.RunRow)) *store.RunRow {
			r := newRun(s.ID, t0.Add(at))
			for _, o := range opts {
				o(r)
			}
			f.put(t, ctx, r)
			return r
		}
		ra := mk(arch, 0, outcome(agent.OutcomeValidResult, t0.Add(time.Minute)))
		rb := mk(eng, time.Hour, outcome(agent.OutcomeLost, t0.Add(2*time.Hour)))
		rc := mk(eng, 2*time.Hour)
		rd := mk(rev, 3*time.Hour, outcome(agent.OutcomeValidResult, t0.Add(4*time.Hour)))
		all := []*store.RunRow{ra, rb, rc, rd}

		cases := []struct {
			name   string
			filter map[string]any
			want   []*store.RunRow
		}{
			{"none", nil, all},
			{"session", map[string]any{"session": string(eng.ID)}, []*store.RunRow{rb, rc}},
			{"sessions", map[string]any{"session": []any{string(eng.ID), string(rev.ID)}}, []*store.RunRow{rb, rc, rd}},
			{"project", map[string]any{"project": "p1"}, []*store.RunRow{ra, rb, rc}},
			{"item", map[string]any{"item": "i2"}, []*store.RunRow{rd}},
			{"kind", map[string]any{"kind": "engineer"}, []*store.RunRow{rb, rc}},
			{"outcome", map[string]any{"outcome": "valid_result"}, []*store.RunRow{ra, rd}},
			{"outcomes", map[string]any{"outcome": []any{"lost", "valid_result"}}, []*store.RunRow{ra, rb, rd}},
			{"running", map[string]any{"running": true}, []*store.RunRow{rc}},
			{"not running", map[string]any{"running": false}, []*store.RunRow{ra, rb, rd}},
			{"from", map[string]any{"started_from": t0.Add(time.Hour).Format(time.RFC3339)}, []*store.RunRow{rb, rc, rd}},
			{"to", map[string]any{"started_to": t0.Add(time.Hour).Format(time.RFC3339)}, []*store.RunRow{ra}},
			{"window", map[string]any{
				"started_from": t0.Add(time.Hour).Format(time.RFC3339),
				"started_to":   t0.Add(3 * time.Hour).Format(time.RFC3339),
			}, []*store.RunRow{rb, rc}},
			{"combined", map[string]any{"project": "p1", "outcome": "valid_result", "running": false}, []*store.RunRow{ra}},
			{"session filter matches no session", map[string]any{"project": "nowhere"}, nil},
		}
		for _, c := range cases {
			var want []string
			for _, r := range c.want {
				want = append(want, string(r.ID))
			}
			if got := listIDs(t, f, ctx, k, c.filter); !slices.Equal(got, want) {
				t.Errorf("%s: got %v want %v", c.name, got, want)
			}
		}

		f.read(t, ctx, func(tx *gorm.DB) {
			for _, bad := range []map[string]any{{"outcome": "nope"}, {"running": "yes"}, {"started_from": "yesterday"}, {"token": "x"}} {
				if _, err := k.List(ctx, tx, querykind.ListRequest{Filter: bad, Limit: 5}); !errors.Is(err, querykind.ErrInvalidFilter) {
					t.Errorf("filter %v: want ErrInvalidFilter, got %v", bad, err)
				}
			}
			page, err := k.List(ctx, tx, querykind.ListRequest{Limit: 10})
			if err != nil {
				t.Fatal(err)
			}
			if got := page.Items[2]; got.Status != "running" || !got.Time.Equal(rc.StartedAt) {
				t.Errorf("running summary: %+v", got)
			}
			if got := page.Items[1]; got.Status != "lost" {
				t.Errorf("ended summary: %+v", got)
			}
		})

		rec, err := getRecord(t, f, ctx, k, string(rb.ID))
		if err != nil {
			t.Fatal(err)
		}
		if got, want := recordKeys(rec), declaredFields(k); !slices.Equal(got, want) {
			t.Errorf("record keys %v, declared %v", got, want)
		}
		if rec["kind"] != "engineer" || rec["layer"] != "unit" || rec["session"] != string(eng.ID) || rec["ended_at"] == nil {
			t.Errorf("record: %v", rec)
		}
		if out := rec["outcome"].(map[string]any); out["kind"] != "lost" {
			t.Errorf("outcome: %v", out)
		}
		running, err := getRecord(t, f, ctx, k, string(rc.ID))
		if err != nil || running["outcome"] != nil || running["ended_at"] != nil || running["usage"] != nil || running["end_value"] != nil {
			t.Errorf("running record: %v %v", running, err)
		}
		for _, bad := range []string{"", "nope", "a:b"} {
			if _, err := getRecord(t, f, ctx, k, bad); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get %q: want ErrNotFound, got %v", bad, err)
			}
		}
	}
}

func TestRunKindUsageAndOutcomeValues(t *testing.T) {
	f := newFixture(t)
	s := newSession(agent.KindEngineer, "p1", "i1", t0)
	r := newRun(s.ID, t0)
	kind := agent.OutcomeValidResult
	end := t0.Add(time.Hour)
	c1, c2 := money.MicroUSD(500), money.MicroUSD(200)
	r.OutcomeKind = &kind
	r.EndedAt = &end
	r.Outcome = &agent.Outcome{
		Kind: kind, Problems: []string{"p"}, ResetAt: end, UnconfirmedMessages: []agent.MessageID{"m1"},
		Result: &agent.Result{Kind: "report", Replies: []agent.Reply{{To: "q1", Text: "yes"}}, Raw: json.RawMessage(`{"a":1}`)},
	}
	r.EndValueCost, r.UsageCost = &c1, &c2
	r.UsageSource, r.UsagePossiblyLow = agent.UsageSourceBackfill, true
	r.ModelName, r.CommandLine, r.FreshTranscript = "m", []string{"claude", "-p"}, true
	r.EndedArchitect, r.CommandID, r.UnknownReason = agent.EndedReopen, "c1", "why"
	f.put(t, f.ctxA, s, r,
		&store.RunModelUsageRow{RunID: r.ID, Role: store.UsageRoleEnd, ModelName: "m", InputTokens: 10, OutputTokens: 20},
		&store.RunModelUsageRow{RunID: r.ID, Role: store.UsageRoleUsage, ModelName: "m", InputTokens: 1, CacheReadTokens: 3},
	)
	rec, err := getRecord(t, f, f.ctxA, runKind{}, string(r.ID))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("record is not JSON-encodable: %v", err)
	}
	for _, want := range []string{
		`"cost_micro_usd":500`, `"cost_micro_usd":200`, `"source":"backfill"`, `"possibly_low":true`,
		`"input_tokens":10`, `"cache_read_tokens":3`, `"ended_architect":"reopen"`, `"command":"c1"`,
		`"unknown_reason":"why"`, `"command_line":["claude","-p"]`, `"fresh_transcript":true`,
		`"raw":{"a":1}`, `"unconfirmed_messages":["m1"]`, `"to":"q1"`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Errorf("record lacks %s in %s", want, raw)
		}
	}
}

func TestRunKindPaging(t *testing.T) {
	f := newFixture(t)
	k := runKind{}
	for _, ctx := range []context.Context{f.ctxA, f.ctxB} {
		s := newSession(agent.KindEngineer, "p1", "i1", t0)
		f.put(t, ctx, s)
		var runs []*store.RunRow
		for i := 0; i < 7; i++ {
			// Runs start in pairs, so the identifier breaks the tie.
			r := newRun(s.ID, t0.Add(time.Duration(i/2)*time.Hour))
			f.put(t, ctx, r)
			runs = append(runs, r)
		}
		slices.SortFunc(runs, func(a, b *store.RunRow) int {
			if c := a.StartedAt.Compare(b.StartedAt); c != 0 {
				return c
			}
			return strings.Compare(string(a.ID), string(b.ID))
		})
		var want []string
		for _, r := range runs {
			want = append(want, string(r.ID))
		}
		var got []string
		cursor, pages := "", 0
		f.read(t, ctx, func(tx *gorm.DB) {
			for {
				page, err := k.List(ctx, tx, querykind.ListRequest{Cursor: cursor, Limit: 3})
				if err != nil {
					t.Fatal(err)
				}
				pages++
				if page.Total != 7 {
					t.Errorf("page %d total %d, want 7", pages, page.Total)
				}
				if len(page.Items) > 3 {
					t.Fatalf("page %d has %d items", pages, len(page.Items))
				}
				for _, it := range page.Items {
					got = append(got, it.ID)
				}
				if page.Next == "" {
					break
				}
				cursor = page.Next
			}
			for _, bad := range []string{"x", encodeCursor("agent.session", "a", "b")} {
				if _, err := k.List(ctx, tx, querykind.ListRequest{Cursor: bad, Limit: 3}); !errors.Is(err, querykind.ErrInvalidFilter) {
					t.Errorf("cursor %q: want ErrInvalidFilter, got %v", bad, err)
				}
			}
			if _, err := k.List(ctx, tx, querykind.ListRequest{}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("limit 0: want ErrInvalidFilter, got %v", err)
			}
		})
		if pages != 3 || len(got) != 7 {
			t.Errorf("pages %d, items %d; want 3 and 7", pages, len(got))
		}
		if !slices.Equal(got, want) {
			t.Errorf("pages visited %v, want each run once in order %v", got, want)
		}
	}
}

func TestRunRecordOmitsToken(t *testing.T) {
	f := newFixture(t)
	s := newSession(agent.KindEngineer, "p1", "i1", t0)
	r := newRun(s.ID, t0)
	r.TokenDigest = "digest-9f2c41"
	f.put(t, f.ctxA, s, r)
	rec, err := getRecord(t, f, f.ctxA, runKind{}, string(r.ID))
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), r.TokenDigest) {
		t.Errorf("record holds the token digest: %s", raw)
	}
	for key := range rec {
		if strings.Contains(key, "token") || strings.Contains(key, "digest") || key == "last_output_at" {
			t.Errorf("record has key %q", key)
		}
	}
	for _, fl := range (runKind{}).Descriptor().Fields {
		if strings.Contains(fl.Name, "token") || strings.Contains(fl.Name, "digest") {
			t.Errorf("descriptor declares %q", fl.Name)
		}
	}
	var page querykind.Page
	f.read(t, f.ctxA, func(tx *gorm.DB) {
		page, err = runKind{}.List(f.ctxA, tx, querykind.ListRequest{Limit: 5})
	})
	if raw, _ := json.Marshal(page); err != nil || strings.Contains(string(raw), r.TokenDigest) {
		t.Errorf("summary holds the token digest: %s %v", raw, err)
	}
}

func TestRunKindEmptyCursorIsFirstPage(t *testing.T) {
	f := newFixture(t)
	k := runKind{}
	s := newSession(agent.KindEngineer, "p1", "i1", t0)
	f.put(t, f.ctxA, s)
	for i := 0; i < 3; i++ {
		f.put(t, f.ctxA, newRun(s.ID, t0.Add(time.Duration(i)*time.Hour)))
	}
	f.read(t, f.ctxA, func(tx *gorm.DB) {
		first, err := k.List(f.ctxA, tx, querykind.ListRequest{Limit: 2})
		if err != nil {
			t.Fatal(err)
		}
		empty, err := k.List(f.ctxA, tx, querykind.ListRequest{Limit: 2, Cursor: ""})
		if err != nil {
			t.Fatal(err)
		}
		if len(empty.Items) != 2 || empty.Total != 3 || empty.Next == "" || !slices.Equal(itemIDs(empty), itemIDs(first)) {
			t.Errorf("empty cursor: %d items, total %d, next %q; want the first page %v", len(empty.Items), empty.Total, empty.Next, itemIDs(first))
		}
	})
}

func itemIDs(p querykind.Page) []string {
	var out []string
	for _, it := range p.Items {
		out = append(out, it.ID)
	}
	return out
}
