package read_test

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
	"github.com/wangzw/deepflow/internal/telemetry/read"
)

const tenantB tenant.ID = "tenant-b"

// fakeCompleter records the runs of every CompleteEnded call and runs act, if
// set, in the call.
type fakeCompleter struct {
	mu    sync.Mutex
	calls [][]ids.RunID
	act   func(ctx context.Context, runs []ids.RunID)
}

func (f *fakeCompleter) CompleteEnded(ctx context.Context, runs []ids.RunID) {
	f.mu.Lock()
	f.calls = append(f.calls, slices.Clone(runs))
	f.mu.Unlock()
	if f.act != nil {
		f.act(ctx, runs)
	}
}

func (f *fakeCompleter) called() [][]ids.RunID {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func kindsByName(t *testing.T, r *read.Reader, c read.Completer) map[string]querykind.Kind {
	t.Helper()
	out := map[string]querykind.Kind{}
	for _, k := range read.Kinds(r, c) {
		out[k.Descriptor().Name] = k
	}
	return out
}

func mustApply(t *testing.T, ctx context.Context, h *gorm.DB, run ids.RunID, events ...queue.Event) {
	t.Helper()
	id, _ := tenant.FromContext(ctx)
	if _, err := store.ApplyBatch(ctx, h, queue.Batch{Tenant: id, Run: run, Events: events}, 1000); err != nil {
		t.Fatalf("ApplyBatch %s: %v", run, err)
	}
}

func ids2(p querykind.Page) []string {
	out := make([]string, len(p.Items))
	for i, s := range p.Items {
		out[i] = s.ID
	}
	return out
}

func list(t *testing.T, ctx context.Context, k querykind.Kind, filter map[string]any) querykind.Page {
	t.Helper()
	p, err := k.List(ctx, nil, querykind.ListRequest{Filter: filter, Limit: 100})
	if err != nil {
		t.Fatalf("%s List(%v): %v", k.Descriptor().Name, filter, err)
	}
	return p
}

// TestEveryTelemetryTableHasKind checks that the kinds cover every telemetry_
// table of the migrated database and claim no other.
func TestEveryTelemetryTableHasKind(t *testing.T) {
	h := openDB(t)
	var tables []string
	err := h.Raw(`SELECT name FROM sqlite_master WHERE type = 'table' AND name LIKE 'telemetry\_%' ESCAPE '\' ORDER BY name`).Scan(&tables).Error
	if err != nil || len(tables) == 0 {
		t.Fatalf("read tables: %v (%d found)", err, len(tables))
	}
	kinds := read.Kinds(read.New(h, newCounter()), &fakeCompleter{})
	if err := querykind.Coverage(tables, kinds); err != nil {
		t.Errorf("Coverage = %v, want nil", err)
	}
	if err := querykind.Coverage(append(tables, "telemetry_new"), kinds); err == nil {
		t.Error("Coverage with a table no kind covers = nil, want an error")
	}
}

// TestKindDescriptorsValid checks names, modules and validity of the descriptors.
func TestKindDescriptorsValid(t *testing.T) {
	want := map[string]bool{"telemetry.run": false, "telemetry.event": false, "telemetry.command": true, "telemetry.drop": false}
	kinds := read.Kinds(read.New(openDB(t), newCounter()), &fakeCompleter{})
	if len(kinds) != len(want) {
		t.Fatalf("%d kinds, want %d", len(kinds), len(want))
	}
	for _, k := range kinds {
		d := k.Descriptor()
		own, ok := want[d.Name]
		if !ok {
			t.Errorf("unexpected kind %q", d.Name)
			continue
		}
		if err := querykind.Validate(d); err != nil {
			t.Errorf("Validate(%s): %v", d.Name, err)
		}
		if d.Module != telemetry.ModuleName {
			t.Errorf("%s module = %q, want %q", d.Name, d.Module, telemetry.ModuleName)
		}
		if d.OwnTransaction != own {
			t.Errorf("%s OwnTransaction = %v, want %v", d.Name, d.OwnTransaction, own)
		}
	}
}

// TestRunKindListAndGet checks the run filters, the record of one run, the
// zero time of a run without events, and that another tenant sees nothing.
func TestRunKindListAndGet(t *testing.T) {
	h := openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	mustApply(t, ctx, h, "run-1",
		queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0, Model: "opus", Tokens: telemetry.Tokens{Input: 10, Output: 5}, CostMicroUSD: 100},
		queue.Event{Sequence: 2, Kind: queue.KindAPIRequest, Time: t0.Add(time.Minute), Executor: "sub-1", Model: "haiku", Tokens: telemetry.Tokens{Input: 1}, CostMicroUSD: 7},
		queue.Event{Sequence: 3, Kind: queue.KindToolResult, Time: t0.Add(2 * time.Minute), Tool: "Bash", ToolUseID: "toolu_1", Result: telemetry.ResultFailure, DurationMs: 30},
	)
	mustApply(t, ctx, h, "run-2", queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0, Model: "opus"})
	if err := store.Complete(ctx, h, "run-2", telemetry.StateIntact); err != nil {
		t.Fatal(err)
	}
	if err := store.MarkPossiblyIncomplete(ctx, h, []ids.RunID{"run-3"}); err != nil {
		t.Fatal(err)
	}
	k := kindsByName(t, read.New(h, newCounter()), &fakeCompleter{})["telemetry.run"]

	if p := list(t, ctx, k, nil); p.Total != 3 || !slices.Equal(ids2(p), []string{"run-1", "run-2", "run-3"}) {
		t.Errorf("all runs = %v total %d", ids2(p), p.Total)
	}
	if p := list(t, ctx, k, map[string]any{"run": []any{"run-1", "run-3"}}); !slices.Equal(ids2(p), []string{"run-1", "run-3"}) {
		t.Errorf("run filter = %v", ids2(p))
	}
	if p := list(t, ctx, k, map[string]any{"run": "run-2"}); !slices.Equal(ids2(p), []string{"run-2"}) {
		t.Errorf("single run filter = %v", ids2(p))
	}
	if p := list(t, ctx, k, map[string]any{"state": "intact"}); !slices.Equal(ids2(p), []string{"run-2"}) {
		t.Errorf("state filter = %v", ids2(p))
	}
	if p := list(t, ctx, k, map[string]any{"possibly_incomplete": true}); !slices.Equal(ids2(p), []string{"run-3"}) {
		t.Errorf("possibly_incomplete=true = %v", ids2(p))
	}
	if p := list(t, ctx, k, map[string]any{"possibly_incomplete": false}); !slices.Equal(ids2(p), []string{"run-1", "run-2"}) {
		t.Errorf("possibly_incomplete=false = %v", ids2(p))
	}

	p := list(t, ctx, k, nil)
	if s := p.Items[0]; s.Status != "pending" || !s.Time.Equal(t0.Add(2*time.Minute)) {
		t.Errorf("run-1 summary = %+v, want pending at the latest event time", s)
	}
	if s := p.Items[2]; !s.Time.IsZero() {
		t.Errorf("run-3 summary time = %v, want zero for a run without events", s.Time)
	}

	rec, err := k.Get(ctx, nil, "run-1")
	if err != nil {
		t.Fatalf("Get run-1: %v", err)
	}
	total, _ := rec["total"].(map[string]any)
	main, _ := rec["main_session"].(map[string]any)
	subs, _ := rec["subagents"].(map[string]any)
	if total["input_tokens"] != int64(11) || total["cost_micro_usd"] != int64(107) || total["requests"] != int64(2) {
		t.Errorf("total = %v", total)
	}
	if main["input_tokens"] != int64(10) || main["cost_micro_usd"] != int64(100) {
		t.Errorf("main_session = %v", main)
	}
	if subs["input_tokens"] != int64(1) || subs["cost_micro_usd"] != int64(7) {
		t.Errorf("subagents = %v", subs)
	}
	if models, _ := rec["models"].([]any); len(models) != 2 {
		t.Errorf("models = %v, want two", rec["models"])
	}
	if tools, _ := rec["tools"].([]any); len(tools) != 1 {
		t.Errorf("tools = %v, want one", rec["tools"])
	}
	if rec["state"] != "pending" || rec["possibly_incomplete"] != false || rec["last_event_at"] != t0.Add(2*time.Minute) {
		t.Errorf("record = %v", rec)
	}
	for _, f := range k.Descriptor().Fields {
		if _, ok := rec[f.Name]; !ok {
			t.Errorf("record has no declared field %q", f.Name)
		}
	}
	if _, err := k.Get(ctx, nil, "run-9"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get unknown run: %v, want ErrNotFound", err)
	}

	other := tenanttest.Enter(t, t.Context(), tenantB)
	if p := list(t, other, k, nil); p.Total != 0 || len(p.Items) != 0 {
		t.Errorf("tenant B sees %v total %d, want nothing", ids2(p), p.Total)
	}
	if _, err := k.Get(other, nil, "run-1"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("tenant B Get run-1: %v, want ErrNotFound", err)
	}
}

// TestEventKindFilters checks each event filter, the id, and the record.
func TestEventKindFilters(t *testing.T) {
	h := openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	mustApply(t, ctx, h, "run-1",
		queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0, Model: "opus", Attempt: 1},
		queue.Event{Sequence: 2, Kind: queue.KindAPIError, Time: t0.Add(time.Hour), Executor: "sub-1", Model: "opus", StatusCode: 529, ErrorClass: "overloaded"},
		queue.Event{Sequence: 3, Kind: queue.KindToolResult, Time: t0.Add(2 * time.Hour), Tool: "Bash", ToolUseID: "toolu_1", Result: telemetry.ResultSuccess},
	)
	mustApply(t, ctx, h, "run-2", queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0.Add(3 * time.Hour), Model: "haiku"})
	k := kindsByName(t, read.New(h, newCounter()), &fakeCompleter{})["telemetry.event"]

	tests := []struct {
		name   string
		filter map[string]any
		want   []string
	}{
		{"none", nil, []string{"run-1:1", "run-1:2", "run-1:3", "run-2:1"}},
		{"run", map[string]any{"run": "run-2"}, []string{"run-2:1"}},
		{"runs", map[string]any{"run": []any{"run-1", "run-2"}, "kind": "api_request"}, []string{"run-1:1", "run-2:1"}},
		{"kind", map[string]any{"kind": "tool_result"}, []string{"run-1:3"}},
		{"subagent", map[string]any{"executor": "sub-1"}, []string{"run-1:2"}},
		{"main session", map[string]any{"executor": ""}, []string{"run-1:1", "run-1:3", "run-2:1"}},
		{"from is inclusive", map[string]any{"from": t0.Add(time.Hour).Format(time.RFC3339)}, []string{"run-1:2", "run-1:3", "run-2:1"}},
		{"to is exclusive", map[string]any{"to": t0.Add(time.Hour).Format(time.RFC3339)}, []string{"run-1:1"}},
		{"from and to in another zone", map[string]any{
			"from": t0.Add(time.Hour).In(time.FixedZone("x", 8*3600)).Format(time.RFC3339),
			"to":   t0.Add(3 * time.Hour).Format(time.RFC3339),
		}, []string{"run-1:2", "run-1:3"}},
	}
	for _, tc := range tests {
		p, err := k.List(ctx, nil, querykind.ListRequest{Filter: tc.filter, Limit: 100})
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got := ids2(p); !slices.Equal(got, tc.want) || p.Total != len(tc.want) {
			t.Errorf("%s = %v total %d, want %v", tc.name, got, p.Total, tc.want)
		}
	}

	rec, err := k.Get(ctx, nil, "run-1:2")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rec["kind"] != "api_error" || rec["executor"] != "sub-1" || rec["status_code"] != 529 || rec["error_class"] != "overloaded" || rec["at"] != t0.Add(time.Hour) {
		t.Errorf("record = %v", rec)
	}
	for _, f := range k.Descriptor().Fields {
		if _, ok := rec[f.Name]; !ok {
			t.Errorf("record has no declared field %q", f.Name)
		}
	}
	for _, id := range []string{"run-1:9", "run-1", "run-1:x", ""} {
		if _, err := k.Get(ctx, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): %v, want ErrNotFound", id, err)
		}
	}
}

// TestDropKindRange checks the day range, the reason filter, the id and the
// record of the drop kind.
func TestDropKindRange(t *testing.T) {
	h := openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	day := func(d int) time.Time { return time.Date(2027, 1, d, 0, 0, 0, 0, time.UTC) }
	drops := []queue.Drop{
		{Day: day(1), Reason: telemetry.DropQueueFull, Count: 3},
		{Day: day(2), Reason: telemetry.DropOversize, Count: 1},
		{Day: day(2), Reason: telemetry.DropWriteFailed, Count: 2},
		{Day: day(4), Reason: telemetry.DropQueueFull, Count: 5},
	}
	if err := store.ApplyDrops(ctx, h, drops); err != nil {
		t.Fatal(err)
	}
	k := kindsByName(t, read.New(h, newCounter()), &fakeCompleter{})["telemetry.drop"]
	at := func(d int, hour int) string { return day(d).Add(time.Duration(hour) * time.Hour).Format(time.RFC3339) }
	local := func(d int, hour int) string {
		return day(d).Add(time.Duration(hour) * time.Hour).In(time.FixedZone("x", 8*3600)).Format(time.RFC3339)
	}

	tests := []struct {
		name   string
		filter map[string]any
		want   []string
	}{
		{"all", nil, []string{"2027-01-01:queue_full", "2027-01-02:oversize", "2027-01-02:write_failed", "2027-01-04:queue_full"}},
		{"from keeps its whole day", map[string]any{"from": at(2, 23)}, []string{"2027-01-02:oversize", "2027-01-02:write_failed", "2027-01-04:queue_full"}},
		{"to keeps its whole day", map[string]any{"to": at(2, 1)}, []string{"2027-01-01:queue_full", "2027-01-02:oversize", "2027-01-02:write_failed"}},
		{"one day", map[string]any{"from": at(2, 12), "to": at(2, 12)}, []string{"2027-01-02:oversize", "2027-01-02:write_failed"}},
		{"days by the UTC date of a local time", map[string]any{"from": local(2, 1), "to": local(2, 1)}, []string{"2027-01-02:oversize", "2027-01-02:write_failed"}},
		{"reason", map[string]any{"reason": "queue_full"}, []string{"2027-01-01:queue_full", "2027-01-04:queue_full"}},
		{"reason and range", map[string]any{"reason": "queue_full", "from": at(2, 0)}, []string{"2027-01-04:queue_full"}},
		{"empty range", map[string]any{"from": at(4, 0), "to": at(1, 0)}, nil},
	}
	for _, tc := range tests {
		p, err := k.List(ctx, nil, querykind.ListRequest{Filter: tc.filter, Limit: 100})
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		if got := ids2(p); !slices.Equal(got, tc.want) || p.Total != len(tc.want) {
			t.Errorf("%s = %v total %d, want %v", tc.name, got, p.Total, tc.want)
		}
	}

	rec, err := k.Get(ctx, nil, "2027-01-02:write_failed")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if rec["day"] != "2027-01-02" || rec["reason"] != "write_failed" || rec["count"] != int64(2) {
		t.Errorf("record = %v", rec)
	}
	for _, id := range []string{"2027-01-03:queue_full", "2027-01-02:oversizee", "2027-01-02", "not-a-day:oversize", "2027-01-02:"} {
		if _, err := k.Get(ctx, nil, id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("Get(%q): %v, want ErrNotFound", id, err)
		}
	}
}

// TestKindsPageWithCursor walks every kind page by page and checks that the
// pages together are the whole list, in order, with Total on every page.
func TestKindsPageWithCursor(t *testing.T) {
	h := openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	var events []queue.Event
	for i := int64(1); i <= 5; i++ {
		events = append(events, queue.Event{
			Sequence: i, Kind: queue.KindToolResult, Time: t0.Add(time.Duration(i) * time.Second),
			Tool: "Bash", ToolUseID: fmt.Sprintf("toolu_%d", i), Result: telemetry.ResultSuccess,
			Command: &telemetry.CommandText{Text: "ls", FullLength: 2},
		})
	}
	mustApply(t, ctx, h, "run-1", events...)
	mustApply(t, ctx, h, "run-2", queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0})
	var drops []queue.Drop
	for i, reason := range []telemetry.DropReason{telemetry.DropOversize, telemetry.DropQueueFull, telemetry.DropNoSequence} {
		drops = append(drops, queue.Drop{Day: t0.AddDate(0, 0, i), Reason: reason, Count: 1})
	}
	if err := store.ApplyDrops(ctx, h, drops); err != nil {
		t.Fatal(err)
	}
	all := kindsByName(t, read.New(h, newCounter()), &fakeCompleter{})
	wantTotal := map[string]int{"telemetry.run": 2, "telemetry.event": 6, "telemetry.command": 5, "telemetry.drop": 3}

	for name, k := range all {
		full := list(t, ctx, k, nil)
		if full.Total != wantTotal[name] || len(full.Items) != wantTotal[name] || full.Next != "" {
			t.Errorf("%s full list: %d items, total %d, next %q; want %d items and no next", name, len(full.Items), full.Total, full.Next, wantTotal[name])
			continue
		}
		var got []querykind.Summary
		cursor := ""
		for pages := 0; ; pages++ {
			if pages > 10 {
				t.Fatalf("%s: cursor never ends", name)
			}
			p, err := k.List(ctx, nil, querykind.ListRequest{Cursor: cursor, Limit: 2})
			if err != nil {
				t.Fatalf("%s page %d: %v", name, pages, err)
			}
			if p.Total != wantTotal[name] || len(p.Items) > 2 {
				t.Errorf("%s page %d: %d items, total %d", name, pages, len(p.Items), p.Total)
			}
			got = append(got, p.Items...)
			if cursor = p.Next; cursor == "" {
				break
			}
		}
		if !slices.Equal(ids2(querykind.Page{Items: got}), ids2(full)) {
			t.Errorf("%s pages = %v, want %v", name, ids2(querykind.Page{Items: got}), ids2(full))
		}
	}
}

func bashEvent(run string, seq int64) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindToolResult, Time: t0.Add(time.Duration(seq) * time.Second),
		Tool: "Bash", ToolUseID: fmt.Sprintf("toolu_%s_%d", run, seq), Result: telemetry.ResultSuccess,
		Command: &telemetry.CommandText{Text: "ls", FullLength: 2},
	}
}

// TestKindsPageStableUnderCleanupAndBackfill reads page one of every kind,
// then deletes the first row (retention cleanup) or inserts a row that sorts
// before the page boundary (back-fill), and checks that the rest of the pages
// are exactly the rows after the boundary: none skipped, none repeated.
func TestKindsPageStableUnderCleanupAndBackfill(t *testing.T) {
	day := func(d int) time.Time { return time.Date(2027, 1, d, 0, 0, 0, 0, time.UTC) }
	backfillRun := func(t *testing.T, ctx context.Context, h *gorm.DB) {
		mustApply(t, ctx, h, "run-0", bashEvent("run-0", 1))
	}
	cases := []struct {
		kind     string
		cleanup  func(ctx context.Context, h *gorm.DB) error
		backfill func(t *testing.T, ctx context.Context, h *gorm.DB)
	}{
		{
			"telemetry.run",
			func(ctx context.Context, h *gorm.DB) error {
				return h.WithContext(ctx).Where("run_id = ?", "run-1").Delete(&store.RunRow{}).Error
			},
			backfillRun,
		},
		{
			"telemetry.event",
			func(ctx context.Context, h *gorm.DB) error {
				return h.WithContext(ctx).Where("run_id = ? AND sequence = ?", "run-1", 1).Delete(&store.RawEventRow{}).Error
			},
			backfillRun,
		},
		{
			"telemetry.command",
			func(ctx context.Context, h *gorm.DB) error {
				return h.WithContext(ctx).Where("run_id = ? AND tool_use_id = ?", "run-1", "toolu_run-1_1").Delete(&store.CommandRow{}).Error
			},
			backfillRun,
		},
		{
			"telemetry.drop",
			func(ctx context.Context, h *gorm.DB) error {
				return h.WithContext(ctx).Where("day = ?", day(1)).Delete(&store.DropCountRow{}).Error
			},
			func(t *testing.T, ctx context.Context, h *gorm.DB) {
				if err := store.ApplyDrops(ctx, h, []queue.Drop{{Day: day(0), Reason: telemetry.DropOversize, Count: 1}}); err != nil {
					t.Fatal(err)
				}
			},
		},
	}
	reasons := []telemetry.DropReason{telemetry.DropOversize, telemetry.DropQueueFull, telemetry.DropNoSequence, telemetry.DropWriteFailed}
	for _, tc := range cases {
		for _, mutation := range []string{"cleanup", "backfill"} {
			t.Run(tc.kind+"/"+mutation, func(t *testing.T) {
				h := openDB(t)
				ctx := tenanttest.Enter(t, t.Context(), tenantA)
				var drops []queue.Drop
				for i, run := range []string{"run-1", "run-2", "run-3", "run-4"} {
					mustApply(t, ctx, h, ids.RunID(run), bashEvent(run, 1), bashEvent(run, 2))
					drops = append(drops, queue.Drop{Day: day(i + 1), Reason: reasons[i], Count: 1})
				}
				if err := store.ApplyDrops(ctx, h, drops); err != nil {
					t.Fatal(err)
				}
				k := kindsByName(t, read.New(h, newCounter()), &fakeCompleter{})[tc.kind]
				full := ids2(list(t, ctx, k, nil))

				first, err := k.List(ctx, nil, querykind.ListRequest{Limit: 2})
				if err != nil || first.Next == "" {
					t.Fatalf("page one: next %q, err %v", first.Next, err)
				}
				if got := ids2(first); !slices.Equal(got, full[:2]) {
					t.Fatalf("page one = %v, want %v", got, full[:2])
				}
				if mutation == "cleanup" {
					if err := tc.cleanup(ctx, h); err != nil {
						t.Fatal(err)
					}
				} else {
					tc.backfill(t, ctx, h)
				}

				var got []string
				cursor := first.Next
				for pages := 0; cursor != ""; pages++ {
					if pages > 10 {
						t.Fatal("cursor never ends")
					}
					p, err := k.List(ctx, nil, querykind.ListRequest{Cursor: cursor, Limit: 2})
					if err != nil {
						t.Fatal(err)
					}
					got = append(got, ids2(p)...)
					cursor = p.Next
				}
				if !slices.Equal(got, full[2:]) {
					t.Errorf("pages after page one = %v, want %v", got, full[2:])
				}
			})
		}
	}
}

// TestInvalidFilterRejected checks that a filter key, value or cursor a kind
// does not accept is ErrInvalidFilter, and that a call without a tenant fails.
func TestInvalidFilterRejected(t *testing.T) {
	h := openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	comp := &fakeCompleter{}
	bad := map[string][]map[string]any{
		"telemetry.run": {
			{"nope": "x"}, {"state": "done"}, {"state": []any{"intact"}}, {"possibly_incomplete": "yes"}, {"run": 5.0},
		},
		"telemetry.event": {
			{"kind": "other"}, {"from": "yesterday"}, {"to": 5.0}, {"executor": true}, {"run": []any{"a", 1.0}},
		},
		"telemetry.command": {
			{"source": "memory"}, {"result": "ok"}, {"from": "2027-01-01T00:00:00Z"}, {"run": map[string]any{}},
		},
		"telemetry.drop": {
			{"reason": "boredom"}, {"from": "2027-01-01"}, {"reason": []any{"oversize"}}, {"run": "r"},
		},
	}
	for name, k := range kindsByName(t, read.New(h, newCounter()), comp) {
		for _, f := range bad[name] {
			if _, err := k.List(ctx, nil, querykind.ListRequest{Filter: f, Limit: 10}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("%s List(%v): %v, want ErrInvalidFilter", name, f, err)
			}
		}
		cursors := []string{"!!!", "bm9wZQ", "by0x"}
		for _, s := range []string{`[]`, `{"k":1}`, `[1]`, `["a","b","c"]`} {
			cursors = append(cursors, base64.RawURLEncoding.EncodeToString([]byte(s)))
		}
		for _, c := range cursors {
			if _, err := k.List(ctx, nil, querykind.ListRequest{Cursor: c, Limit: 10}); !errors.Is(err, querykind.ErrInvalidFilter) {
				t.Errorf("%s List with cursor %q: %v, want ErrInvalidFilter", name, c, err)
			}
		}
		if _, err := k.List(t.Context(), nil, querykind.ListRequest{Limit: 10}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s List without tenant: %v, want ErrNoTenantInContext", name, err)
		}
		if _, err := k.Get(t.Context(), nil, "x:1"); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s Get without tenant: %v, want ErrNoTenantInContext", name, err)
		}
	}
	if calls := comp.called(); len(calls) != 0 {
		t.Errorf("the completer was called %v for refused requests, want never", calls)
	}
}

// TestCommandKindCompletesBeforeReading checks that the command kind calls
// the completer with the filtered runs, with every pending run without a
// filter, and with the run of the id in Get, before it reads; that commands
// the completer adds are in the result; and that it runs with a nil tx.
func TestCommandKindCompletesBeforeReading(t *testing.T) {
	h := openDB(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantA)
	mustApply(t, ctx, h, "run-1", queue.Event{
		Sequence: 1, Kind: queue.KindToolResult, Time: t0, Tool: "Bash", ToolUseID: "toolu_1",
		Result: telemetry.ResultSuccess, Command: &telemetry.CommandText{Text: "ls", FullLength: 2},
	})
	mustApply(t, ctx, h, "run-2", queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0})
	mustApply(t, ctx, h, "run-3", queue.Event{Sequence: 1, Kind: queue.KindAPIRequest, Time: t0})
	if err := store.Complete(ctx, h, "run-3", telemetry.StateIntact); err != nil {
		t.Fatal(err)
	}

	comp := &fakeCompleter{}
	comp.act = func(ctx context.Context, runs []ids.RunID) {
		if !slices.Contains(runs, "run-2") {
			return
		}
		cmd := telemetry.Command{
			ToolUseID: "toolu_t", At: t0.Add(time.Second), CommandText: telemetry.CommandText{Text: "make", FullLength: 4},
			Result: telemetry.ResultSuccess, Source: telemetry.SourceTranscript,
		}
		if _, err := store.AddTranscriptCommands(ctx, h, "run-2", []telemetry.Command{cmd}, 1000); err != nil {
			t.Errorf("AddTranscriptCommands: %v", err)
		}
	}
	k := kindsByName(t, read.New(h, newCounter()), comp)["telemetry.command"]

	p := list(t, ctx, k, map[string]any{"run": "run-2"})
	if !slices.Equal(ids2(p), []string{"run-2:toolu_t"}) {
		t.Errorf("commands of run-2 = %v, want the one the completer added", ids2(p))
	}
	if got := comp.called(); len(got) != 1 || !slices.Equal(got[0], []ids.RunID{"run-2"}) {
		t.Errorf("completer calls with a run filter = %v, want [[run-2]]", got)
	}

	list(t, ctx, k, map[string]any{"run": []any{"run-1", "run-3"}})
	if got := comp.called(); len(got) != 2 || !slices.Equal(got[1], []ids.RunID{"run-1", "run-3"}) {
		t.Errorf("completer calls after a run list = %v", got)
	}

	p = list(t, ctx, k, nil)
	if got := comp.called(); len(got) != 3 || !slices.Equal(got[2], []ids.RunID{"run-1", "run-2"}) {
		t.Errorf("completer call without a filter = %v, want the pending runs run-1 and run-2", got)
	}
	if !slices.Equal(ids2(p), []string{"run-1:toolu_1", "run-2:toolu_t"}) {
		t.Errorf("commands = %v", ids2(p))
	}
	if p.Items[1].Title != "make" || p.Items[1].Status != "success" {
		t.Errorf("summary = %+v", p.Items[1])
	}

	rec, err := k.Get(ctx, nil, "run-2:toolu_t")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got := comp.called(); len(got) != 4 || !slices.Equal(got[3], []ids.RunID{"run-2"}) {
		t.Errorf("completer calls after Get = %v", got)
	}
	if rec["text"] != "make" || rec["full_length"] != 4 || rec["truncated"] != false || rec["source"] != "transcript" {
		t.Errorf("record = %v", rec)
	}
	for _, f := range k.Descriptor().Fields {
		if _, ok := rec[f.Name]; !ok {
			t.Errorf("record has no declared field %q", f.Name)
		}
	}
	if _, err := k.Get(ctx, nil, "run-2:nope"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get unknown command: %v, want ErrNotFound", err)
	}
	before := len(comp.called())
	if _, err := k.Get(ctx, nil, "nocolon"); !errors.Is(err, querykind.ErrNotFound) {
		t.Errorf("Get malformed id: %v, want ErrNotFound", err)
	}
	if len(comp.called()) != before {
		t.Error("the completer was called for a malformed id")
	}
}
