package store_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

func applyDrops(t *testing.T, ctx context.Context, h *gorm.DB, drops ...queue.Drop) {
	t.Helper()
	if err := store.ApplyDrops(ctx, h, drops); err != nil {
		t.Fatalf("ApplyDrops: %v", err)
	}
}

func runDetails(t *testing.T, ctx context.Context, h *gorm.DB, runs ...ids.RunID) map[ids.RunID]telemetry.RunDetail {
	t.Helper()
	got, err := store.RunDetails(ctx, h, runs)
	if err != nil {
		t.Fatalf("RunDetails(%v): %v", runs, err)
	}
	return got
}

func commands(t *testing.T, ctx context.Context, h *gorm.DB, runs ...ids.RunID) map[ids.RunID]telemetry.RunCommands {
	t.Helper()
	got, err := store.Commands(ctx, h, runs)
	if err != nil {
		t.Fatalf("Commands(%v): %v", runs, err)
	}
	return got
}

// countQueries returns a function reporting how many query statements ran on
// h since countQueries was called.
func countQueries(t *testing.T, h *gorm.DB) func() int {
	t.Helper()
	n := 0
	if err := h.Callback().Query().After("gorm:query").Register("store_test:count", func(*gorm.DB) { n++ }); err != nil {
		t.Fatalf("register query counter: %v", err)
	}
	return func() int { return n }
}

func modelUsage(model string, exec telemetry.Executor, input int64, cost money.MicroUSD, requests, errs int64) telemetry.ModelUsage {
	return telemetry.ModelUsage{
		Model: model, Executor: exec,
		Tokens:       telemetry.Tokens{Input: input, Output: 2 * input, CacheRead: 3 * input, CacheWrite: 4 * input},
		CostMicroUSD: cost, Requests: requests, Errors: errs,
	}
}

// TestRunDetailUnknown checks that RunDetail of a run without a row, also of
// a run only another tenant has, is telemetry.ErrUnknownRun, while a run known
// only from a drop is answered.
func TestRunDetailUnknown(t *testing.T) {
	h := openDB(t)
	a, b := enter(t, tenantA), enter(t, tenantB)
	apply(t, a, h, "run-1", request(1, t0, "", "opus", 1, 1))
	applyDrops(t, a, h, queue.Drop{Run: "run-dropped", Day: t0, Reason: telemetry.DropQueueFull, Count: 1})

	for _, c := range []struct {
		name string
		ctx  context.Context
		run  ids.RunID
	}{
		{"never seen", a, "run-x"},
		{"other tenant's", b, "run-1"},
	} {
		d, err := store.RunDetail(c.ctx, h, c.run)
		if !errors.Is(err, telemetry.ErrUnknownRun) || !reflect.DeepEqual(d, telemetry.RunDetail{}) {
			t.Errorf("RunDetail of the %s run = %+v, %v; want telemetry.ErrUnknownRun", c.name, d, err)
		}
	}
	d, err := store.RunDetail(a, h, "run-dropped")
	want := telemetry.RunDetail{Run: "run-dropped", State: telemetry.StatePending, PossiblyIncomplete: true}
	if err != nil || !reflect.DeepEqual(d, want) {
		t.Errorf("RunDetail of a run known from a drop = %+v, %v; want %+v", d, err, want)
	}
}

// TestRunDetailsBatchAndDuplicates checks that RunDetails answers every known
// run once, leaves unknown runs out, orders models by model then executor and
// tools by tool, agrees with RunDetail, and reads each table once.
func TestRunDetailsBatchAndDuplicates(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	apply(t, ctx, h, "run-1", sampleEvents()...)
	apply(t, ctx, h, "run-1",
		request(9, t0.Add(9*time.Second), "agent-1", "opus", 3, 30),
		toolResult(10, t0.Add(10*time.Second), "", "Edit", "toolu_4", telemetry.ResultFailure, 7),
	)
	apply(t, ctx, h, "run-2", request(1, t0, "", "sonnet", 2, 20))
	complete(t, ctx, h, "run-2", telemetry.StateFilled)
	if err := store.MarkPossiblyIncomplete(ctx, h, []ids.RunID{"run-2", "run-3"}); err != nil {
		t.Fatalf("MarkPossiblyIncomplete: %v", err)
	}
	want := map[ids.RunID]telemetry.RunDetail{
		"run-1": {
			Run: "run-1", State: telemetry.StatePending,
			Models: []telemetry.ModelUsage{
				modelUsage("haiku", "agent-1", 5, 200, 1, 0),
				modelUsage("opus", "", 30, 4000, 2, 1),
				modelUsage("opus", "agent-1", 3, 30, 1, 0),
			},
			Tools: []telemetry.ToolUsage{
				{Tool: "Bash", Calls: 3, Failures: 1, TotalDurationMs: 60},
				{Tool: "Edit", Calls: 1, Failures: 1, TotalDurationMs: 7},
				{Tool: "Read", Calls: 1, TotalDurationMs: 3},
			},
		},
		"run-2": {
			Run: "run-2", State: telemetry.StateFilled, PossiblyIncomplete: true,
			Models: []telemetry.ModelUsage{modelUsage("sonnet", "", 2, 20, 1, 0)},
		},
		"run-3": {Run: "run-3", State: telemetry.StatePending, PossiblyIncomplete: true},
	}

	queries := countQueries(t, h)
	got := runDetails(t, ctx, h, "run-3", "run-x", "run-1", "run-2", "run-1")
	if n := queries(); n != 3 {
		t.Errorf("RunDetails of four runs made %d queries, want 3: one per table", n)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RunDetails:\n got %+v\nwant %+v", got, want)
	}
	for run, w := range want {
		if d, err := store.RunDetail(ctx, h, run); err != nil || !reflect.DeepEqual(d, w) {
			t.Errorf("RunDetail(%s) = %+v, %v; want %+v", run, d, err, w)
		}
	}
	for _, runs := range [][]ids.RunID{nil, {"run-x", "run-y"}} {
		if got := runDetails(t, ctx, h, runs...); got == nil || len(got) != 0 {
			t.Errorf("RunDetails(%v) = %#v, want an empty map", runs, got)
		}
	}
}

// TestRunDetailAfterCleanup checks that after DeleteExpired the run details
// and commands of the cleaned run are unchanged except that EventsExpired is
// set, and that a pending run's details do not change.
func TestRunDetailAfterCleanup(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	apply(t, ctx, h, "run-final", sampleEvents()...)
	apply(t, ctx, h, "run-pending", sampleEvents()...)
	complete(t, ctx, h, "run-final", telemetry.StateIntact)
	prior := runDetails(t, ctx, h, "run-final", "run-pending")
	priorCommands := commands(t, ctx, h, "run-final", "run-pending")
	if d := prior["run-final"]; len(d.Models) == 0 || len(d.Tools) == 0 || d.EventsExpired {
		t.Fatalf("detail before cleanup %+v, want usage and no expired flag", d)
	}

	if n, err := store.DeleteExpired(ctx, h, t0.Add(time.Hour), 100); err != nil || n != len(sampleEvents()) {
		t.Fatalf("DeleteExpired = %d, %v; want %d", n, err, len(sampleEvents()))
	}

	want := prior
	final := want["run-final"]
	final.EventsExpired = true
	want["run-final"] = final
	if got := runDetails(t, ctx, h, "run-final", "run-pending"); !reflect.DeepEqual(got, want) {
		t.Errorf("RunDetails after cleanup:\n got %+v\nwant %+v", got, want)
	}
	if d, err := store.RunDetail(ctx, h, "run-final"); err != nil || !reflect.DeepEqual(d, final) {
		t.Errorf("RunDetail after cleanup = %+v, %v; want %+v", d, err, final)
	}
	if got := commands(t, ctx, h, "run-final", "run-pending"); !reflect.DeepEqual(got, priorCommands) {
		t.Errorf("commands after cleanup:\n got %+v\nwant %+v", got, priorCommands)
	}
}

// TestCommandsOrderedByTimeThenID checks that Commands gives each known run
// its stored state and its commands from both sources ordered by time then
// tool-use id, an empty list for a run without commands, and leaves unknown
// runs out.
func TestCommandsOrderedByTimeThenID(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	apply(t, ctx, h, "run-1",
		bash(1, at(2000), "", "toolu_b", "make", telemetry.ResultSuccess),
		bash(2, at(500), "agent-1", "toolu_z", "ls", telemetry.ResultFailure),
		bash(3, at(2000), "", "toolu_a", "pwd", telemetry.ResultSuccess),
		bash(4, at(1000), "", "toolu_c", "go vet", telemetry.ResultUnknown),
		request(5, at(3000), "", "opus", 1, 1),
	)
	fromTranscript := transcript("toolu_t", "git status")
	fromTranscript.At, fromTranscript.Executor = at(1500), "agent-2"
	if _, err := store.AddTranscriptCommands(ctx, h, "run-1", []telemetry.Command{fromTranscript}, commandLimit); err != nil {
		t.Fatalf("AddTranscriptCommands: %v", err)
	}
	complete(t, ctx, h, "run-1", telemetry.StateFilled)
	apply(t, ctx, h, "run-2", request(1, t0, "", "opus", 1, 1))

	cmd := func(id string, ms int, exec telemetry.Executor, text string, res telemetry.Result, src telemetry.Source) telemetry.Command {
		return telemetry.Command{
			ToolUseID: id, At: at(ms), CommandText: telemetry.CommandText{Text: text, FullLength: len(text)},
			Result: res, Executor: exec, Source: src,
		}
	}
	want := map[ids.RunID]telemetry.RunCommands{
		"run-1": {Run: "run-1", State: telemetry.StateFilled, Commands: []telemetry.Command{
			cmd("toolu_z", 500, "agent-1", "ls", telemetry.ResultFailure, telemetry.SourceTelemetry),
			cmd("toolu_c", 1000, "", "go vet", telemetry.ResultUnknown, telemetry.SourceTelemetry),
			cmd("toolu_t", 1500, "agent-2", "git status", telemetry.ResultUnknown, telemetry.SourceTranscript),
			cmd("toolu_a", 2000, "", "pwd", telemetry.ResultSuccess, telemetry.SourceTelemetry),
			cmd("toolu_b", 2000, "", "make", telemetry.ResultSuccess, telemetry.SourceTelemetry),
		}},
		"run-2": {Run: "run-2", State: telemetry.StatePending, Commands: []telemetry.Command{}},
	}
	if got := commands(t, ctx, h, "run-2", "run-1", "run-x", "run-1"); !reflect.DeepEqual(got, want) {
		t.Errorf("Commands:\n got %+v\nwant %+v", got, want)
	}
	if got := commands(t, ctx, h); got == nil || len(got) != 0 {
		t.Errorf("Commands of no runs = %#v, want an empty map", got)
	}
}

// TestDropCountsDayRange checks that DropCounts returns the counts of the UTC
// days of from to to, inclusive, whatever the zone and time of day of the
// bounds, ordered by day then reason.
func TestDropCountsDayRange(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	day := func(d int) time.Time { return time.Date(2027, 1, d, 0, 0, 0, 0, time.UTC) }
	utc8 := time.FixedZone("UTC+8", 8*60*60)
	applyDrops(t, ctx, h,
		queue.Drop{Day: day(1).Add(-time.Nanosecond), Reason: telemetry.DropQueueFull, Count: 1},
		queue.Drop{Day: day(1), Reason: telemetry.DropWriteFailed, Count: 2},
		queue.Drop{Day: day(2).Add(-time.Nanosecond), Reason: telemetry.DropQueueFull, Count: 3},
		queue.Drop{Day: day(2), Reason: telemetry.DropOversize, Count: 4},
		queue.Drop{Day: day(2), Reason: telemetry.DropNoSequence, Count: 7},
		queue.Drop{Day: day(3), Reason: telemetry.DropUnknownRun, Count: 5},
		queue.Drop{Day: day(4), Reason: telemetry.DropQueueFull, Count: 6},
	)
	dec31 := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	all := []telemetry.DropCount{
		{Day: dec31, Reason: telemetry.DropQueueFull, Count: 1},
		{Day: day(1), Reason: telemetry.DropQueueFull, Count: 3},
		{Day: day(1), Reason: telemetry.DropWriteFailed, Count: 2},
		{Day: day(2), Reason: telemetry.DropNoSequence, Count: 7},
		{Day: day(2), Reason: telemetry.DropOversize, Count: 4},
		{Day: day(3), Reason: telemetry.DropUnknownRun, Count: 5},
		{Day: day(4), Reason: telemetry.DropQueueFull, Count: 6},
	}
	for _, c := range []struct {
		name     string
		from, to time.Time
		want     []telemetry.DropCount
	}{
		{"every day", dec31, day(4), all},
		{"bounds in UTC+8 whose local days are a day later", day(1).Add(23 * time.Hour).In(utc8), day(3).Add(-time.Minute).In(utc8), all[1:5]},
		{"last instant of a day to midnight", day(1).Add(-time.Nanosecond), day(1), all[:3]},
		{"one day from noon to noon", day(3).Add(12 * time.Hour), day(3).Add(13 * time.Hour), all[5:6]},
		{"from after to", day(4), day(1), []telemetry.DropCount{}},
		{"days without drops", day(5), day(9), []telemetry.DropCount{}},
	} {
		got, err := store.DropCounts(ctx, h, c.from, c.to)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: DropCounts(%v, %v) = %+v, %v; want %+v", c.name, c.from, c.to, got, err, c.want)
		}
	}
}

// TestReadsRequireTenant checks that every read refuses a context without a
// tenant with tenant.ErrNoTenantInContext and that one tenant's reads see
// none of another tenant's rows.
func TestReadsRequireTenant(t *testing.T) {
	h := openDB(t)
	a, b := enter(t, tenantA), enter(t, tenantB)
	apply(t, a, h, "run-1", sampleEvents()...)
	applyDrops(t, a, h, queue.Drop{Run: "run-1", Day: t0, Reason: telemetry.DropQueueFull, Count: 1})
	runs := []ids.RunID{"run-1"}

	type result struct {
		found int
		err   error
	}
	reads := map[string]func(ctx context.Context) result{
		"RunDetail": func(ctx context.Context) result {
			_, err := store.RunDetail(ctx, h, "run-1")
			if err == nil {
				return result{found: 1}
			}
			if errors.Is(err, telemetry.ErrUnknownRun) {
				err = nil
			}
			return result{err: err}
		},
		"RunDetails": func(ctx context.Context) result {
			got, err := store.RunDetails(ctx, h, runs)
			return result{len(got), err}
		},
		"Commands": func(ctx context.Context) result {
			got, err := store.Commands(ctx, h, runs)
			return result{len(got), err}
		},
		"DropCounts": func(ctx context.Context) result {
			got, err := store.DropCounts(ctx, h, t0, t0)
			return result{len(got), err}
		},
	}
	for name, call := range reads {
		if r := call(t.Context()); !errors.Is(r.err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: %v, want tenant.ErrNoTenantInContext", name, r.err)
		}
		if r := call(b); r != (result{}) {
			t.Errorf("%s under tenant B = %+v, want nothing found and no error", name, r)
		}
		if r := call(a); r != (result{found: 1}) {
			t.Errorf("%s under tenant A = %+v, want one found", name, r)
		}
	}
}
