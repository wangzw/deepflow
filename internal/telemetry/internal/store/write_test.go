package store_test

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/migrations"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

const (
	tenantA tenant.ID = "tenant-a"
	tenantB tenant.ID = "tenant-b"

	commandLimit = 64
)

var t0 = time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)

// openDB returns a handle on a fresh database with telemetry's migrations
// applied and speed's tenant plugin installed.
func openDB(t *testing.T) *gorm.DB {
	t.Helper()
	tables := core.Module{Name: telemetry.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	return dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true}, catalog.Module(), tables).DB()
}

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), id)
}

// tables holds every row of telemetry's tables one tenant sees.
type tables struct {
	Runs     []store.RunRow
	Events   []store.RawEventRow
	Commands []store.CommandRow
	Models   []store.ModelUsageRow
	Tools    []store.ToolUsageRow
	Drops    []store.DropCountRow
}

func (s tables) rows() int {
	return len(s.Runs) + len(s.Events) + len(s.Commands) + len(s.Models) + len(s.Tools) + len(s.Drops)
}

func read(t *testing.T, ctx context.Context, h *gorm.DB) tables {
	t.Helper()
	h = h.WithContext(ctx)
	var s tables
	for _, q := range []struct {
		dest  any
		order string
	}{
		{&s.Runs, "run_id"},
		{&s.Events, "run_id, sequence"},
		{&s.Commands, "run_id, tool_use_id"},
		{&s.Models, "run_id, model, executor"},
		{&s.Tools, "run_id, tool"},
		{&s.Drops, "day, reason"},
	} {
		if err := h.Order(q.order).Find(q.dest).Error; err != nil {
			t.Fatalf("read %T: %v", q.dest, err)
		}
	}
	return s
}

// countAll counts the rows of every telemetry table across tenants.
func countAll(t *testing.T, h *gorm.DB) int64 {
	t.Helper()
	var total int64
	for _, table := range []string{
		"telemetry_runs", "telemetry_raw_events", "telemetry_commands",
		"telemetry_model_usage", "telemetry_tool_usage", "telemetry_drop_counts",
	} {
		var n int64
		if err := h.Raw("SELECT count(*) FROM " + table).Scan(&n).Error; err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		total += n
	}
	return total
}

func applyLimit(t *testing.T, ctx context.Context, h *gorm.DB, run ids.RunID, limit int, events ...queue.Event) store.Applied {
	t.Helper()
	id, _ := tenant.FromContext(ctx)
	got, err := store.ApplyBatch(ctx, h, queue.Batch{Tenant: id, Run: run, Events: events}, limit)
	if err != nil {
		t.Fatalf("ApplyBatch(%s): %v", run, err)
	}
	return got
}

func apply(t *testing.T, ctx context.Context, h *gorm.DB, run ids.RunID, events ...queue.Event) store.Applied {
	t.Helper()
	return applyLimit(t, ctx, h, run, commandLimit, events...)
}

func complete(t *testing.T, ctx context.Context, h *gorm.DB, run ids.RunID, state telemetry.CompletionState) {
	t.Helper()
	if err := store.Complete(ctx, h, run, state); err != nil {
		t.Fatalf("Complete(%s, %s): %v", run, state, err)
	}
}

func request(seq int64, at time.Time, exec telemetry.Executor, model string, input int64, cost money.MicroUSD) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindAPIRequest, Time: at, Executor: exec, Model: model,
		Tokens: telemetry.Tokens{Input: input, Output: 2 * input, CacheRead: 3 * input, CacheWrite: 4 * input}, CostMicroUSD: cost,
		DurationMs: 1000,
	}
}

func apiError(seq int64, at time.Time, exec telemetry.Executor, model string) queue.Event {
	return queue.Event{Sequence: seq, Kind: queue.KindAPIError, Time: at, Executor: exec, Model: model, StatusCode: 529, Attempt: 1}
}

func toolResult(seq int64, at time.Time, exec telemetry.Executor, tool, id string, res telemetry.Result, ms int64) queue.Event {
	return queue.Event{
		Sequence: seq, Kind: queue.KindToolResult, Time: at, Executor: exec, Tool: tool, ToolUseID: id, Result: res, DurationMs: ms,
	}
}

func bash(seq int64, at time.Time, exec telemetry.Executor, id, text string, res telemetry.Result) queue.Event {
	e := toolResult(seq, at, exec, "Bash", id, res, 20)
	e.Command = &telemetry.CommandText{Text: text, FullLength: len(text)}
	return e
}

func transcript(id, text string) telemetry.Command {
	return telemetry.Command{
		ToolUseID: id, At: t0, CommandText: telemetry.CommandText{Text: text, FullLength: len(text)},
		Result: telemetry.ResultUnknown, Source: telemetry.SourceTranscript,
	}
}

// sampleEvents returns eight events of one run: requests, an error and tool
// results of the main session and a subagent, two Bash commands with a
// tool-use id and one without.
func sampleEvents() []queue.Event {
	const sub telemetry.Executor = "agent-1"
	at := func(s int) time.Time { return t0.Add(time.Duration(s) * time.Second) }
	noID := bash(8, at(8), "", "", "echo lost", telemetry.ResultSuccess)
	return []queue.Event{
		request(1, at(1), "", "opus", 10, 1500),
		bash(2, at(2), "", "toolu_1", "go test ./...", telemetry.ResultSuccess),
		request(3, at(3), sub, "haiku", 5, 200),
		apiError(4, at(4), "", "opus"),
		toolResult(5, at(5), sub, "Read", "toolu_2", telemetry.ResultSuccess, 3),
		bash(6, at(6), sub, "toolu_3", "make build", telemetry.ResultFailure),
		request(7, at(7), "", "opus", 20, 2500),
		noID,
	}
}

// TestApplyBatchDuplicateAndOutOfOrder checks that applying the same events
// twice, reversed, or split over overlapping batches stores the same raw
// events, commands and summary as applying them once.
func TestApplyBatchDuplicateAndOutOfOrder(t *testing.T) {
	const run ids.RunID = "run-1"
	events := sampleEvents()
	reversed := slices.Clone(events)
	slices.Reverse(reversed)

	once := openDB(t)
	ctx := enter(t, tenantA)
	if got, want := apply(t, ctx, once, run, events...), (store.Applied{Events: 8, Commands: 2}); got != want {
		t.Errorf("ApplyBatch = %+v, want %+v", got, want)
	}
	want := read(t, ctx, once)
	if len(want.Runs) != 1 || len(want.Events) != 8 || len(want.Commands) != 2 || len(want.Models) != 2 || len(want.Tools) != 2 {
		t.Fatalf("applied once: %d runs, %d events, %d commands, %d model rows, %d tool rows; want 1, 8, 2, 2, 2",
			len(want.Runs), len(want.Events), len(want.Commands), len(want.Models), len(want.Tools))
	}
	if at := want.Runs[0].LastEventAt; at == nil || !at.Equal(t0.Add(8*time.Second)) {
		t.Errorf("latest event time %v, want %v", at, t0.Add(8*time.Second))
	}

	for name, batches := range map[string][][]queue.Event{
		"twice":    {events, events},
		"reversed": {reversed},
		"split":    {events[4:], reversed[3:], append(slices.Clone(events[:3]), events[:5]...)},
	} {
		t.Run(name, func(t *testing.T) {
			h := openDB(t)
			var last store.Applied
			for _, b := range batches {
				last = apply(t, ctx, h, run, b...)
			}
			if repeated := (store.Applied{Duplicates: 8}); name == "twice" && last != repeated {
				t.Errorf("repeated ApplyBatch = %+v, want %+v", last, repeated)
			}
			if got := read(t, ctx, h); !reflect.DeepEqual(got, want) {
				t.Errorf("tables differ from one application:\n got %+v\nwant %+v", got, want)
			}
		})
	}
}

// TestSummaryEqualsRecomputed checks that after random batches with repeats
// the stored summary equals the sums recomputed from the stored raw events.
func TestSummaryEqualsRecomputed(t *testing.T) {
	rng := rand.New(rand.NewPCG(84, 3))
	runs := []ids.RunID{"run-1", "run-2"}
	executors := []telemetry.Executor{"", "agent-1", "agent-2"}
	models := []string{"opus", "haiku"}
	tools := []string{"Bash", "Read", "Edit"}
	results := []telemetry.Result{telemetry.ResultSuccess, telemetry.ResultFailure, telemetry.ResultUnknown}
	pool := map[ids.RunID][]queue.Event{}
	for _, run := range runs {
		for seq := int64(1); seq <= 40; seq++ {
			at := t0.Add(time.Duration(seq) * time.Second)
			exec := executors[rng.IntN(len(executors))]
			var e queue.Event
			switch rng.IntN(3) {
			case 0:
				e = request(seq, at, exec, models[rng.IntN(len(models))], rng.Int64N(1000), money.MicroUSD(rng.Int64N(5000)))
			case 1:
				e = apiError(seq, at, exec, models[rng.IntN(len(models))])
			default:
				e = toolResult(seq, at, exec, tools[rng.IntN(len(tools))], "", results[rng.IntN(len(results))], rng.Int64N(2000))
			}
			pool[run] = append(pool[run], e)
		}
	}

	h := openDB(t)
	ctx := enter(t, tenantA)
	offered := map[ids.RunID]map[int64]bool{}
	for range 60 {
		run := runs[rng.IntN(len(runs))]
		batch := make([]queue.Event, 1+rng.IntN(8))
		for i := range batch {
			batch[i] = pool[run][rng.IntN(len(pool[run]))]
			if offered[run] == nil {
				offered[run] = map[int64]bool{}
			}
			offered[run][batch[i].Sequence] = true
		}
		apply(t, ctx, h, run, batch...)
	}

	s := read(t, ctx, h)
	type modelKey struct {
		run      ids.RunID
		model    string
		executor telemetry.Executor
	}
	type toolKey struct {
		run  ids.RunID
		tool string
	}
	wantModels, wantTools := map[modelKey]store.ModelUsageRow{}, map[toolKey]store.ToolUsageRow{}
	stored := map[ids.RunID]int{}
	for _, e := range s.Events {
		stored[e.RunID]++
		switch e.Kind {
		case queue.KindAPIRequest, queue.KindAPIError:
			k := modelKey{e.RunID, e.ModelName, e.Executor}
			m := wantModels[k]
			m.Model, m.RunID, m.ModelName, m.Executor = tenant.Model{TenantID: tenantA}, e.RunID, e.ModelName, e.Executor
			if e.Kind == queue.KindAPIError {
				m.Errors++
			} else {
				m.Requests++
				m.InputTokens += e.InputTokens
				m.OutputTokens += e.OutputTokens
				m.CacheReadTokens += e.CacheReadTokens
				m.CacheWriteTokens += e.CacheWriteTokens
				m.CostMicroUSD += e.CostMicroUSD
			}
			wantModels[k] = m
		case queue.KindToolResult:
			k := toolKey{e.RunID, e.Tool}
			u := wantTools[k]
			u.Model, u.RunID, u.Tool = tenant.Model{TenantID: tenantA}, e.RunID, e.Tool
			u.Calls++
			if e.Result == telemetry.ResultFailure {
				u.Failures++
			}
			u.TotalDurationMs += e.DurationMs
			wantTools[k] = u
		}
	}
	for _, run := range runs {
		if stored[run] != len(offered[run]) {
			t.Errorf("run %s: %d raw events stored, %d distinct offered", run, stored[run], len(offered[run]))
		}
	}
	gotModels, gotTools := map[modelKey]store.ModelUsageRow{}, map[toolKey]store.ToolUsageRow{}
	for _, m := range s.Models {
		gotModels[modelKey{m.RunID, m.ModelName, m.Executor}] = m
	}
	for _, u := range s.Tools {
		gotTools[toolKey{u.RunID, u.Tool}] = u
	}
	if !reflect.DeepEqual(gotModels, wantModels) {
		t.Errorf("model usage:\n got %+v\nwant %+v", gotModels, wantModels)
	}
	if !reflect.DeepEqual(gotTools, wantTools) {
		t.Errorf("tool usage:\n got %+v\nwant %+v", gotTools, wantTools)
	}
}

type commandView struct {
	Run       ids.RunID
	ToolUseID string
	Text      string
	Full      int
	Result    telemetry.Result
	Source    telemetry.Source
}

func commandViews(rows []store.CommandRow) []commandView {
	views := make([]commandView, len(rows))
	for i, r := range rows {
		views[i] = commandView{r.RunID, r.ToolUseID, r.Text, r.FullLength, r.Result, r.Source}
	}
	return views
}

// TestCommandDedupeTranscriptFirst checks that a command recorded from a
// transcript first keeps that source when its telemetry event arrives, and a
// command recorded from telemetry first keeps source telemetry.
func TestCommandDedupeTranscriptFirst(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	event := bash(1, t0, "", "toolu_1", "make test", telemetry.ResultSuccess)
	cmd := transcript("toolu_1", "make test")

	if n, err := store.AddTranscriptCommands(ctx, h, "run-1", []telemetry.Command{cmd}, commandLimit); err != nil || n != 1 {
		t.Fatalf("AddTranscriptCommands(run-1) = %d, %v; want 1", n, err)
	}
	if got, want := apply(t, ctx, h, "run-1", event), (store.Applied{Events: 1}); got != want {
		t.Errorf("ApplyBatch after the transcript = %+v, want %+v", got, want)
	}
	if got, want := apply(t, ctx, h, "run-2", event), (store.Applied{Events: 1, Commands: 1}); got != want {
		t.Errorf("ApplyBatch before the transcript = %+v, want %+v", got, want)
	}
	if n, err := store.AddTranscriptCommands(ctx, h, "run-2", []telemetry.Command{cmd}, commandLimit); err != nil || n != 0 {
		t.Errorf("AddTranscriptCommands(run-2) = %d, %v; want 0", n, err)
	}

	s := read(t, ctx, h)
	want := []commandView{
		{"run-1", "toolu_1", "make test", 9, telemetry.ResultUnknown, telemetry.SourceTranscript},
		{"run-2", "toolu_1", "make test", 9, telemetry.ResultSuccess, telemetry.SourceTelemetry},
	}
	if got := commandViews(s.Commands); !reflect.DeepEqual(got, want) {
		t.Errorf("commands:\n got %+v\nwant %+v", got, want)
	}
	for _, u := range s.Tools {
		if u.Calls != 1 {
			t.Errorf("run %s: %d Bash calls, want 1 (transcript commands stay out of the summary)", u.RunID, u.Calls)
		}
	}
}

// TestCommandTextLimitGuard checks that a command text over the limit is cut
// on a character boundary with its full length kept, on both write paths, and
// that a text at the limit is unchanged.
func TestCommandTextLimitGuard(t *testing.T) {
	const limit = 8
	const long = "abc€€€" // 12 bytes; byte 8 is inside the second €.
	h := openDB(t)
	ctx := enter(t, tenantA)
	cut := bash(1, t0, "", "toolu_1", long, telemetry.ResultSuccess)
	exact := bash(2, t0, "", "toolu_2", "abcdefgh", telemetry.ResultSuccess)
	shortened := bash(3, t0, "", "toolu_3", long, telemetry.ResultSuccess)
	shortened.Command.FullLength = 5000
	applyLimit(t, ctx, h, "run-1", limit, cut, exact, shortened)
	cmd := transcript("toolu_4", long)
	cmd.FullLength = 0
	if _, err := store.AddTranscriptCommands(ctx, h, "run-1", []telemetry.Command{cmd}, limit); err != nil {
		t.Fatalf("AddTranscriptCommands: %v", err)
	}

	want := []commandView{
		{"run-1", "toolu_1", "abc€", 12, telemetry.ResultSuccess, telemetry.SourceTelemetry},
		{"run-1", "toolu_2", "abcdefgh", 8, telemetry.ResultSuccess, telemetry.SourceTelemetry},
		{"run-1", "toolu_3", "abc€", 5000, telemetry.ResultSuccess, telemetry.SourceTelemetry},
		{"run-1", "toolu_4", "abc€", 12, telemetry.ResultUnknown, telemetry.SourceTranscript},
	}
	if got := commandViews(read(t, ctx, h).Commands); !reflect.DeepEqual(got, want) {
		t.Errorf("commands:\n got %+v\nwant %+v", got, want)
	}
}

type runView struct {
	Run                ids.RunID
	State              telemetry.CompletionState
	PossiblyIncomplete bool
	EventsExpired      bool
}

func runViews(rows []store.RunRow) []runView {
	views := make([]runView, len(rows))
	for i, r := range rows {
		views[i] = runView{r.RunID, r.State, r.PossiblyIncomplete, r.EventsExpired}
	}
	return views
}

// TestApplyDropsMarksRuns checks that drop counts add up per UTC day and
// reason across calls, and that a drop naming a run marks it possibly
// incomplete, creating a pending row or leaving a final state as it is.
func TestApplyDropsMarksRuns(t *testing.T) {
	day1 := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	day2 := day1.AddDate(0, 0, 1)
	h := openDB(t)
	ctx := enter(t, tenantA)
	apply(t, ctx, h, "run-2", request(1, t0, "", "opus", 1, 1))
	complete(t, ctx, h, "run-2", telemetry.StateIntact)

	if err := store.ApplyDrops(ctx, h, []queue.Drop{
		{Tenant: tenantA, Run: "run-1", Day: day1.Add(10 * time.Hour), Reason: telemetry.DropQueueFull, Count: 3},
		{Day: time.Date(2027, 1, 2, 7, 0, 0, 0, time.FixedZone("UTC+8", 8*3600)), Reason: telemetry.DropQueueFull, Count: 2},
		{Day: day1, Reason: telemetry.DropUnknownRun, Count: 4},
	}); err != nil {
		t.Fatalf("ApplyDrops: %v", err)
	}
	if err := store.ApplyDrops(ctx, h, []queue.Drop{
		{Day: day1.Add(time.Hour), Reason: telemetry.DropQueueFull, Count: 1},
		{Tenant: tenantA, Run: "run-2", Day: day2, Reason: telemetry.DropWriteFailed, Count: 5},
	}); err != nil {
		t.Fatalf("second ApplyDrops: %v", err)
	}

	s := read(t, ctx, h)
	type dropView struct {
		Day    string
		Reason telemetry.DropReason
		Count  int64
	}
	var drops []dropView
	for _, d := range s.Drops {
		drops = append(drops, dropView{d.Day.UTC().Format(time.RFC3339), d.Reason, d.Count})
	}
	wantDrops := []dropView{
		{"2027-01-01T00:00:00Z", telemetry.DropQueueFull, 6},
		{"2027-01-01T00:00:00Z", telemetry.DropUnknownRun, 4},
		{"2027-01-02T00:00:00Z", telemetry.DropWriteFailed, 5},
	}
	if !reflect.DeepEqual(drops, wantDrops) {
		t.Errorf("drop counts:\n got %+v\nwant %+v", drops, wantDrops)
	}
	wantRuns := []runView{
		{"run-1", telemetry.StatePending, true, false},
		{"run-2", telemetry.StateIntact, true, false},
	}
	if got := runViews(s.Runs); !reflect.DeepEqual(got, wantRuns) {
		t.Errorf("runs:\n got %+v\nwant %+v", got, wantRuns)
	}
}

// TestCompleteOnlyFromPending checks that Complete moves a pending or unknown
// run to each final state, refuses a second completion with ErrFinal, and
// refuses pending and invalid states without writing.
func TestCompleteOnlyFromPending(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	finals := []telemetry.CompletionState{telemetry.StateIntact, telemetry.StateFilled, telemetry.StateIncomplete}
	var want []runView
	for i, state := range finals {
		run := ids.RunID("run-" + string(rune('a'+i)))
		apply(t, ctx, h, run, request(1, t0, "", "opus", 1, 1))
		complete(t, ctx, h, run, state)
		for _, again := range finals {
			if err := store.Complete(ctx, h, run, again); !errors.Is(err, store.ErrFinal) {
				t.Errorf("Complete(%s, %s) after %s: %v, want ErrFinal", run, again, state, err)
			}
		}
		want = append(want, runView{Run: run, State: state})
	}
	complete(t, ctx, h, "run-d", telemetry.StateFilled)
	want = append(want, runView{Run: "run-d", State: telemetry.StateFilled})
	apply(t, ctx, h, "run-e", request(1, t0, "", "opus", 1, 1))
	want = append(want, runView{Run: "run-e", State: telemetry.StatePending})
	for _, run := range []ids.RunID{"run-e", "run-f"} {
		for _, state := range []telemetry.CompletionState{telemetry.StatePending, "done", ""} {
			if err := store.Complete(ctx, h, run, state); err == nil {
				t.Errorf("Complete(%s, %q) succeeded, want an error", run, state)
			}
		}
	}

	if got := runViews(read(t, ctx, h).Runs); !reflect.DeepEqual(got, want) {
		t.Errorf("runs:\n got %+v\nwant %+v", got, want)
	}
}

// TestDeleteExpiredKeepsPendingAndSummary checks that cleanup deletes, at most
// limit at a time, only the old raw events of final runs, flags those runs,
// and leaves commands, summaries and the rest of the run rows unchanged.
func TestDeleteExpiredKeepsPendingAndSummary(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	before := t0.Add(time.Hour)
	old := func(m int) time.Time { return t0.Add(time.Duration(m) * time.Minute) }
	apply(t, ctx, h, "run-final",
		request(1, old(1), "", "opus", 10, 100),
		bash(2, old(2), "", "toolu_1", "ls", telemetry.ResultSuccess),
		request(3, old(3), "agent-1", "haiku", 5, 50),
		apiError(4, old(4), "", "opus"),
		toolResult(5, old(5), "", "Read", "toolu_2", telemetry.ResultSuccess, 4),
		request(6, before, "", "opus", 1, 1),
		request(7, before.Add(time.Minute), "", "opus", 1, 1),
	)
	apply(t, ctx, h, "run-pending",
		request(1, old(1), "", "opus", 1, 1),
		bash(2, old(2), "", "toolu_1", "pwd", telemetry.ResultSuccess),
		request(3, old(3), "", "opus", 1, 1),
	)
	apply(t, ctx, h, "run-young",
		request(1, before.Add(10*time.Minute), "", "opus", 1, 1),
		request(2, before.Add(11*time.Minute), "", "opus", 1, 1),
	)
	complete(t, ctx, h, "run-final", telemetry.StateIntact)
	complete(t, ctx, h, "run-young", telemetry.StateFilled)
	prior := read(t, ctx, h)

	if n, err := store.DeleteExpired(ctx, h, before, 0); err != nil || n != 0 {
		t.Errorf("DeleteExpired with limit 0 = %d, %v; want 0", n, err)
	}
	var steps []int
	for {
		n, err := store.DeleteExpired(ctx, h, before, 2)
		if err != nil {
			t.Fatalf("DeleteExpired: %v", err)
		}
		if n == 0 {
			break
		}
		steps = append(steps, n)
		if len(steps) > 5 {
			t.Fatalf("DeleteExpired keeps deleting: %v", steps)
		}
	}
	if want := []int{2, 2, 1}; !slices.Equal(steps, want) {
		t.Errorf("deleted per step %v, want %v", steps, want)
	}

	after := read(t, ctx, h)
	type eventKey struct {
		Run      ids.RunID
		Sequence int64
	}
	var remaining []eventKey
	for _, e := range after.Events {
		remaining = append(remaining, eventKey{e.RunID, e.Sequence})
	}
	wantRemaining := []eventKey{{"run-final", 6}, {"run-final", 7}, {"run-pending", 1}, {"run-pending", 2}, {"run-pending", 3}, {"run-young", 1}, {"run-young", 2}}
	if !slices.Equal(remaining, wantRemaining) {
		t.Errorf("remaining events %v, want %v", remaining, wantRemaining)
	}
	wantRuns := slices.Clone(prior.Runs)
	if wantRuns[0].RunID != "run-final" {
		t.Fatalf("first run %s, want run-final", wantRuns[0].RunID)
	}
	wantRuns[0].EventsExpired = true
	if !reflect.DeepEqual(after.Runs, wantRuns) {
		t.Errorf("runs:\n got %+v\nwant %+v", after.Runs, wantRuns)
	}
	prior.Runs, prior.Events, after.Runs, after.Events = nil, nil, nil, nil
	if !reflect.DeepEqual(after, prior) {
		t.Errorf("commands, summaries or drops changed:\n got %+v\nwant %+v", after, prior)
	}
}

// TestMarkPossiblyIncompleteCreatesRow checks that marking sets the flag on
// existing runs without changing their state, creates pending rows for
// unknown runs, and that PendingRuns lists the pending runs in id order.
func TestMarkPossiblyIncompleteCreatesRow(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	apply(t, ctx, h, "run-b", request(1, t0, "", "opus", 1, 1))
	apply(t, ctx, h, "run-c", request(1, t0, "", "opus", 1, 1))
	complete(t, ctx, h, "run-c", telemetry.StateIntact)

	for range 2 {
		if err := store.MarkPossiblyIncomplete(ctx, h, []ids.RunID{"run-b", "run-a", "run-a", "run-c"}); err != nil {
			t.Fatalf("MarkPossiblyIncomplete: %v", err)
		}
	}

	s := read(t, ctx, h)
	want := []runView{
		{"run-a", telemetry.StatePending, true, false},
		{"run-b", telemetry.StatePending, true, false},
		{"run-c", telemetry.StateIntact, true, false},
	}
	if got := runViews(s.Runs); !reflect.DeepEqual(got, want) {
		t.Errorf("runs:\n got %+v\nwant %+v", got, want)
	}
	if s.Runs[0].LastEventAt != nil || s.Runs[1].LastEventAt == nil || !s.Runs[1].LastEventAt.Equal(t0) {
		t.Errorf("latest event times %v and %v, want none and %v", s.Runs[0].LastEventAt, s.Runs[1].LastEventAt, t0)
	}
	pending, err := store.PendingRuns(ctx, h)
	if err != nil {
		t.Fatalf("PendingRuns: %v", err)
	}
	if want := []ids.RunID{"run-a", "run-b"}; !slices.Equal(pending, want) {
		t.Errorf("PendingRuns = %v, want %v", pending, want)
	}
}

// TestTranscriptCommandsRefuseInvalid checks that a transcript command without
// a tool-use id, with an invalid result or with another source fails the
// whole call without writing, and that valid commands are added once per
// tool-use id.
func TestTranscriptCommandsRefuseInvalid(t *testing.T) {
	h := openDB(t)
	ctx := enter(t, tenantA)
	valid := transcript("toolu_1", "ls")
	for name, spoil := range map[string]func(*telemetry.Command){
		"no tool-use id":   func(c *telemetry.Command) { c.ToolUseID = "" },
		"no result":        func(c *telemetry.Command) { c.Result = "" },
		"invalid result":   func(c *telemetry.Command) { c.Result = "true" },
		"telemetry source": func(c *telemetry.Command) { c.Source = telemetry.SourceTelemetry },
		"no source":        func(c *telemetry.Command) { c.Source = "" },
	} {
		bad := transcript("toolu_2", "pwd")
		spoil(&bad)
		if n, err := store.AddTranscriptCommands(ctx, h, "run-1", []telemetry.Command{valid, bad}, commandLimit); err == nil || n != 0 {
			t.Errorf("%s: AddTranscriptCommands = %d, %v; want 0 and an error", name, n, err)
		}
	}
	if n := countAll(t, h); n != 0 {
		t.Fatalf("refused calls wrote %d rows", n)
	}

	cmds := []telemetry.Command{valid, transcript("toolu_1", "ls -l"), transcript("toolu_3", "pwd")}
	if n, err := store.AddTranscriptCommands(ctx, h, "run-1", cmds, commandLimit); err != nil || n != 2 {
		t.Errorf("AddTranscriptCommands = %d, %v; want 2", n, err)
	}
	if n, err := store.AddTranscriptCommands(ctx, h, "run-1", cmds[:1], commandLimit); err != nil || n != 0 {
		t.Errorf("repeated AddTranscriptCommands = %d, %v; want 0", n, err)
	}
	s := read(t, ctx, h)
	if got, want := runViews(s.Runs), []runView{{Run: "run-1", State: telemetry.StatePending}}; !reflect.DeepEqual(got, want) {
		t.Errorf("runs %+v, want %+v", got, want)
	}
	if len(s.Commands) != 2 || s.Commands[0].Text != "ls" || len(s.Models)+len(s.Tools) != 0 {
		t.Errorf("commands %+v, %d usage rows; want ls and pwd, no usage", s.Commands, len(s.Models)+len(s.Tools))
	}
}

// TestWritesRequireTenant checks that every write refuses a context without a
// tenant with tenant.ErrNoTenantInContext and writes nothing.
func TestWritesRequireTenant(t *testing.T) {
	h := openDB(t)
	ctx := t.Context()
	run := ids.RunID("run-1")
	for name, call := range map[string]func() error{
		"ApplyBatch": func() error {
			_, err := store.ApplyBatch(ctx, h, queue.Batch{Run: run, Events: sampleEvents()}, commandLimit)
			return err
		},
		"ApplyDrops": func() error {
			return store.ApplyDrops(ctx, h, []queue.Drop{{Run: run, Day: t0, Reason: telemetry.DropQueueFull, Count: 1}})
		},
		"MarkPossiblyIncomplete": func() error { return store.MarkPossiblyIncomplete(ctx, h, []ids.RunID{run}) },
		"PendingRuns": func() error {
			_, err := store.PendingRuns(ctx, h)
			return err
		},
		"AddTranscriptCommands": func() error {
			_, err := store.AddTranscriptCommands(ctx, h, run, []telemetry.Command{transcript("toolu_1", "ls")}, commandLimit)
			return err
		},
		"Complete": func() error { return store.Complete(ctx, h, run, telemetry.StateIntact) },
		"DeleteExpired": func() error {
			_, err := store.DeleteExpired(ctx, h, t0, 10)
			return err
		},
	} {
		if err := call(); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: %v, want tenant.ErrNoTenantInContext", name, err)
		}
	}
	if n := countAll(t, h); n != 0 {
		t.Errorf("writes without a tenant left %d rows", n)
	}
}

// TestWritesTenantScoped checks that one tenant's rows are invisible to
// another tenant's reads and writes.
func TestWritesTenantScoped(t *testing.T) {
	h := openDB(t)
	a, b := enter(t, tenantA), enter(t, tenantB)
	events := sampleEvents()
	apply(t, a, h, "run-1", events...)
	apply(t, a, h, "run-2", request(1, t0, "", "opus", 1, 1))
	if err := store.ApplyDrops(a, h, []queue.Drop{{Run: "run-1", Day: t0, Reason: telemetry.DropQueueFull, Count: 1}}); err != nil {
		t.Fatalf("ApplyDrops: %v", err)
	}
	if _, err := store.AddTranscriptCommands(a, h, "run-1", []telemetry.Command{transcript("toolu_9", "ls")}, commandLimit); err != nil {
		t.Fatalf("AddTranscriptCommands: %v", err)
	}
	complete(t, a, h, "run-1", telemetry.StateIntact)
	ofA := read(t, a, h)

	if n := read(t, b, h).rows(); n != 0 {
		t.Errorf("tenant B sees %d rows of tenant A", n)
	}
	if pending, err := store.PendingRuns(b, h); err != nil || len(pending) != 0 {
		t.Errorf("PendingRuns under tenant B = %v, %v; want none", pending, err)
	}
	if got, want := apply(t, b, h, "run-1", events...), (store.Applied{Events: 8, Commands: 2}); got != want {
		t.Errorf("ApplyBatch under tenant B = %+v, want %+v", got, want)
	}
	if n, err := store.DeleteExpired(b, h, t0.Add(time.Hour), 100); err != nil || n != 0 {
		t.Errorf("DeleteExpired of tenant B's pending run = %d, %v; want 0 (run-1 is final only under tenant A)", n, err)
	}
	complete(t, b, h, "run-1", telemetry.StateFilled)
	if n, err := store.DeleteExpired(b, h, t0.Add(time.Hour), 100); err != nil || n != 8 {
		t.Errorf("DeleteExpired under tenant B = %d, %v; want 8", n, err)
	}

	if got := read(t, a, h); !reflect.DeepEqual(got, ofA) {
		t.Errorf("tenant A's rows changed by tenant B:\n got %+v\nwant %+v", got, ofA)
	}
}

// applyInTx applies one batch in its own transaction, as the writer does.
func applyInTx(ctx context.Context, h *gorm.DB, run ids.RunID, events ...queue.Event) error {
	id, _ := tenant.FromContext(ctx)
	return db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
		_, err := store.ApplyBatch(ctx, tx, queue.Batch{Tenant: id, Run: run, Events: events}, commandLimit)
		return err
	})
}

// TestApplyBatchCounterOverflowKeepsNothing checks that a token sum that
// passes the stored total past math.MaxInt64 is an error wrapping
// store.ErrOverflow that names the run and the model, and that the batch
// leaves no raw event, command or summary behind.
func TestApplyBatchCounterOverflowKeepsNothing(t *testing.T) {
	const run ids.RunID = "run-1"
	h := openDB(t)
	ctx := enter(t, tenantA)
	first := queue.Event{
		Sequence: 1, Kind: queue.KindAPIRequest, Time: t0, Model: "opus",
		Tokens: telemetry.Tokens{Input: math.MaxInt64 - 1},
	}
	if err := applyInTx(ctx, h, run, first); err != nil {
		t.Fatalf("first batch: %v", err)
	}
	before := read(t, ctx, h)

	second := queue.Event{
		Sequence: 2, Kind: queue.KindAPIRequest, Time: t0.Add(time.Second), Model: "opus",
		Tokens: telemetry.Tokens{Input: 2},
	}
	cmd := bash(3, t0.Add(2*time.Second), "", "toolu_1", "go test ./...", telemetry.ResultSuccess)
	err := applyInTx(ctx, h, run, second, cmd)
	if !errors.Is(err, store.ErrOverflow) {
		t.Fatalf("second batch: %v, want store.ErrOverflow", err)
	}
	for _, want := range []string{string(run), `"opus"`} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
	if after := read(t, ctx, h); !reflect.DeepEqual(after, before) {
		t.Errorf("tables after the refused batch:\n got %+v\nwant %+v", after, before)
	}
}

// TestApplyBatchToolUsageOverflow checks the same for the call count and the
// duration sum of a tool's usage row.
func TestApplyBatchToolUsageOverflow(t *testing.T) {
	const run ids.RunID = "run-1"
	for _, tc := range []struct {
		name string
		// firstMs is the duration of the first call; calls, when not zero, is
		// the call count the stored row is then given.
		firstMs int64
		calls   int64
	}{
		{name: "calls", firstMs: 20, calls: math.MaxInt64},
		{name: "duration", firstMs: math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := openDB(t)
			ctx := enter(t, tenantA)
			if err := applyInTx(ctx, h, run, toolResult(1, t0, "", "Bash", "toolu_1", telemetry.ResultSuccess, tc.firstMs)); err != nil {
				t.Fatalf("first batch: %v", err)
			}
			if tc.calls != 0 {
				err := db.Transact(ctx, h, func(ctx context.Context, tx *gorm.DB) error {
					return tx.WithContext(ctx).Model(&store.ToolUsageRow{}).
						Where("run_id = ? AND tool = ?", run, "Bash").Update("calls", tc.calls).Error
				})
				if err != nil {
					t.Fatalf("set the stored call count: %v", err)
				}
			}
			before := read(t, ctx, h)
			if tc.calls != 0 && (len(before.Tools) != 1 || before.Tools[0].Calls != tc.calls) {
				t.Fatalf("stored tool usage %+v, want one row with %d calls", before.Tools, tc.calls)
			}

			err := applyInTx(ctx, h, run, toolResult(2, t0.Add(time.Second), "", "Bash", "toolu_2", telemetry.ResultFailure, 1))
			if !errors.Is(err, store.ErrOverflow) {
				t.Fatalf("second batch: %v, want store.ErrOverflow", err)
			}
			for _, want := range []string{string(run), `"Bash"`} {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not name %s", err, want)
				}
			}
			if after := read(t, ctx, h); !reflect.DeepEqual(after, before) {
				t.Errorf("tables after the refused batch:\n got %+v\nwant %+v", after, before)
			}
		})
	}
}
