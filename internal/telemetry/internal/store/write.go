package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// ErrFinal reports that a run's completion state is already final.
var ErrFinal = errors.New("telemetry/store: run already completed")

// Applied is what ApplyBatch stored.
type Applied struct {
	// Events counts the events stored.
	Events int
	// Duplicates counts the events skipped because the batch repeated them or
	// the run already had them.
	Duplicates int
	// Commands counts the command records added.
	Commands int
}

var finalStates = []telemetry.CompletionState{telemetry.StateIntact, telemetry.StateFilled, telemetry.StateIncomplete}

// scoped returns tx bound to ctx, or an error wrapping
// tenant.ErrNoTenantInContext when ctx carries no tenant.
func scoped(ctx context.Context, tx *gorm.DB) (*gorm.DB, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return nil, fmt.Errorf("telemetry/store: %w", tenant.ErrNoTenantInContext)
	}
	return tx.WithContext(ctx), nil
}

// ApplyBatch stores the events of b under the tenant of ctx, once per run and
// Event.Key: an event the batch repeats or the run already has is skipped and
// adds nothing. Each stored event adds to the run's model and tool usage, and
// a stored tool_result carrying a command and a tool-use id adds a command
// record with source telemetry unless the run has one for that tool-use id.
// A command text longer than commandLimit bytes is cut as
// telemetry.TruncateCommand cuts it, keeping as full length the larger of the
// given one and the text's. The run's row is created pending when absent and
// its latest event time moves forward. A cost sum that overflows is an error
// wrapping money.ErrOverflow and any other counter sum that overflows one
// wrapping ErrOverflow; after any error the caller rolls back.
func ApplyBatch(ctx context.Context, tx *gorm.DB, b queue.Batch, commandLimit int) (Applied, error) {
	h, err := scoped(ctx, tx)
	if err != nil {
		return Applied{}, err
	}
	fresh, err := newEvents(h, b)
	if err != nil {
		return Applied{}, err
	}
	inc, err := summarize(fresh)
	if err != nil {
		return Applied{}, err
	}
	rows := make([]RawEventRow, len(fresh))
	var latest time.Time
	for i, e := range fresh {
		rows[i] = rawEventRow(b.Run, e)
		if e.Time.After(latest) {
			latest = e.Time
		}
	}
	if err = touchRun(h, b.Run, latest); err != nil {
		return Applied{}, err
	}
	if len(rows) > 0 {
		if err = h.Create(&rows).Error; err != nil {
			return Applied{}, fmt.Errorf("telemetry/store: store events of run %s: %w", b.Run, err)
		}
	}
	if err = addModelUsage(h, b.Run, inc.models); err != nil {
		return Applied{}, err
	}
	if err = addToolUsage(h, b.Run, inc.tools); err != nil {
		return Applied{}, err
	}
	added, err := addCommands(h, b.Run, commandsOf(fresh), commandLimit)
	if err != nil {
		return Applied{}, err
	}
	return Applied{Events: len(fresh), Duplicates: len(b.Events) - len(fresh), Commands: added}, nil
}

// newEvents returns the events of b whose key the run does not have, the
// first of each key, in batch order.
func newEvents(h *gorm.DB, b queue.Batch) ([]queue.Event, error) {
	if len(b.Events) == 0 {
		return nil, nil
	}
	keys := make([]int64, len(b.Events))
	for i, e := range b.Events {
		keys[i] = e.Key()
	}
	var stored []int64
	err := h.Model(&RawEventRow{}).Where("run_id = ? AND sequence IN ?", b.Run, keys).Pluck("sequence", &stored).Error
	if err != nil {
		return nil, fmt.Errorf("telemetry/store: read events of run %s: %w", b.Run, err)
	}
	seen := make(map[int64]bool, len(keys)+len(stored))
	for _, k := range stored {
		seen[k] = true
	}
	var fresh []queue.Event
	for _, e := range b.Events {
		if !seen[e.Key()] {
			seen[e.Key()] = true
			fresh = append(fresh, e)
		}
	}
	return fresh, nil
}

func rawEventRow(run ids.RunID, e queue.Event) RawEventRow {
	// The command text is kept only in the command record.
	return RawEventRow{
		RunID:            run,
		Sequence:         e.Key(),
		Kind:             e.Kind,
		At:               e.Time,
		Executor:         e.Executor,
		ModelName:        e.Model,
		InputTokens:      e.Tokens.Input,
		OutputTokens:     e.Tokens.Output,
		CacheReadTokens:  e.Tokens.CacheRead,
		CacheWriteTokens: e.Tokens.CacheWrite,
		CostMicroUSD:     e.CostMicroUSD,
		DurationMs:       e.DurationMs,
		StatusCode:       e.StatusCode,
		Attempt:          e.Attempt,
		Tool:             e.Tool,
		ToolUseID:        e.ToolUseID,
		Result:           e.Result,
		ErrorClass:       e.ErrorClass,
	}
}

// touchRun creates the run's row pending when absent and moves its latest
// event time to latest when that is later; a zero latest moves nothing.
func touchRun(h *gorm.DB, run ids.RunID, latest time.Time) error {
	rows, err := ensureRuns(h, []ids.RunID{run})
	if err != nil {
		return err
	}
	if latest.IsZero() {
		return nil
	}
	if at := rows[run].LastEventAt; at != nil && !latest.After(*at) {
		return nil
	}
	if err = h.Model(&RunRow{}).Where("run_id = ?", run).Update("last_event_at", latest).Error; err != nil {
		return fmt.Errorf("telemetry/store: latest event time of run %s: %w", run, err)
	}
	return nil
}

// runRows returns the rows of those of runs that have one.
func runRows(h *gorm.DB, runs []ids.RunID) (map[ids.RunID]RunRow, error) {
	var rows []RunRow
	if err := h.Where("run_id IN ?", runs).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("telemetry/store: read runs: %w", err)
	}
	have := make(map[ids.RunID]RunRow, len(runs))
	for _, r := range rows {
		have[r.RunID] = r
	}
	return have, nil
}

// ensureRuns returns the rows of runs, creating a pending row for each run
// without one.
func ensureRuns(h *gorm.DB, runs []ids.RunID) (map[ids.RunID]RunRow, error) {
	have, err := runRows(h, runs)
	if err != nil {
		return nil, err
	}
	var missing []RunRow
	for _, r := range runs {
		if _, ok := have[r]; !ok {
			row := RunRow{RunID: r, State: telemetry.StatePending}
			have[r] = row
			missing = append(missing, row)
		}
	}
	if len(missing) > 0 {
		if err = h.Create(&missing).Error; err != nil {
			return nil, fmt.Errorf("telemetry/store: create runs: %w", err)
		}
	}
	return have, nil
}

// upsert inserts rows, and for a row whose key exists replaces every column
// but the key with the row's value.
func upsert(h *gorm.DB, rows any) error {
	return h.Clauses(clause.OnConflict{UpdateAll: true}).Create(rows).Error
}

// addModelUsage adds inc to the run's model usage rows. The totals are
// computed here and written as values: SQLite turns an overflowing integer
// sum into a floating-point number instead of failing.
func addModelUsage(h *gorm.DB, run ids.RunID, inc map[usageKey]telemetry.ModelUsage) error {
	if len(inc) == 0 {
		return nil
	}
	var stored []ModelUsageRow
	if err := h.Where("run_id = ?", run).Find(&stored).Error; err != nil {
		return fmt.Errorf("telemetry/store: read model usage of run %s: %w", run, err)
	}
	have := make(map[usageKey]ModelUsageRow, len(stored))
	for _, r := range stored {
		have[usageKey{Model: r.ModelName, Executor: r.Executor}] = r
	}
	rows := make([]ModelUsageRow, 0, len(inc))
	for k, add := range inc {
		row, ok := have[k]
		if !ok {
			row = ModelUsageRow{RunID: run, ModelName: k.Model, Executor: k.Executor}
		}
		cost, err := money.Add(row.CostMicroUSD, add.CostMicroUSD)
		if err != nil {
			return fmt.Errorf("telemetry/store: cost of run %s, model %q, executor %q: %w", run, k.Model, k.Executor, err)
		}
		var c sums
		row.CostMicroUSD = cost
		row.InputTokens = c.add(row.InputTokens, add.Tokens.Input)
		row.OutputTokens = c.add(row.OutputTokens, add.Tokens.Output)
		row.CacheReadTokens = c.add(row.CacheReadTokens, add.Tokens.CacheRead)
		row.CacheWriteTokens = c.add(row.CacheWriteTokens, add.Tokens.CacheWrite)
		row.Requests = c.add(row.Requests, add.Requests)
		row.Errors = c.add(row.Errors, add.Errors)
		if err = c.err(fmt.Sprintf("usage of run %s, model %q, executor %q", run, k.Model, k.Executor)); err != nil {
			return err
		}
		rows = append(rows, row)
	}
	if err := upsert(h, &rows); err != nil {
		return fmt.Errorf("telemetry/store: write model usage of run %s: %w", run, err)
	}
	return nil
}

// addToolUsage adds inc to the run's tool usage rows, written as values like
// addModelUsage's.
func addToolUsage(h *gorm.DB, run ids.RunID, inc map[string]telemetry.ToolUsage) error {
	if len(inc) == 0 {
		return nil
	}
	var stored []ToolUsageRow
	if err := h.Where("run_id = ?", run).Find(&stored).Error; err != nil {
		return fmt.Errorf("telemetry/store: read tool usage of run %s: %w", run, err)
	}
	have := make(map[string]ToolUsageRow, len(stored))
	for _, r := range stored {
		have[r.Tool] = r
	}
	rows := make([]ToolUsageRow, 0, len(inc))
	for tool, add := range inc {
		row, ok := have[tool]
		if !ok {
			row = ToolUsageRow{RunID: run, Tool: tool}
		}
		var c sums
		row.Calls = c.add(row.Calls, add.Calls)
		row.Failures = c.add(row.Failures, add.Failures)
		row.TotalDurationMs = c.add(row.TotalDurationMs, add.TotalDurationMs)
		if err := c.err(fmt.Sprintf("usage of run %s, tool %q", run, tool)); err != nil {
			return err
		}
		rows = append(rows, row)
	}
	if err := upsert(h, &rows); err != nil {
		return fmt.Errorf("telemetry/store: write tool usage of run %s: %w", run, err)
	}
	return nil
}

// commandsOf returns the commands of the tool results among events that
// carry a command and a tool-use id, with source telemetry.
func commandsOf(events []queue.Event) []telemetry.Command {
	var cmds []telemetry.Command
	for _, e := range events {
		if e.Kind != queue.KindToolResult || e.Command == nil || e.ToolUseID == "" {
			continue
		}
		cmds = append(cmds, telemetry.Command{
			ToolUseID:   e.ToolUseID,
			At:          e.Time,
			CommandText: *e.Command,
			Result:      e.Result,
			Executor:    e.Executor,
			Source:      telemetry.SourceTelemetry,
		})
	}
	return cmds
}

// addCommands inserts the commands whose tool-use id the run has no record
// of, the first of each id, with their texts guarded, and returns how many it
// inserted.
func addCommands(h *gorm.DB, run ids.RunID, cmds []telemetry.Command, limit int) (int, error) {
	if len(cmds) == 0 {
		return 0, nil
	}
	toolUseIDs := make([]string, len(cmds))
	for i, c := range cmds {
		toolUseIDs[i] = c.ToolUseID
	}
	var stored []string
	err := h.Model(&CommandRow{}).Where("run_id = ? AND tool_use_id IN ?", run, toolUseIDs).
		Pluck("tool_use_id", &stored).Error
	if err != nil {
		return 0, fmt.Errorf("telemetry/store: read commands of run %s: %w", run, err)
	}
	seen := make(map[string]bool, len(cmds)+len(stored))
	for _, id := range stored {
		seen[id] = true
	}
	var rows []CommandRow
	for _, c := range cmds {
		if seen[c.ToolUseID] {
			continue
		}
		seen[c.ToolUseID] = true
		text := guardText(c.CommandText, limit)
		rows = append(rows, CommandRow{
			RunID:      run,
			ToolUseID:  c.ToolUseID,
			At:         c.At,
			Text:       text.Text,
			FullLength: text.FullLength,
			Result:     c.Result,
			Executor:   c.Executor,
			Source:     c.Source,
		})
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if err = h.Create(&rows).Error; err != nil {
		return 0, fmt.Errorf("telemetry/store: store commands of run %s: %w", run, err)
	}
	return len(rows), nil
}

// guardText cuts a text longer than limit bytes as telemetry.TruncateCommand
// cuts it and keeps as full length the larger of the given one and the
// text's.
func guardText(c telemetry.CommandText, limit int) telemetry.CommandText {
	full := max(c.FullLength, len(c.Text))
	if len(c.Text) > limit {
		c = telemetry.TruncateCommand(c.Text, limit)
	}
	c.FullLength = full
	return c
}

// ApplyDrops adds each drop's count to its reason on its UTC day under the
// tenant of ctx, and marks the run a drop names possibly incomplete, creating
// its row pending when absent. The drops' own tenants are not read: the
// caller passes drops of the tenant of ctx and service-level drops it writes
// under that tenant.
func ApplyDrops(ctx context.Context, tx *gorm.DB, drops []queue.Drop) error {
	h, err := scoped(ctx, tx)
	if err != nil {
		return err
	}
	if len(drops) == 0 {
		return nil
	}
	type dayReason struct {
		day    time.Time
		reason telemetry.DropReason
	}
	counts := map[dayReason]int64{}
	var order []dayReason
	var days []time.Time
	var runs []ids.RunID
	for _, d := range drops {
		k := dayReason{day: utcDay(d.Day), reason: d.Reason}
		if _, ok := counts[k]; !ok {
			order = append(order, k)
			days = append(days, k.day)
		}
		counts[k] += d.Count
		if d.Run != "" {
			runs = append(runs, d.Run)
		}
	}
	var stored []DropCountRow
	if err = h.Where("day IN ?", days).Find(&stored).Error; err != nil {
		return fmt.Errorf("telemetry/store: read drop counts: %w", err)
	}
	for _, r := range stored {
		k := dayReason{day: utcDay(r.Day), reason: r.Reason}
		if _, ok := counts[k]; ok {
			counts[k] += r.Count
		}
	}
	rows := make([]DropCountRow, len(order))
	for i, k := range order {
		rows[i] = DropCountRow{Day: k.day, Reason: k.reason, Count: counts[k]}
	}
	if err = upsert(h, &rows); err != nil {
		return fmt.Errorf("telemetry/store: write drop counts: %w", err)
	}
	return markPossiblyIncomplete(h, runs)
}

// utcDay returns 00:00 UTC of the UTC day of t.
func utcDay(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// MarkPossiblyIncomplete sets the possibly-incomplete flag of runs under the
// tenant of ctx, creating a pending row for each run without one.
func MarkPossiblyIncomplete(ctx context.Context, tx *gorm.DB, runs []ids.RunID) error {
	h, err := scoped(ctx, tx)
	if err != nil {
		return err
	}
	return markPossiblyIncomplete(h, runs)
}

func markPossiblyIncomplete(h *gorm.DB, runs []ids.RunID) error {
	if len(runs) == 0 {
		return nil
	}
	if _, err := ensureRuns(h, runs); err != nil {
		return err
	}
	err := h.Model(&RunRow{}).Where("run_id IN ? AND possibly_incomplete = ?", runs, false).
		Update("possibly_incomplete", true).Error
	if err != nil {
		return fmt.Errorf("telemetry/store: mark runs possibly incomplete: %w", err)
	}
	return nil
}

// PendingRuns returns the runs of the tenant of ctx whose completion state is
// pending, in run-id order.
func PendingRuns(ctx context.Context, tx *gorm.DB) ([]ids.RunID, error) {
	h, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	var runs []ids.RunID
	err = h.Model(&RunRow{}).Where("state = ?", telemetry.StatePending).Order("run_id").Pluck("run_id", &runs).Error
	if err != nil {
		return nil, fmt.Errorf("telemetry/store: read pending runs: %w", err)
	}
	return runs, nil
}

// AddTranscriptCommands inserts under the tenant of ctx the commands whose
// tool-use id run has no record of, the first of each id, and returns how
// many it inserted. Every command must have a tool-use id, a result of
// success, failure or unknown, and source transcript; otherwise it returns an
// error and writes nothing. Texts are guarded as in ApplyBatch. The run's row
// is created pending when absent; the usage rows do not change.
func AddTranscriptCommands(
	ctx context.Context, tx *gorm.DB, run ids.RunID, cmds []telemetry.Command, commandLimit int,
) (int, error) {
	for i, c := range cmds {
		if err := checkTranscriptCommand(c); err != nil {
			return 0, fmt.Errorf("telemetry/store: transcript command %d of run %s: %w", i, run, err)
		}
	}
	h, err := scoped(ctx, tx)
	if err != nil {
		return 0, err
	}
	if _, err = ensureRuns(h, []ids.RunID{run}); err != nil {
		return 0, err
	}
	return addCommands(h, run, cmds, commandLimit)
}

func checkTranscriptCommand(c telemetry.Command) error {
	switch {
	case c.ToolUseID == "":
		return errors.New("no tool-use id")
	case c.Result != telemetry.ResultSuccess && c.Result != telemetry.ResultFailure && c.Result != telemetry.ResultUnknown:
		return fmt.Errorf("invalid result %q", c.Result)
	case c.Source != telemetry.SourceTranscript:
		return fmt.Errorf("source %q, want %q", c.Source, telemetry.SourceTranscript)
	}
	return nil
}

// Complete moves run from pending to state under the tenant of ctx, creating
// its row in state when absent. When the run is already final it returns an
// error wrapping ErrFinal and changes nothing; a state that is not final is
// an error.
func Complete(ctx context.Context, tx *gorm.DB, run ids.RunID, state telemetry.CompletionState) error {
	if !state.Final() {
		return fmt.Errorf("telemetry/store: %q is not a final completion state", state)
	}
	h, err := scoped(ctx, tx)
	if err != nil {
		return err
	}
	rows, err := runRows(h, []ids.RunID{run})
	if err != nil {
		return err
	}
	row, ok := rows[run]
	switch {
	case !ok:
		err = h.Create(&RunRow{RunID: run, State: state}).Error
	case row.State.Final():
		return fmt.Errorf("%w: run %s is %s", ErrFinal, run, row.State)
	default:
		err = h.Model(&RunRow{}).Where("run_id = ?", run).Update("state", state).Error
	}
	if err != nil {
		return fmt.Errorf("telemetry/store: complete run %s: %w", run, err)
	}
	return nil
}

// DeleteExpired deletes under the tenant of ctx at most limit raw events,
// oldest first, whose time is before before and whose run is in a final
// state, sets the events-expired flag of every run it deleted events of, and
// returns how many it deleted. Command records, usage rows and the rest of
// the run rows stay.
func DeleteExpired(ctx context.Context, tx *gorm.DB, before time.Time, limit int) (int, error) {
	h, err := scoped(ctx, tx)
	if err != nil {
		return 0, err
	}
	if limit <= 0 {
		return 0, nil
	}
	final := h.Model(&RunRow{}).Select("run_id").Where("state IN ?", finalStates)
	var expired []struct {
		RunID    ids.RunID
		Sequence int64
	}
	err = h.Model(&RawEventRow{}).Select("run_id", "sequence").Where("at < ? AND run_id IN (?)", before, final).
		Order("at").Limit(limit).Find(&expired).Error
	if err != nil {
		return 0, fmt.Errorf("telemetry/store: find expired events: %w", err)
	}
	sequences := map[ids.RunID][]int64{}
	var runs []ids.RunID
	for _, e := range expired {
		if _, ok := sequences[e.RunID]; !ok {
			runs = append(runs, e.RunID)
		}
		sequences[e.RunID] = append(sequences[e.RunID], e.Sequence)
	}
	deleted := 0
	for _, run := range runs {
		res := h.Where("run_id = ? AND sequence IN ?", run, sequences[run]).Delete(&RawEventRow{})
		if res.Error != nil {
			return 0, fmt.Errorf("telemetry/store: delete expired events of run %s: %w", run, res.Error)
		}
		deleted += int(res.RowsAffected)
	}
	if len(runs) > 0 {
		if err = h.Model(&RunRow{}).Where("run_id IN ?", runs).Update("events_expired", true).Error; err != nil {
			return 0, fmt.Errorf("telemetry/store: mark events expired: %w", err)
		}
	}
	return deleted, nil
}
