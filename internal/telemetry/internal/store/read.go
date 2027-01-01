package store

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

// RunDetail returns the summary, completion state and flags of run under the
// tenant of ctx, with the model usage ordered by model then executor and the
// tool usage by tool. A run without a row is an error wrapping
// telemetry.ErrUnknownRun.
func RunDetail(ctx context.Context, tx *gorm.DB, run ids.RunID) (telemetry.RunDetail, error) {
	details, err := RunDetails(ctx, tx, []ids.RunID{run})
	if err != nil {
		return telemetry.RunDetail{}, err
	}
	d, ok := details[run]
	if !ok {
		return telemetry.RunDetail{}, fmt.Errorf("%w: %s", telemetry.ErrUnknownRun, run)
	}
	return d, nil
}

// RunDetails is the batch form of RunDetail: a run without a row is absent
// from the map, and a run given twice is answered once. It reads each table
// once, whatever the number of runs.
func RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunDetail, error) {
	h, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := map[ids.RunID]telemetry.RunDetail{}
	if len(runs) == 0 {
		return out, nil
	}
	rows, err := runRows(h, runs)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return out, nil
	}
	known := make([]ids.RunID, 0, len(rows))
	for run, r := range rows {
		known = append(known, run)
		out[run] = telemetry.RunDetail{
			Run: run, State: r.State, PossiblyIncomplete: r.PossiblyIncomplete, EventsExpired: r.EventsExpired,
		}
	}
	var models []ModelUsageRow
	if err = h.Where("run_id IN ?", known).Order("run_id, model, executor").Find(&models).Error; err != nil {
		return nil, fmt.Errorf("telemetry/store: read model usage: %w", err)
	}
	var tools []ToolUsageRow
	if err = h.Where("run_id IN ?", known).Order("run_id, tool").Find(&tools).Error; err != nil {
		return nil, fmt.Errorf("telemetry/store: read tool usage: %w", err)
	}
	for _, m := range models {
		d := out[m.RunID]
		d.Models = append(d.Models, telemetry.ModelUsage{
			Model:    m.ModelName,
			Executor: m.Executor,
			Tokens: telemetry.Tokens{
				Input: m.InputTokens, Output: m.OutputTokens, CacheRead: m.CacheReadTokens, CacheWrite: m.CacheWriteTokens,
			},
			CostMicroUSD: m.CostMicroUSD,
			Requests:     m.Requests,
			Errors:       m.Errors,
		})
		out[m.RunID] = d
	}
	for _, u := range tools {
		d := out[u.RunID]
		d.Tools = append(d.Tools, telemetry.ToolUsage{
			Tool: u.Tool, Calls: u.Calls, Failures: u.Failures, TotalDurationMs: u.TotalDurationMs,
		})
		out[u.RunID] = d
	}
	return out, nil
}

// Commands returns, for each of runs that has a row under the tenant of ctx,
// its stored completion state and its commands ordered by time then tool-use
// id, an empty non-nil list when it has none. A run without a row is absent,
// a run given twice is answered once, and nothing is completed.
func Commands(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]telemetry.RunCommands, error) {
	h, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	out := map[ids.RunID]telemetry.RunCommands{}
	if len(runs) == 0 {
		return out, nil
	}
	rows, err := runRows(h, runs)
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return out, nil
	}
	known := make([]ids.RunID, 0, len(rows))
	for run, r := range rows {
		known = append(known, run)
		out[run] = telemetry.RunCommands{Run: run, State: r.State, Commands: []telemetry.Command{}}
	}
	var cmds []CommandRow
	if err = h.Where("run_id IN ?", known).Order("run_id, at, tool_use_id").Find(&cmds).Error; err != nil {
		return nil, fmt.Errorf("telemetry/store: read commands: %w", err)
	}
	for _, c := range cmds {
		rc := out[c.RunID]
		rc.Commands = append(rc.Commands, telemetry.Command{
			ToolUseID:   c.ToolUseID,
			At:          c.At,
			CommandText: telemetry.CommandText{Text: c.Text, FullLength: c.FullLength},
			Result:      c.Result,
			Executor:    c.Executor,
			Source:      c.Source,
		})
		out[c.RunID] = rc
	}
	return out, nil
}

// DropCounts returns the drop counts of the tenant of ctx whose UTC day lies
// between the UTC days of from and to, inclusive, ordered by day then reason;
// each Day is 00:00 UTC.
func DropCounts(ctx context.Context, tx *gorm.DB, from, to time.Time) ([]telemetry.DropCount, error) {
	h, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	var rows []DropCountRow
	err = h.Where("day >= ? AND day <= ?", utcDay(from), utcDay(to)).Order("day, reason").Find(&rows).Error
	if err != nil {
		return nil, fmt.Errorf("telemetry/store: read drop counts: %w", err)
	}
	out := make([]telemetry.DropCount, len(rows))
	for i, r := range rows {
		out[i] = telemetry.DropCount{Day: r.Day, Reason: r.Reason, Count: r.Count}
	}
	return out, nil
}
