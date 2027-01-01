package read

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/telemetry"
	"github.com/wangzw/deepflow/internal/telemetry/internal/store"
	"github.com/wangzw/deepflow/internal/telemetry/queue"
)

// Completer completes the runs that ended and are not yet completed. It
// reports no error: a run whose completion fails stays pending.
type Completer interface {
	CompleteEnded(ctx context.Context, runs []ids.RunID)
}

// commandTitleLimit is the length in bytes of a command's text in its summary.
const commandTitleLimit = 120

// Kinds returns telemetry's four query kinds, which together cover every
// telemetry table: telemetry.run, telemetry.event, telemetry.command and
// telemetry.drop. Each call of List and Get needs the tenant in ctx. The
// command kind sets OwnTransaction: it calls c before it reads, with the runs
// of the run filter, with every pending run of the tenant when the filter
// names none, and with the run of the id in Get. c must not be nil.
//
// Lists are ordered by the key of their table and paged with an opaque cursor
// that holds the key of the last item returned, so that a page starts strictly
// after it however many rows cleanup deleted or back-fill inserted in between;
// Total counts every match. A run filter accepts one run or a list of them.
func Kinds(r *Reader, c Completer) []querykind.Kind {
	if c == nil {
		panic("telemetry/read: Kinds needs a Completer")
	}
	return []querykind.Kind{runKind(r), eventKind(r), commandKind(r, c), dropKind(r)}
}

type kind struct {
	r    *Reader
	desc querykind.Descriptor
	// order is the columns of the sort key, which is unique; the cursor holds
	// the values of these columns of the last item. parseKey turns the cursor's
	// texts into column values, and nil keeps them as text.
	order    []string
	parseKey func(parts []string) ([]any, error)
	// list reads the page of the matches of f that sort after the key, which
	// is nil for the first page.
	list func(ctx context.Context, h *gorm.DB, f map[string]any, after []any, limit int) (querykind.Page, error)
	get  func(ctx context.Context, h *gorm.DB, id string) (querykind.Record, error)
	// beforeList and beforeGet run before the read, outside its transaction.
	beforeList func(ctx context.Context, f map[string]any) error
	beforeGet  func(ctx context.Context, id string)
}

func (k *kind) Descriptor() querykind.Descriptor { return k.desc }

func (k *kind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := requireTenant(ctx); err != nil {
		return querykind.Page{}, err
	}
	if err := querykind.CheckFilter(k.desc, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	after, err := k.decodeKey(req.Cursor)
	if err != nil {
		return querykind.Page{}, err
	}
	if k.beforeList != nil {
		if err = k.beforeList(ctx, req.Filter); err != nil {
			return querykind.Page{}, err
		}
	}
	return readOnly(ctx, k.r, tx, func(tx *gorm.DB) (querykind.Page, error) {
		return k.list(ctx, tx.WithContext(ctx), req.Filter, after, req.Limit)
	})
}

func (k *kind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	if err := requireTenant(ctx); err != nil {
		return nil, err
	}
	if k.beforeGet != nil {
		k.beforeGet(ctx, id)
	}
	return readOnly(ctx, k.r, tx, func(tx *gorm.DB) (querykind.Record, error) {
		return k.get(ctx, tx.WithContext(ctx), id)
	})
}

func requireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("telemetry/read: %w", tenant.ErrNoTenantInContext)
	}
	return nil
}

// The cursor is the key of the last item of a page as a JSON array of texts,
// in base64 so that callers treat it as opaque.
func encodeCursor(key []string) string {
	raw, _ := json.Marshal(key)
	return base64.RawURLEncoding.EncodeToString(raw)
}

// decodeKey returns the column values of the cursor, or nil for no cursor.
func (k *kind) decodeKey(c string) ([]any, error) {
	if c == "" {
		return nil, nil
	}
	invalid := fmt.Errorf("%w: cursor %q", querykind.ErrInvalidFilter, c)
	raw, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil {
		return nil, invalid
	}
	var parts []string
	if err = json.Unmarshal(raw, &parts); err != nil || len(parts) != len(k.order) {
		return nil, invalid
	}
	if k.parseKey == nil {
		after := make([]any, len(parts))
		for i, p := range parts {
			after[i] = p
		}
		return after, nil
	}
	after, err := k.parseKey(parts)
	if err != nil {
		return nil, invalid
	}
	return after, nil
}

// after narrows q to the rows that sort strictly after key in the order of cols.
func after(q *gorm.DB, cols []string, key []any) *gorm.DB {
	var clauses []string
	var args []any
	for i := range cols {
		var terms []string
		for j := 0; j < i; j++ {
			terms = append(terms, cols[j]+" = ?")
			args = append(args, key[j])
		}
		terms = append(terms, cols[i]+" > ?")
		args = append(args, key[i])
		clauses = append(clauses, "("+strings.Join(terms, " AND ")+")")
	}
	return q.Where(strings.Join(clauses, " OR "), args...)
}

// page counts the matches of q, and reads the page of them that sorts after
// key in the order of cols. key returns the cursor texts of a row.
func page[T any](q *gorm.DB, cols []string, key []any, limit int, summary func(T) querykind.Summary, cursorOf func(T) []string) (querykind.Page, error) {
	var total int64
	if err := q.Session(&gorm.Session{}).Count(&total).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("telemetry/read: count: %w", err)
	}
	if key != nil {
		q = after(q, cols, key)
	}
	var rows []T
	if err := q.Order(strings.Join(cols, ", ")).Limit(limit + 1).Find(&rows).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("telemetry/read: list: %w", err)
	}
	p := querykind.Page{Total: int(total)}
	if len(rows) > limit {
		rows = rows[:limit]
		p.Next = encodeCursor(cursorOf(rows[limit-1]))
	}
	p.Items = make([]querykind.Summary, len(rows))
	for i, row := range rows {
		p.Items[i] = summary(row)
	}
	return p, nil
}

// take reads the one row of q, or returns querykind.ErrNotFound.
func take[T any](q *gorm.DB) (T, error) {
	var row T
	err := q.Take(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return row, querykind.ErrNotFound
	}
	if err != nil {
		return row, fmt.Errorf("telemetry/read: get: %w", err)
	}
	return row, nil
}

// strList returns the strings of the filter key, whether it holds one or a list.
func strList(f map[string]any, key string) ([]string, bool) {
	switch v := f[key].(type) {
	case string:
		return []string{v}, true
	case []any:
		out := make([]string, 0, len(v))
		for _, e := range v {
			s, _ := e.(string)
			out = append(out, s)
		}
		return out, true
	}
	return nil, false
}

func timeFilter(f map[string]any, key string) (time.Time, bool) {
	s, ok := f[key].(string)
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// whereIn narrows q to the rows whose column is one of the filter's values.
func whereIn(q *gorm.DB, f map[string]any, key, column string) *gorm.DB {
	if vals, ok := strList(f, key); ok {
		return q.Where(column+" IN ?", vals)
	}
	return q
}

func usageRecord(u telemetry.Usage) map[string]any {
	return map[string]any{
		"input_tokens":       u.Tokens.Input,
		"output_tokens":      u.Tokens.Output,
		"cache_read_tokens":  u.Tokens.CacheRead,
		"cache_write_tokens": u.Tokens.CacheWrite,
		"cost_micro_usd":     int64(u.CostMicroUSD),
		"requests":           u.Requests,
		"errors":             u.Errors,
	}
}

func values[T ~string](vs ...T) []string {
	out := make([]string, len(vs))
	for i, v := range vs {
		out[i] = string(v)
	}
	return out
}

func runKind(r *Reader) querykind.Kind {
	return &kind{
		r:     r,
		order: []string{"run_id"},
		desc: querykind.Descriptor{
			Name:        "telemetry.run",
			Module:      telemetry.ModuleName,
			Description: "A run's telemetry: completion state, flags and the sums of its model and tool usage.",
			Fields: []querykind.Field{
				{Name: "run", Type: querykind.FieldID, Description: "Run identifier."},
				{Name: "state", Type: querykind.FieldString, Description: "Completion state: pending, intact, filled or incomplete."},
				{Name: "possibly_incomplete", Type: querykind.FieldBoolean, Description: "Something was dropped for the run."},
				{Name: "events_expired", Type: querykind.FieldBoolean, Description: "Some raw events are past their retention."},
				{Name: "last_event_at", Type: querykind.FieldTime, Description: "Time of the latest event, absent before the first."},
				{Name: "models", Type: querykind.FieldList, Description: "Usage per model and executor (empty executor is the main session)."},
				{Name: "tools", Type: querykind.FieldList, Description: "Use per tool: calls, failures and total duration in milliseconds."},
				{Name: "total", Type: querykind.FieldObject, Description: "Usage of every executor."},
				{Name: "main_session", Type: querykind.FieldObject, Description: "Usage of the main session."},
				{Name: "subagents", Type: querykind.FieldObject, Description: "Usage of all subagents together."},
			},
			Filters: []querykind.Filter{
				{Name: "run", Type: querykind.FieldID, Description: "Run identifier.", Multiple: true},
				{
					Name: "state", Type: querykind.FieldString, Description: "Completion state.",
					Values: values(telemetry.StatePending, telemetry.StateIntact, telemetry.StateFilled, telemetry.StateIncomplete),
				},
				{Name: "possibly_incomplete", Type: querykind.FieldBoolean, Description: "Whether something was dropped for the run."},
			},
			Tables: []string{"telemetry_runs", "telemetry_model_usage", "telemetry_tool_usage"},
		},
		list: func(_ context.Context, h *gorm.DB, f map[string]any, after []any, limit int) (querykind.Page, error) {
			q := h.Model(&store.RunRow{})
			q = whereIn(q, f, "run", "run_id")
			q = whereIn(q, f, "state", "state")
			if b, ok := f["possibly_incomplete"].(bool); ok {
				q = q.Where("possibly_incomplete = ?", b)
			}
			return page(q, []string{"run_id"}, after, limit, func(row store.RunRow) querykind.Summary {
				s := querykind.Summary{ID: string(row.RunID), Title: string(row.RunID), Status: string(row.State)}
				if row.LastEventAt != nil {
					s.Time = *row.LastEventAt
				}
				return s
			}, func(row store.RunRow) []string { return []string{string(row.RunID)} })
		},
		get: func(ctx context.Context, h *gorm.DB, id string) (querykind.Record, error) {
			row, err := take[store.RunRow](h.Where("run_id = ?", id))
			if err != nil {
				return nil, err
			}
			details, err := store.RunDetails(ctx, h, []ids.RunID{row.RunID})
			if err != nil {
				return nil, err
			}
			d := details[row.RunID]
			models := make([]any, len(d.Models))
			for i, m := range d.Models {
				rec := usageRecord(telemetry.Usage{Tokens: m.Tokens, CostMicroUSD: m.CostMicroUSD, Requests: m.Requests, Errors: m.Errors})
				rec["model"], rec["executor"] = m.Model, string(m.Executor)
				models[i] = rec
			}
			tools := make([]any, len(d.Tools))
			for i, u := range d.Tools {
				tools[i] = map[string]any{"tool": u.Tool, "calls": u.Calls, "failures": u.Failures, "total_duration_ms": u.TotalDurationMs}
			}
			main, subs := d.Split()
			rec := querykind.Record{
				"run": string(row.RunID), "state": string(row.State), "possibly_incomplete": row.PossiblyIncomplete,
				"events_expired": row.EventsExpired, "models": models, "tools": tools,
				"total": usageRecord(d.Total()), "main_session": usageRecord(main), "subagents": usageRecord(subs),
			}
			if row.LastEventAt != nil {
				rec["last_event_at"] = *row.LastEventAt
			}
			return rec, nil
		},
	}
}

func eventKind(r *Reader) querykind.Kind {
	return &kind{
		r:        r,
		order:    []string{"run_id", "sequence"},
		parseKey: parseEventKey,
		desc: querykind.Descriptor{
			Name:        "telemetry.event",
			Module:      telemetry.ModuleName,
			Description: "A raw telemetry event of a run, kept for its retention. The text of a Bash command is in telemetry.command.",
			Fields: []querykind.Field{
				{Name: "run", Type: querykind.FieldID, Description: "Run identifier."},
				{Name: "sequence", Type: querykind.FieldInteger, Description: "Sequence of the event within its run."},
				{Name: "kind", Type: querykind.FieldString, Description: "api_request, api_error or tool_result."},
				{Name: "at", Type: querykind.FieldTime, Description: "Time of the event."},
				{Name: "executor", Type: querykind.FieldString, Description: "Empty for the main session, otherwise the subagent."},
				{Name: "model", Type: querykind.FieldString, Description: "Model of a request or error."},
				{Name: "input_tokens", Type: querykind.FieldInteger, Description: "Input tokens."},
				{Name: "output_tokens", Type: querykind.FieldInteger, Description: "Output tokens."},
				{Name: "cache_read_tokens", Type: querykind.FieldInteger, Description: "Cache read tokens."},
				{Name: "cache_write_tokens", Type: querykind.FieldInteger, Description: "Cache write tokens."},
				{Name: "cost_micro_usd", Type: querykind.FieldInteger, Description: "Cost in millionths of a US dollar."},
				{Name: "duration_ms", Type: querykind.FieldInteger, Description: "Duration in milliseconds."},
				{Name: "status_code", Type: querykind.FieldInteger, Description: "HTTP status of an error."},
				{Name: "attempt", Type: querykind.FieldInteger, Description: "Attempt number of a request."},
				{Name: "tool", Type: querykind.FieldString, Description: "Tool of a tool result."},
				{Name: "tool_use_id", Type: querykind.FieldString, Description: "Tool-use identifier of a tool result."},
				{Name: "result", Type: querykind.FieldString, Description: "success, failure or unknown, for a tool result."},
				{Name: "error_class", Type: querykind.FieldString, Description: "Class of an error."},
			},
			Filters: []querykind.Filter{
				{Name: "run", Type: querykind.FieldID, Description: "Run identifier.", Multiple: true},
				{
					Name: "kind", Type: querykind.FieldString, Description: "Kind of event.",
					Values: values(queue.KindAPIRequest, queue.KindAPIError, queue.KindToolResult),
				},
				{Name: "executor", Type: querykind.FieldString, Description: "Executor; empty text is the main session."},
				{Name: "from", Type: querykind.FieldTime, Description: "Events at or after this time."},
				{Name: "to", Type: querykind.FieldTime, Description: "Events before this time."},
			},
			Tables: []string{"telemetry_raw_events"},
		},
		list: func(_ context.Context, h *gorm.DB, f map[string]any, after []any, limit int) (querykind.Page, error) {
			q := h.Model(&store.RawEventRow{})
			q = whereIn(q, f, "run", "run_id")
			q = whereIn(q, f, "kind", "kind")
			q = whereIn(q, f, "executor", "executor")
			if t, ok := timeFilter(f, "from"); ok {
				q = q.Where("at >= ?", t)
			}
			if t, ok := timeFilter(f, "to"); ok {
				q = q.Where("at < ?", t)
			}
			return page(q, []string{"run_id", "sequence"}, after, limit, func(row store.RawEventRow) querykind.Summary {
				title := string(row.Kind)
				if detail := eventDetail(row); detail != "" {
					title += " " + detail
				}
				return querykind.Summary{
					ID: eventID(row.RunID, row.Sequence), Title: title, Status: string(row.Result), Time: row.At,
				}
			}, func(row store.RawEventRow) []string {
				return []string{string(row.RunID), strconv.FormatInt(row.Sequence, 10)}
			})
		},
		get: func(_ context.Context, h *gorm.DB, id string) (querykind.Record, error) {
			run, seq, ok := splitLast(id)
			n, err := strconv.ParseInt(seq, 10, 64)
			if !ok || err != nil {
				return nil, querykind.ErrNotFound
			}
			row, err := take[store.RawEventRow](h.Where("run_id = ? AND sequence = ?", run, n))
			if err != nil {
				return nil, err
			}
			return querykind.Record{
				"run": string(row.RunID), "sequence": row.Sequence, "kind": string(row.Kind), "at": row.At,
				"executor": string(row.Executor), "model": row.ModelName,
				"input_tokens": row.InputTokens, "output_tokens": row.OutputTokens,
				"cache_read_tokens": row.CacheReadTokens, "cache_write_tokens": row.CacheWriteTokens,
				"cost_micro_usd": int64(row.CostMicroUSD), "duration_ms": row.DurationMs,
				"status_code": row.StatusCode, "attempt": row.Attempt, "tool": row.Tool,
				"tool_use_id": row.ToolUseID, "result": string(row.Result), "error_class": row.ErrorClass,
			}, nil
		},
	}
}

func parseEventKey(parts []string) ([]any, error) {
	seq, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return nil, err
	}
	return []any{parts[0], seq}, nil
}

// eventDetail names what an event is about: its tool, else its model.
func eventDetail(row store.RawEventRow) string {
	if row.Tool != "" {
		return row.Tool
	}
	return row.ModelName
}

func eventID(run ids.RunID, seq int64) string { return string(run) + ":" + strconv.FormatInt(seq, 10) }

// splitLast cuts id at its last colon.
func splitLast(id string) (before, after string, ok bool) {
	i := strings.LastIndex(id, ":")
	if i < 0 {
		return "", "", false
	}
	return id[:i], id[i+1:], true
}

func commandKind(r *Reader, c Completer) querykind.Kind {
	k := &kind{
		r:     r,
		order: []string{"run_id", "tool_use_id"},
		desc: querykind.Descriptor{
			Name:        "telemetry.command",
			Module:      telemetry.ModuleName,
			Description: "A command a run executed, with its result. A run that ended without completion is completed before the read.",
			Fields: []querykind.Field{
				{Name: "run", Type: querykind.FieldID, Description: "Run identifier."},
				{Name: "tool_use_id", Type: querykind.FieldString, Description: "Tool-use identifier of the command."},
				{Name: "at", Type: querykind.FieldTime, Description: "Time of the command."},
				{Name: "text", Type: querykind.FieldText, Description: "Command text, cut to the configured limit."},
				{Name: "full_length", Type: querykind.FieldInteger, Description: "Original length of the text in bytes."},
				{Name: "truncated", Type: querykind.FieldBoolean, Description: "The text is shorter than the original."},
				{Name: "result", Type: querykind.FieldString, Description: "success, failure or unknown."},
				{Name: "executor", Type: querykind.FieldString, Description: "Empty for the main session, otherwise the subagent."},
				{Name: "source", Type: querykind.FieldString, Description: "telemetry or transcript."},
			},
			Filters: []querykind.Filter{
				{Name: "run", Type: querykind.FieldID, Description: "Run identifier; without it every pending run is completed first.", Multiple: true},
				{
					Name: "source", Type: querykind.FieldString, Description: "Where the record came from.",
					Values: values(telemetry.SourceTelemetry, telemetry.SourceTranscript),
				},
				{
					Name: "result", Type: querykind.FieldString, Description: "Outcome of the command.",
					Values: values(telemetry.ResultSuccess, telemetry.ResultFailure, telemetry.ResultUnknown),
				},
				{Name: "executor", Type: querykind.FieldString, Description: "Executor; empty text is the main session."},
			},
			Tables:         []string{"telemetry_commands"},
			OwnTransaction: true,
		},
		list: func(_ context.Context, h *gorm.DB, f map[string]any, after []any, limit int) (querykind.Page, error) {
			q := h.Model(&store.CommandRow{})
			q = whereIn(q, f, "run", "run_id")
			q = whereIn(q, f, "source", "source")
			q = whereIn(q, f, "result", "result")
			q = whereIn(q, f, "executor", "executor")
			return page(q, []string{"run_id", "tool_use_id"}, after, limit, func(row store.CommandRow) querykind.Summary {
				return querykind.Summary{
					ID:    string(row.RunID) + ":" + row.ToolUseID,
					Title: telemetry.TruncateCommand(row.Text, commandTitleLimit).Text, Status: string(row.Result), Time: row.At,
				}
			}, func(row store.CommandRow) []string { return []string{string(row.RunID), row.ToolUseID} })
		},
		get: func(_ context.Context, h *gorm.DB, id string) (querykind.Record, error) {
			run, toolUse, ok := splitLast(id)
			if !ok {
				return nil, querykind.ErrNotFound
			}
			row, err := take[store.CommandRow](h.Where("run_id = ? AND tool_use_id = ?", run, toolUse))
			if err != nil {
				return nil, err
			}
			return querykind.Record{
				"run": string(row.RunID), "tool_use_id": row.ToolUseID, "at": row.At, "text": row.Text,
				"full_length": row.FullLength, "truncated": len(row.Text) < row.FullLength,
				"result": string(row.Result), "executor": string(row.Executor), "source": string(row.Source),
			}, nil
		},
	}
	k.beforeList = func(ctx context.Context, f map[string]any) error {
		runs, ok := strList(f, "run")
		if !ok {
			pending, err := readOnly(ctx, r, nil, func(tx *gorm.DB) ([]ids.RunID, error) {
				return store.PendingRuns(ctx, tx)
			})
			if err != nil {
				return err
			}
			c.CompleteEnded(ctx, pending)
			return nil
		}
		c.CompleteEnded(ctx, runIDs(runs))
		return nil
	}
	k.beforeGet = func(ctx context.Context, id string) {
		if run, _, ok := splitLast(id); ok {
			c.CompleteEnded(ctx, []ids.RunID{ids.RunID(run)})
		}
	}
	return k
}

func runIDs(ss []string) []ids.RunID {
	out := make([]ids.RunID, len(ss))
	for i, s := range ss {
		out[i] = ids.RunID(s)
	}
	return out
}

const dayLayout = "2006-01-02"

func dropKind(r *Reader) querykind.Kind {
	return &kind{
		r:        r,
		order:    []string{"day", "reason"},
		parseKey: parseDropKey,
		desc: querykind.Descriptor{
			Name:        "telemetry.drop",
			Module:      telemetry.ModuleName,
			Description: "How many telemetry requests or events were dropped for one reason on one UTC day.",
			Fields: []querykind.Field{
				{Name: "day", Type: querykind.FieldString, Description: "UTC day, YYYY-MM-DD."},
				{Name: "reason", Type: querykind.FieldString, Description: "Why the telemetry was dropped."},
				{Name: "count", Type: querykind.FieldInteger, Description: "Requests for oversize and undecodable, events for the other reasons."},
			},
			Filters: []querykind.Filter{
				{Name: "from", Type: querykind.FieldTime, Description: "First UTC day, taken from the UTC date of the time."},
				{Name: "to", Type: querykind.FieldTime, Description: "Last UTC day, taken from the UTC date of the time."},
				{
					Name: "reason", Type: querykind.FieldString, Description: "Reason of the drop.",
					Values: values(telemetry.DropOversize, telemetry.DropUndecodable, telemetry.DropUnknownRun,
						telemetry.DropNoSequence, telemetry.DropQueueFull, telemetry.DropWriteFailed),
				},
			},
			Tables: []string{"telemetry_drop_counts"},
		},
		list: func(_ context.Context, h *gorm.DB, f map[string]any, after []any, limit int) (querykind.Page, error) {
			q := h.Model(&store.DropCountRow{})
			if t, ok := timeFilter(f, "from"); ok {
				q = q.Where("day >= ?", utcMidnight(t))
			}
			if t, ok := timeFilter(f, "to"); ok {
				q = q.Where("day <= ?", utcMidnight(t))
			}
			q = whereIn(q, f, "reason", "reason")
			return page(q, []string{"day", "reason"}, after, limit, func(row store.DropCountRow) querykind.Summary {
				return querykind.Summary{ID: dropID(row), Title: string(row.Reason), Time: row.Day}
			}, func(row store.DropCountRow) []string {
				return []string{row.Day.UTC().Format(dayLayout), string(row.Reason)}
			})
		},
		get: func(_ context.Context, h *gorm.DB, id string) (querykind.Record, error) {
			if len(id) <= len(dayLayout)+1 || id[len(dayLayout)] != ':' {
				return nil, querykind.ErrNotFound
			}
			day, err := time.Parse(dayLayout, id[:len(dayLayout)])
			if err != nil {
				return nil, querykind.ErrNotFound
			}
			row, err := take[store.DropCountRow](h.Where("day = ? AND reason = ?", day, id[len(dayLayout)+1:]))
			if err != nil {
				return nil, err
			}
			return querykind.Record{"day": row.Day.UTC().Format(dayLayout), "reason": string(row.Reason), "count": row.Count}, nil
		},
	}
}

func parseDropKey(parts []string) ([]any, error) {
	day, err := time.Parse(dayLayout, parts[0])
	if err != nil {
		return nil, err
	}
	return []any{day, parts[1]}, nil
}

func utcMidnight(t time.Time) time.Time {
	y, m, d := t.UTC().Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

func dropID(row store.DropCountRow) string {
	return row.Day.UTC().Format(dayLayout) + ":" + string(row.Reason)
}
