package querykinds

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/internal/store"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const (
	runKindName   = agent.ModuleName + ".run"
	runningStatus = "running"
)

var outcomeKindValues = []string{
	"not_started", "stopped", "lost", "login_expired", "rate_limited",
	"server_error", "no_result", "invalid_result", "valid_result",
}

// runKind is the kind over agent_runs and agent_run_model_usage.
type runKind struct{}

func (runKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        runKindName,
		Module:      agent.ModuleName,
		Description: "Agent runs: one launch of Claude Code in a session, with its command, outcome and token usage.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "run identifier"},
			{Name: "session", Type: querykind.FieldID, Description: "session the run belongs to"},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the session"},
			{Name: "owner", Type: querykind.FieldObject, Description: "what the session belongs to"},
			{Name: "layer", Type: querykind.FieldString, Description: "level of the work the session belongs to"},
			{Name: "allowed_kinds", Type: querykind.FieldList, Description: "result kinds the run may return"},
			{Name: "credentials", Type: querykind.FieldList, Description: "names of the credentials the run was given, never values"},
			{Name: "command", Type: querykind.FieldID, Description: "command identifier in exec"},
			{Name: "unknown_reason", Type: querykind.FieldString, Description: "why it is not known whether the command started, empty otherwise"},
			{Name: "started_at", Type: querykind.FieldTime, Description: "time the run was registered"},
			{Name: "ended_at", Type: querykind.FieldTime, Description: "end time, null while the run is running"},
			{Name: "stop_requested_at", Type: querykind.FieldTime, Description: "time a stop was requested, null when none"},
			{Name: "interrupted", Type: querykind.FieldBoolean, Description: "the run was interrupted"},
			{Name: "terminated_by_user", Type: querykind.FieldBoolean, Description: "the run was terminated on request"},
			{Name: "outcome", Type: querykind.FieldObject, Description: "how the run ended, null while running"},
			{Name: "model", Type: querykind.FieldString, Description: "model the run used"},
			{Name: "message", Type: querykind.FieldText, Description: "the message the run started with"},
			{Name: "command_line", Type: querykind.FieldList, Description: "command line of the run"},
			{Name: "fresh_transcript", Type: querykind.FieldBoolean, Description: "the run started a new transcript"},
			{Name: "ended_architect", Type: querykind.FieldString, Description: "how an ended architect session was resumed, empty otherwise"},
			{Name: "end_value", Type: querykind.FieldObject, Description: "cumulative usage at the end of the run, null without one"},
			{Name: "end_value_missing", Type: querykind.FieldString, Description: "why there is no end value: not_left or unreadable, empty otherwise"},
			{Name: "usage", Type: querykind.FieldObject, Description: "usage of the run per model with cost, source and possibly-low flag, null without one"},
		},
		Filters: []querykind.Filter{
			{Name: "session", Type: querykind.FieldID, Description: "session", Multiple: true},
			{Name: "project", Type: querykind.FieldID, Description: "project of the session's owner", Multiple: true},
			{Name: "item", Type: querykind.FieldID, Description: "item of the session's owner", Multiple: true},
			{Name: "kind", Type: querykind.FieldString, Description: "kind of the session", Values: sessionKindValues, Multiple: true},
			{Name: "outcome", Type: querykind.FieldString, Description: "outcome kind", Values: outcomeKindValues, Multiple: true},
			{Name: "running", Type: querykind.FieldBoolean, Description: "true for runs that have not ended, false for runs that have"},
			{Name: "started_from", Type: querykind.FieldTime, Description: "runs started at or after this time"},
			{Name: "started_to", Type: querykind.FieldTime, Description: "runs started before this time"},
		},
		Tables: []string{"agent_runs", "agent_run_model_usage"},
	}
}

func (k runKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	sessions, bySession, err := sessionScope(db, req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	l := listing[store.RunRow]{
		kind:  d.Name,
		parts: 2,
		order: "started_at, id",
		build: func() (*gorm.DB, error) {
			q := db.Model(&store.RunRow{})
			if bySession {
				q = q.Where("session_id IN ?", sessions)
			}
			q = whereIn(q, req.Filter, "outcome", "outcome_kind")
			if running, ok := req.Filter["running"].(bool); ok {
				if running {
					q = q.Where("ended_at IS NULL")
				} else {
					q = q.Where("ended_at IS NOT NULL")
				}
			}
			return whereTimeRange(q, req.Filter, "started_from", "started_to", "started_at")
		},
		after: func(q *gorm.DB, key []string) (*gorm.DB, error) {
			return afterTime(q, "started_at", key)
		},
		key: func(r store.RunRow) []string { return []string{timeText(r.StartedAt), string(r.ID)} },
	}
	rows, total, next, err := l.page(req)
	if err != nil {
		return querykind.Page{}, err
	}
	items := make([]querykind.Summary, len(rows))
	for i, r := range rows {
		status := runningStatus
		if r.OutcomeKind != nil {
			status = string(*r.OutcomeKind)
		}
		items[i] = querykind.Summary{
			ID:     string(r.ID),
			Title:  fmt.Sprintf("run of session %s", r.SessionID),
			Status: status,
			Time:   r.StartedAt,
		}
	}
	return querykind.Page{Items: items, Total: total, Next: next}, nil
}

// sessionScope returns the sessions the session-level filters of a run
// selection allow, and whether any such filter is set. The sessions are read
// in their own statement, which the tenant plugin scopes.
func sessionScope(db *gorm.DB, filter map[string]any) ([]string, bool, error) {
	keys := []string{"session", "project", "item", "kind"}
	set := false
	for _, k := range keys {
		if _, ok := filter[k]; ok {
			set = true
		}
	}
	if !set {
		return nil, false, nil
	}
	q := db.Model(&store.SessionRow{})
	q = whereIn(q, filter, "session", "id")
	q = whereIn(q, filter, "project", "project_id")
	q = whereIn(q, filter, "item", "item_id")
	q = whereIn(q, filter, "kind", "kind")
	ids := []string{}
	if err := q.Pluck("id", &ids).Error; err != nil {
		return nil, false, err
	}
	return ids, true, nil
}

func (runKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	db, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	row, err := getRow[store.RunRow](db, "id = ?", id)
	if err != nil {
		return nil, err
	}
	session, err := getRow[store.SessionRow](db, "id = ?", string(row.SessionID))
	if err != nil {
		return nil, fmt.Errorf("run %s: session %s: %w", row.ID, row.SessionID, err)
	}
	var usage []store.RunModelUsageRow
	if err := db.Where("run_id = ?", id).Order("role, model").Find(&usage).Error; err != nil {
		return nil, err
	}
	owner := sessionOwner(session)
	return querykind.Record{
		"id":                 string(row.ID),
		"session":            string(row.SessionID),
		"kind":               string(session.Kind),
		"owner":              ownerObject(owner),
		"layer":              string(agent.LayerOf(session.Kind, owner)),
		"allowed_kinds":      strs(row.AllowedKinds),
		"credentials":        strs(row.Credentials),
		"command":            string(row.CommandID),
		"unknown_reason":     row.UnknownReason,
		"started_at":         timeText(row.StartedAt),
		"ended_at":           optionalTimeText(row.EndedAt),
		"stop_requested_at":  optionalTimeText(row.StopRequestedAt),
		"interrupted":        row.Interrupted,
		"terminated_by_user": row.TerminatedByUser,
		"outcome":            outcomeObject(row.Outcome),
		"model":              row.ModelName,
		"message":            row.Message,
		"command_line":       strs(row.CommandLine),
		"fresh_transcript":   row.FreshTranscript,
		"ended_architect":    string(row.EndedArchitect),
		"end_value":          endValueObject(row, usage),
		"end_value_missing":  row.EndValueMissing,
		"usage":              usageObject(row, usage),
	}, nil
}

func modelTokens(rows []store.RunModelUsageRow, role string) []any {
	out := []any{}
	for _, m := range rows {
		if m.Role != role {
			continue
		}
		out = append(out, map[string]any{
			"model": m.ModelName, "input_tokens": m.InputTokens, "output_tokens": m.OutputTokens,
			"cache_read_tokens": m.CacheReadTokens, "cache_write_tokens": m.CacheWriteTokens,
		})
	}
	return out
}

// endValueObject writes the end value of the run, nil without one.
func endValueObject(r store.RunRow, usage []store.RunModelUsageRow) any {
	models := modelTokens(usage, store.UsageRoleEnd)
	if r.EndValueCost == nil && len(models) == 0 {
		return nil
	}
	return map[string]any{"models": models, "cost_micro_usd": cost(r.EndValueCost), "no_cost": r.EndValueNoCost}
}

// usageObject writes the usage of the run, nil without one.
func usageObject(r store.RunRow, usage []store.RunModelUsageRow) any {
	if r.UsageSource == "" {
		return nil
	}
	return map[string]any{
		"models":         modelTokens(usage, store.UsageRoleUsage),
		"cost_micro_usd": cost(r.UsageCost),
		"no_cost":        r.UsageNoCost,
		"source":         string(r.UsageSource),
		"possibly_low":   r.UsagePossiblyLow,
	}
}

func cost[T ~int64](c *T) int64 {
	if c == nil {
		return 0
	}
	return int64(*c)
}

// outcomeObject writes the outcome, nil for none.
func outcomeObject(o *agent.Outcome) any {
	if o == nil {
		return nil
	}
	unconfirmed := make([]string, len(o.UnconfirmedMessages))
	for i, m := range o.UnconfirmedMessages {
		unconfirmed[i] = string(m)
	}
	out := map[string]any{
		"kind":                    string(o.Kind),
		"problems":                strs(o.Problems),
		"reset_at":                nil,
		"never_confirmed_started": o.NeverConfirmedStarted,
		"session_not_begun":       o.SessionNotBegun,
		"unconfirmed_messages":    unconfirmed,
		"not_started_reason":      string(o.NotStartedReason),
		"missing_credentials":     strs(o.MissingCredentials),
		"result":                  nil,
	}
	if !o.ResetAt.IsZero() {
		out["reset_at"] = timeText(o.ResetAt)
	}
	if o.Result != nil {
		replies := make([]any, len(o.Result.Replies))
		for i, r := range o.Result.Replies {
			replies[i] = map[string]any{"to": r.To, "text": r.Text}
		}
		out["result"] = map[string]any{"kind": o.Result.Kind, "replies": replies, "raw": o.Result.Raw}
	}
	return out
}
