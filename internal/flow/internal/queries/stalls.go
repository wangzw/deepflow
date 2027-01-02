package queries

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Stalls returns the stall records of sq.Project, or of every project, that
// are not cleared, and those of the service level when sq.ServiceLevel is
// set, the service level's first and then by project and recording order.
func (q *Queries) Stalls(ctx context.Context, tx *gorm.DB, sq flow.StallQuery) ([]flow.StallRecord, error) {
	return delegate(ctx, q, tx, sq.Validate(), func(tx *gorm.DB) ([]flow.StallRecord, error) {
		f := store.StallFilter{PresentOnly: true}
		if sq.Project != "" {
			registered, err := q.registeredProjects(ctx, tx, sq.Project)
			if err != nil {
				return nil, err
			}
			if f.Projects = registered; sq.ServiceLevel {
				f.Projects = append(f.Projects, "")
			}
			if len(f.Projects) == 0 {
				return nil, nil
			}
		}
		stored, err := q.store.Stalls(ctx, tx, f)
		if err != nil {
			return nil, readFailed("the stalls", err)
		}
		stored = slices.DeleteFunc(stored, func(s store.Stall) bool { return s.Project == "" && !sq.ServiceLevel })
		timers, err := q.retryTimers(ctx, tx, stored)
		if err != nil {
			return nil, err
		}
		kinds, err := q.itemKinds(ctx, tx, stored)
		if err != nil {
			return nil, err
		}
		var out []flow.StallRecord
		for _, s := range stored {
			rec, err := stallRecord(s, timers, kinds)
			if err != nil {
				return nil, err
			}
			out = append(out, rec)
		}
		return out, nil
	})
}

// retryTimers returns the retry timers of the deferred inputs among stalls,
// by project and key.
func (q *Queries) retryTimers(ctx context.Context, tx *gorm.DB, stalls []store.Stall) (map[timerRef]store.Timer, error) {
	var projects []ids.ProjectID
	for _, s := range stalls {
		if s.Deferred != nil && !slices.Contains(projects, s.Project) {
			projects = append(projects, s.Project)
		}
	}
	if len(projects) == 0 {
		return nil, nil
	}
	timers, err := q.store.Timers(ctx, tx, store.TimerFilter{Projects: projects, Kinds: []string{string(core.InputTimerDeferredInputRetry)}})
	if err != nil {
		return nil, readFailed("the retry timers", err)
	}
	out := make(map[timerRef]store.Timer, len(timers))
	for _, t := range timers {
		out[timerRef{t.Project, t.Key}] = t
	}
	return out, nil
}

type timerRef struct {
	project ids.ProjectID
	key     string
}

// itemKinds returns the kind of each item the stalls name as affected; an
// item the ledger does not return is absent.
func (q *Queries) itemKinds(ctx context.Context, tx *gorm.DB, stalls []store.Stall) (map[ids.ItemID]port.ItemKind, error) {
	var items []ids.ItemID
	for _, s := range stalls {
		for _, it := range s.Affected {
			if !slices.Contains(items, it) {
				items = append(items, it)
			}
		}
	}
	if len(items) == 0 {
		return nil, nil
	}
	infos, err := q.ledger.Items(ctx, tx, items)
	if err != nil {
		return nil, readFailed("the affected items", err)
	}
	out := make(map[ids.ItemID]port.ItemKind, len(infos))
	for _, it := range infos {
		out[it.ID] = it.Kind
	}
	return out, nil
}

func stallRecord(s store.Stall, timers map[timerRef]store.Timer, kinds map[ids.ItemID]port.ItemKind) (flow.StallRecord, error) {
	kind, err := flow.ParseStallKind(s.Kind)
	if err != nil {
		return flow.StallRecord{}, fmt.Errorf("%w: stall %s: %w", core.ErrInvalid, s.Key, err)
	}
	rec := flow.StallRecord{
		ID: s.Key, Kind: kind, Project: s.Project, Run: s.Run, Since: s.RecordedAt, Detail: s.Detail,
		Object: flow.ObjectRef{Kind: flow.ObjectKind(s.Object.Kind), Project: s.Project, ID: s.Object.ID},
	}
	if s.Object.Kind == string(flow.ObjectSession) {
		rec.Session = ids.SessionID(s.Object.ID)
	}
	if s.StopsDispatch {
		if rec.Reason, err = flow.ParseDispatchStopReason(s.DispatchReason); err != nil {
			return flow.StallRecord{}, fmt.Errorf("%w: stall %s: %w", core.ErrInvalid, s.Key, err)
		}
		rec.StopsDispatch = true
	}
	for _, it := range s.Affected {
		switch kinds[it] {
		case port.ItemKindUnit:
			rec.Affected = append(rec.Affected, flow.ObjectRef{Kind: flow.ObjectUnit, Project: s.Project, ID: string(it)})
		case port.ItemKindTask:
			rec.Affected = append(rec.Affected, flow.ObjectRef{Kind: flow.ObjectTask, Project: s.Project, ID: string(it)})
		}
	}
	if s.Deferred == nil {
		return rec, nil
	}
	source, err := flow.ParseInputSource(s.Deferred.Source)
	if err != nil {
		return flow.StallRecord{}, fmt.Errorf("%w: stall %s: %w", core.ErrInvalid, s.Key, err)
	}
	rec.Deferred = &flow.DeferredInput{Source: source, Input: strconv.FormatInt(s.Deferred.Position, 10)}
	if t, ok := timers[timerRef{s.Project, fmt.Sprintf("deferred-input-retry/%s/%d", source, s.Deferred.Position)}]; ok {
		var payload struct {
			Attempts int `json:"attempts"`
		}
		if err := json.Unmarshal(t.Payload, &payload); err != nil {
			return flow.StallRecord{}, fmt.Errorf("%w: stall %s: the retry timer carries no attempts", core.ErrInvalid, s.Key)
		}
		rec.Deferred.Attempts, rec.Deferred.RetryAt = payload.Attempts, t.DueAt
	}
	return rec, nil
}
