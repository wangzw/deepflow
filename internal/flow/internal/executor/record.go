package executor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// statusPending is the status of an action record before its first outcome;
// after it, Status is the latest outcome's core.ActionStatus text.
const statusPending = "pending"

// newRecord is the record of a, recorded at at. It returns an error wrapping
// core.ErrInvalid when a fails core.Action.Validate.
func newRecord(a core.Action, at time.Time) (store.Action, error) {
	if err := a.Validate(); err != nil {
		return store.Action{}, err
	}
	return store.Action{
		Key: a.Key, Project: a.Project, Kind: string(a.Kind),
		Object:    store.Object{Kind: string(a.Object.Kind), ID: a.Object.ID},
		Advancing: a.Kind.Props().Advancing, Purpose: a.For, Payload: a.Payload,
		Status: statusPending, RecordedAt: at,
	}, nil
}

// actionOf is the action r records.
func actionOf(r store.Action) core.Action {
	return core.Action{
		Kind: core.ActionKind(r.Kind), Project: r.Project,
		Object: core.ObjectRef{Kind: core.ObjectKind(r.Object.Kind), ID: r.Object.ID},
		Key:    r.Key, For: r.Purpose, Payload: r.Payload,
	}
}

// Record adds the record of each of actions, recorded at at, in the caller's
// transaction tx. The new record of an advancing action adds one to the count
// of advancing actions recorded about its object (design-flow "核心数据结构",
// row 动作记录). An action already recorded with equal content keeps its
// record and adds nothing. It returns an error wrapping core.ErrInvalid for an
// invalid action, and one wrapping store.ErrConflict when a key is recorded
// with other content or an object would get a second unfinished advancing
// action.
func (e *Executor) Record(ctx context.Context, tx *gorm.DB, actions []core.Action, at time.Time) error {
	for _, a := range actions {
		r, err := newRecord(a, at)
		var added bool
		if err == nil {
			_, added, err = e.cfg.Repo.AddAction(ctx, tx, r)
		}
		if err == nil && added && r.Advancing {
			_, err = e.cfg.Repo.BumpActionSequence(ctx, tx, r.Project, r.Object)
		}
		if err != nil {
			return fmt.Errorf("flow executor: recording action %q: %w", a.Key, err)
		}
	}
	return nil
}

// Finish finishes at at, in the caller's transaction tx, the action whose
// result in is, when its outcome is done or not-executed and is the latest
// outcome recorded on the action (design-flow "核心数据结构", row 动作记录),
// and reports whether it did. The result of an action that is finished or no
// longer recorded finishes nothing. It returns an error wrapping ErrInvalid
// when in's payload is not a core.ActionResultInput.
func (e *Executor) Finish(ctx context.Context, tx *gorm.DB, in core.Input, at time.Time) (bool, error) {
	p, ok := in.Payload.(core.ActionResultInput)
	if !ok {
		return false, fmt.Errorf("%w: input %s is not an action result", ErrInvalid, in.Kind)
	}
	if s := p.Outcome.Status; s != core.StatusDone && s != core.StatusNotExecuted {
		return false, nil
	}
	r, err := e.cfg.Repo.Action(ctx, tx, p.Action.Key)
	if errors.Is(err, store.ErrNotFound) || err == nil && (r.FinishedAt != nil || r.Tries != p.Try) {
		return false, nil
	}
	if err == nil {
		r.FinishedAt = &at
		_, err = e.cfg.Repo.PutAction(ctx, tx, r)
	}
	if err != nil {
		return false, fmt.Errorf("flow executor: finishing action %q: %w", p.Action.Key, err)
	}
	return true, nil
}

// Update applies w at at in the caller's transaction tx: it finishes the
// recorded action, which then has no StartedAt even when an execution is
// under way, or, with Restart, lets it run again with its count toward the
// retry limit started over and the rest kept: its next execution gets the key
// its failures give, new only after a failure that started something, and is
// a resend while the record keeps StartedAt. It returns an error wrapping
// store.ErrNotFound when the action is not recorded and one wrapping
// store.ErrConflict when it is finished.
func (e *Executor) Update(ctx context.Context, tx *gorm.DB, w core.ActionWrite, at time.Time) error {
	r, err := e.cfg.Repo.Action(ctx, tx, w.Action.Key)
	if err == nil {
		if w.Restart {
			r.Counted, r.Status, r.NextTryAt = 0, statusPending, nil
		} else {
			r.FinishedAt, r.StartedAt = &at, nil
		}
		_, err = e.cfg.Repo.PutAction(ctx, tx, r)
	}
	if err != nil {
		return fmt.Errorf("flow executor: updating action %q: %w", w.Action.Key, err)
	}
	return nil
}

// PruneActions deletes, in the caller's transaction tx, the actions of
// project finished before before, except the tenant's action with the largest
// Seq, and returns how many it deleted. The retry entries of the records it
// deleted leave the retry table after the commit.
func (e *Executor) PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (int, error) {
	n, err := e.cfg.Repo.PruneActions(ctx, tx, project, before)
	if err != nil {
		return 0, fmt.Errorf("flow executor: pruning actions: %w", err)
	}
	if n == 0 {
		return 0, nil
	}
	id, _ := tenant.FromContext(ctx)
	var gone []execID
	for _, x := range e.retryEntries(id) {
		_, readErr := e.cfg.Repo.Action(ctx, tx, x.key)
		switch {
		case errors.Is(readErr, store.ErrNotFound):
			gone = append(gone, x)
		case readErr != nil:
			return 0, fmt.Errorf("flow executor: pruning actions: %w", readErr)
		}
	}
	if len(gone) == 0 {
		return n, nil
	}
	err = db.AfterCommit(ctx, func(context.Context) {
		e.mu.Lock()
		defer e.mu.Unlock()
		for _, x := range gone {
			delete(e.retry, x)
		}
	})
	if err != nil {
		return 0, fmt.Errorf("flow executor: pruning actions: %w", err)
	}
	return n, nil
}

// retryEntries returns the retry table's entries of tenant id.
func (e *Executor) retryEntries(id tenant.ID) []execID {
	e.mu.Lock()
	defer e.mu.Unlock()
	var xs []execID
	for x := range e.retry {
		if x.tenant == id {
			xs = append(xs, x)
		}
	}
	return xs
}
