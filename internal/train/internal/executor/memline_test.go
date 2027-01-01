package executor

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// memLine is a processing line for the executor's tests. It keeps one core.State per target branch in memory and
// runs a delivery as the line does: in one transaction of repo it runs finish, applies the input, runs the round
// and calls Record for each decision; it keeps the new states only when the transaction commits.
type memLine struct {
	repo  store.Repository
	exec  *Executor
	now   time.Time
	state map[string]core.State
	// emitted holds the actions of the last delivery that committed.
	emitted []core.Action
}

func newMemLine(repo store.Repository, e *Executor, now time.Time, states map[string]core.State) *memLine {
	return &memLine{repo: repo, exec: e, now: now, state: states}
}

// Deliver applies in to target's state, when in is not nil, and runs the round, after finish, all in one
// transaction; an error of any of them rolls it back and is returned.
func (l *memLine) Deliver(ctx context.Context, project ids.ProjectID, target string, in core.Input,
	finish func(ctx context.Context, tx *gorm.DB) error,
) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	var next core.State
	var emitted []core.Action
	err := l.repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		emitted = nil
		if finish != nil {
			if err := finish(ctx, tx); err != nil {
				return err
			}
		}
		state := l.state[target].Clone()
		decide := func(d core.Decision) error {
			before := state
			state = d.State
			emitted = append(emitted, d.Actions...)
			return l.exec.Record(ctx, tx, project, target, &before, &state, d.Actions, l.now)
		}
		if in != nil {
			if err := decide(core.Apply(state, in, l.now)); err != nil {
				return err
			}
		}
		if err := decide(core.Round(state, l.now)); err != nil {
			return err
		}
		next = state
		return nil
	})
	if err != nil {
		return err
	}
	l.state[target], l.emitted = next, emitted
	return nil
}

// action returns the action of the last delivery with key.
func (l *memLine) action(key core.ActionKey) core.Action {
	for _, a := range l.emitted {
		if a.Key() == key {
			return a
		}
	}
	return nil
}
