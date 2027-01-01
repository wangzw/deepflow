package externaltest

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// SetState sets the observation State returns for the project.
func (f *Fake) SetState(project ids.ProjectID, s external.State) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.states[project] = s
}

// AppendChange appends c under the next number, returns the number and grows
// the sequence of ChangesAppended.
func (f *Fake) AppendChange(c external.Change) int64 {
	f.mu.Lock()
	f.lastNumber++
	c.Number = f.lastNumber
	f.changes = append(f.changes, c)
	n := c.Number
	f.mu.Unlock()
	f.appended.bump()
	return n
}

// Changes implements external.Observations.
func (f *Fake) Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]external.Change, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodChanges, Project: project, Tx: tx, Args: []any{after, limit}}); err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, invalid("limit %d is not positive", limit)
	}
	if !f.known(project) {
		return nil, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	var out []external.Change
	for _, c := range f.changes {
		if c.Project != project || c.Number <= after {
			continue
		}
		if len(out) == limit {
			break
		}
		out = append(out, c)
	}
	return out, nil
}

// State implements external.Observations.
func (f *Fake) State(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (external.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodState, Project: project, Tx: tx}); err != nil {
		return external.State{}, err
	}
	if !f.known(project) {
		return external.State{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	if _, rec, _ := f.lookup(project); rec == nil {
		return external.State{Project: project}, nil
	}
	s, ok := f.states[project]
	if !ok {
		return external.State{Project: project}, nil
	}
	return s, nil
}

// ChangesAppended implements external.Observations.
func (f *Fake) ChangesAppended() changeseq.Waiter { return &f.appended }

var _ external.Observations = (*Fake)(nil)
