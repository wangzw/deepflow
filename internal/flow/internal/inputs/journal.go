package inputs

import (
	"context"
	"fmt"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// Waker wakes the processing line of project in the tenant ctx carries; the
// empty project names the tenant's service-level line.
type Waker interface {
	Wake(ctx context.Context, project ids.ProjectID)
}

// Journal adds the engine's own inputs in the caller's transaction and wakes
// the line that handles each new one once that transaction has committed.
type Journal struct {
	store store.Processing
	waker Waker
}

// NewJournal returns a Journal that adds inputs through s and wakes lines
// through w. A nil s or w is core.ErrInvalid.
func NewJournal(s store.Processing, w Waker) (*Journal, error) {
	switch {
	case s == nil:
		return nil, fmt.Errorf("%w: journal without a store", core.ErrInvalid)
	case w == nil:
		return nil, fmt.Errorf("%w: journal without a waker", core.ErrInvalid)
	}
	return &Journal{store: s, waker: w}, nil
}

// Add validates and encodes in and adds it in tx, the transaction of the
// store's Transact that ctx comes from. A new input is returned with true,
// and a wake of in.Project's line is registered with db.AfterCommit, so it
// runs only after the commit and never after a rollback. An input with the
// same kind and identity in the project is returned as stored, with false,
// and wakes nothing. An input Encode refuses, the store's error and
// db.AfterCommit's error when ctx carries no transaction are returned.
func (j *Journal) Add(ctx context.Context, tx *gorm.DB, in core.Input) (store.Input, bool, error) {
	rec, err := Encode(in)
	if err != nil {
		return store.Input{}, false, err
	}
	rec, added, err := j.store.AddInput(ctx, tx, rec)
	switch {
	case err != nil:
		return store.Input{}, false, err
	case !added:
		return rec, false, nil
	}
	project := in.Project
	err = db.AfterCommit(ctx, func(ctx context.Context) { j.waker.Wake(ctx, project) })
	if err != nil {
		return store.Input{}, false, fmt.Errorf("flow inputs: waking the line of input %s: %w", in.Kind, err)
	}
	return rec, true, nil
}
