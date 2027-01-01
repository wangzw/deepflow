package records

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/startup"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

// Startup is startup.Records over exec's store. Safe for concurrent use.
type Startup struct{ h *gorm.DB }

var _ startup.Records = (*Startup)(nil)

// NewStartup returns the startup check's records on the database handle h.
func NewStartup(h *gorm.DB) *Startup { return &Startup{h: h} }

// Unfinished is store.UnfinishedCommands of every sandbox of the tenant.
func (s *Startup) Unfinished(ctx context.Context) ([]startup.Command, error) {
	return read(ctx, s.h, func(tx *gorm.DB) ([]startup.Command, error) {
		got, err := store.UnfinishedCommands(ctx, tx, "")
		return convert(got, func(c store.Command) startup.Command {
			return startup.Command{ID: c.ID, State: c.State, BackendCommandID: c.BackendCommandID}
		}), err
	})
}

// EndQueued ends a queued record as lost at at, never confirmed started. A
// record in another state fails with an error matching startup.ErrNotQueued
// and is not changed; an unknown one with exec.ErrNoSuchCommand.
func (s *Startup) EndQueued(ctx context.Context, id ids.CommandID, at time.Time) error {
	finished, lost, confirmed := exec.CommandFinished, exec.EndLost, false
	_, err := write(ctx, s.h, func(ctx context.Context, tx *gorm.DB) (store.Command, error) {
		return store.UpdateCommand(ctx, tx, id, []exec.CommandState{exec.CommandQueued}, store.CommandUpdate{
			State:            &finished,
			Reason:           &lost,
			FinishedAt:       &at,
			ConfirmedStarted: &confirmed,
		})
	})
	var se *store.StateError
	if errors.As(err, &se) {
		return fmt.Errorf("records: %s %s is %s: %w", se.Record, id, se.State, startup.ErrNotQueued)
	}
	return err
}
