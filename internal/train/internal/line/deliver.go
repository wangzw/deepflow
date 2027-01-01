package line

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/port"
)

// Handle runs op in a processing of project on the project's line in the
// tenant of ctx and returns once the processing has committed or rolled
// back. In one transaction the processing looks the project up, loads it
// with the latest boarding entry of each unit of units, runs op (nil runs
// none), a round on every target branch, the writes and the Record calls. A
// project that Config.Projects does not find is train.ErrProjectUnknown. An
// error of op, of the load, of a write or of Record rolls everything back and
// is returned; a ctx that ends before the processing starts returns
// ctx.Err(), and Handle after Stop returns ErrStopped, both changing nothing.
func (l *Lines) Handle(ctx context.Context, project ids.ProjectID, units []ids.ItemID, op Op) error {
	p := l.proc
	return l.do(ctx, project, func(ctx context.Context) (time.Duration, error) {
		return p.transact(ctx, func(ctx context.Context, tx *gorm.DB) (time.Duration, error) {
			_, err := p.projects.Project(ctx, tx, project)
			switch {
			case errors.Is(err, port.ErrNotFound):
				return 0, fmt.Errorf("%w: %s", train.ErrProjectUnknown, project)
			case err != nil:
				return 0, fmt.Errorf("train line: look up project %s: %w", project, err)
			}
			return p.process(ctx, tx, project, units, op)
		})
	})
}

// Deliver runs a processing of project on the project's line in the tenant
// of ctx for the result of an action, and returns once it has committed or
// rolled back. In one transaction the processing runs finish (nil runs none),
// applies in (nil applies none) to target, runs a round on every target
// branch, the writes and the Record calls. A result for a target without a
// row is an error. An error of finish, of the load, of a write or of Record
// rolls everything back and is returned; a ctx that ends before the
// processing starts returns ctx.Err(), and Deliver after Stop returns
// ErrStopped, both changing nothing.
func (l *Lines) Deliver(ctx context.Context, project ids.ProjectID, target string, in core.Input,
	finish func(ctx context.Context, tx *gorm.DB) error,
) error {
	p := l.proc
	apply := func(ctx context.Context, _ *gorm.DB, pr *Processing) error {
		if in == nil {
			return nil
		}
		if _, ok := pr.index(target); !ok {
			return fmt.Errorf("train line: project %s: a result for target %q, which has no row", project, target)
		}
		_, _, err := pr.Apply(ctx, target, in)
		return err
	}
	return l.do(ctx, project, func(ctx context.Context) (time.Duration, error) {
		return p.transact(ctx, func(ctx context.Context, tx *gorm.DB) (time.Duration, error) {
			if finish != nil {
				if err := finish(ctx, tx); err != nil {
					return 0, err
				}
			}
			return p.process(ctx, tx, project, nil, apply)
		})
	})
}
