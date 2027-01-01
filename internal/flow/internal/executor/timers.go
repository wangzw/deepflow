package executor

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/vislake/speed/pkg/log"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// fireTimers turns the timers of ctx's tenant due by now into the engine's
// own inputs. Each project's due timers become inputs and are deleted in one
// transaction, after whose commit the project's line is woken when an input
// was added; a timer that is not a valid timer input is deleted without one
// and logged. A failed transaction changes nothing of its project and the
// other projects still fire; the error returned names the first failure's
// project and class, never its text.
func fireTimers(ctx context.Context, repo store.Repository, lines LineWaker, now time.Time) error {
	due, err := repo.Timers(ctx, nil, store.TimerFilter{DueBy: &now})
	if err != nil {
		return fmt.Errorf("flow executor: reading the due timers failed; class %s", errclass.Of(err))
	}
	var projects []ids.ProjectID
	for _, t := range due {
		if !slices.Contains(projects, t.Project) {
			projects = append(projects, t.Project)
		}
	}
	var failed error
	for _, p := range projects {
		added, err := fireProject(ctx, repo, p, now)
		switch {
		case err != nil && failed == nil:
			failed = fmt.Errorf("flow executor: firing the due timers of project %q failed; class %s", p, errclass.Of(err))
		case err == nil && added:
			lines.Wake(ctx, p)
		}
	}
	return failed
}

// fireProject fires project's timers due by now in one transaction and
// reports whether it added an input.
func fireProject(ctx context.Context, repo store.Repository, project ids.ProjectID, now time.Time) (bool, error) {
	type drop struct{ key, kind, class string }
	var added bool
	var drops []drop
	err := repo.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		added, drops = false, nil
		timers, err := repo.Timers(ctx, tx, store.TimerFilter{Projects: []ids.ProjectID{project}, DueBy: &now})
		if err != nil {
			return err
		}
		for _, t := range timers {
			if in, err := timerInput(t, now); err != nil {
				drops = append(drops, drop{t.Key, t.Kind, errclass.Of(err, errclass.Named{Err: core.ErrInvalid, Name: "invalid"})})
			} else {
				_, ok, err := repo.AddInput(ctx, tx, in)
				if err != nil {
					return err
				}
				added = added || ok
			}
			if _, err := repo.DeleteTimer(ctx, tx, project, t.Key); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	for _, d := range drops {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "flow executor: dropped a timer that is not a valid timer input",
			slog.String("class", d.class), slog.String("project", string(project)),
			slog.String("key", d.key), slog.String("kind", d.kind))
	}
	return added, nil
}

// timerInput is the own input the due timer t becomes at now: its kind is
// the timer's and its payload the JSON of core.TimerInput. It returns
// core.ErrInvalid when that input is not valid.
func timerInput(t store.Timer, now time.Time) (store.Input, error) {
	p := core.TimerInput{
		Key:     t.Key,
		Object:  core.ObjectRef{Kind: core.ObjectKind(t.Object.Kind), ID: t.Object.ID},
		Due:     t.DueAt,
		Payload: t.Payload,
	}
	in := core.Input{Kind: core.InputKind(t.Kind), Identity: p.Identity(), Project: t.Project, At: now, Payload: p}
	if err := in.Validate(); err != nil {
		return store.Input{}, err
	}
	payload, err := json.Marshal(p)
	if err != nil {
		return store.Input{}, err
	}
	return store.Input{Project: t.Project, Kind: t.Kind, Identity: in.Identity, Payload: payload, At: now}, nil
}
