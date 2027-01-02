package assembly

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/executor"
	"github.com/wangzw/deepflow/internal/train/internal/line"
	"github.com/wangzw/deepflow/internal/train/internal/query"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/service"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

var (
	_ executor.Line       = (*line.Lines)(nil)
	_ line.ActionRecorder = (*executor.Executor)(nil)
	_ train.Operations    = (*Instance)(nil)
	_ train.Reader        = (*Instance)(nil)
	_ querykind.Source    = (*Instance)(nil)
)

// Config is what Assemble builds the train module from; every field is required.
type Config struct {
	// DB is the service's database handle, with speed's tenant plugin installed and train's migrations applied.
	DB *gorm.DB
	// Roster lists the tenants whose projects the module processes and whose action records it runs.
	Roster tenant.Catalog
	// Clock gives the time of every processing, back-off and poll.
	Clock clock.Clock
	// Projects, Materials, Checks and Branches are external's capabilities behind train's port to the platform.
	Projects  external.Projects
	Materials external.Materials
	Checks    external.Checks
	Branches  external.Branches
	// Sandboxes, Commands and Credentials are exec's capabilities behind train's port to the project sandbox.
	Sandboxes   exec.Sandboxes
	Commands    exec.Commands
	Credentials exec.Credentials
}

// Instance is the train module: it implements train.Operations, train.Reader and querykind.Source over one store,
// with a processing line per project and the execution of the action records behind them. It is safe for
// concurrent use.
type Instance struct {
	*service.Service
	*query.Queries

	store   *store.Store
	lines   processingLines
	actions actionExecution
}

type processingLines interface {
	executor.Line
	Start(ctx context.Context) error
	Stop(ctx context.Context) error
}

type actionExecution interface {
	Start(ctx context.Context, line executor.Line) error
	Stop(ctx context.Context) error
}

// Assemble builds the module from c without starting anything or writing to the database. It returns an error
// naming each nil field of c.
func Assemble(c Config) (*Instance, error) {
	var missing []string
	for _, f := range []struct {
		name string
		set  bool
	}{
		{"DB", c.DB != nil},
		{"Roster", c.Roster != nil},
		{"Clock", c.Clock != nil},
		{"Projects", c.Projects != nil},
		{"Materials", c.Materials != nil},
		{"Checks", c.Checks != nil},
		{"Branches", c.Branches != nil},
		{"Sandboxes", c.Sandboxes != nil},
		{"Commands", c.Commands != nil},
		{"Credentials", c.Credentials != nil},
	} {
		if !f.set {
			missing = append(missing, "Config."+f.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("train: nil %s", strings.Join(missing, ", "))
	}
	st, err := store.New(store.Config{DB: c.DB, Seq: changeseq.New()})
	if err != nil {
		return nil, fmt.Errorf("train: %w", err)
	}
	ext := newExternalAdapter(c.Projects, c.Materials, c.Checks, c.Branches)
	actions, err := executor.New(executor.Config{
		Repo: st, Exec: newExecAdapter(c.Sandboxes, c.Commands, c.Credentials), External: ext, Clock: c.Clock,
		Tenants: c.Roster,
	})
	if err != nil {
		return nil, fmt.Errorf("train: %w", err)
	}
	lines, err := line.New(line.Config{Store: st, Projects: ext, Roster: c.Roster, Clock: c.Clock, Actions: actions})
	if err != nil {
		return nil, fmt.Errorf("train: %w", err)
	}
	svc, err := service.New(service.Config{Store: st, Lines: lines})
	if err != nil {
		return nil, fmt.Errorf("train: %w", err)
	}
	loader, err := line.NewLoader(st)
	if err != nil {
		return nil, fmt.Errorf("train: %w", err)
	}
	queries, err := query.New(query.Config{Store: st, Snapshots: loader})
	if err != nil {
		return nil, fmt.Errorf("train: %w", err)
	}
	return &Instance{Service: svc, Queries: queries, store: st, lines: lines, actions: actions}, nil
}

// Kinds returns train's query kinds, which read through the instance.
func (i *Instance) Kinds() []querykind.Kind { return querykinds.Kinds(i.store, i) }

// Start starts the processing lines, which process every project once, then the execution of the action records,
// which takes up the unfinished ones, and writes one Info record through ctx's logger. When either start fails it
// stops what it started and returns the error.
func (i *Instance) Start(ctx context.Context) error {
	if err := i.lines.Start(ctx); err != nil {
		return errors.Join(fmt.Errorf("train: start the processing lines: %w", err), i.lines.Stop(ctx))
	}
	if err := i.actions.Start(ctx, i.lines); err != nil {
		return errors.Join(fmt.Errorf("train: start the action records: %w", err), i.Stop(ctx))
	}
	log.FromContext(ctx).InfoContext(ctx, "startup: processing lines and action records started")
	return nil
}

// Stop stops the execution of the action records, then the processing lines, and waits for the work they run to
// return, or for ctx to end; it returns the errors of both.
func (i *Instance) Stop(ctx context.Context) error {
	return errors.Join(i.actions.Stop(ctx), i.lines.Stop(ctx))
}
