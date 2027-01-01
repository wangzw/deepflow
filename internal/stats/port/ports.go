package port

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

// ErrNotFound is returned by Projects.Project and Items.Item for an id that is
// not a confirmed project or not a task or unit.
var ErrNotFound = errors.New("stats/port: not found")

// Projects reads confirmed projects.
type Projects interface {
	// Project returns one project. A project whose first registration is not
	// confirmed is ErrNotFound.
	Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (tally.ProjectFact, error)
	// Projects lists the confirmed projects only.
	Projects(ctx context.Context, tx *gorm.DB) ([]tally.ProjectFact, error)
}

// Items reads the ledger's tasks and units. Only tasks and units are facts; a
// work item is ErrNotFound from Item. EndedAt is zero unless the item ended,
// and Rejections is filled for units.
type Items interface {
	// Item returns one task or unit.
	Item(ctx context.Context, tx *gorm.DB, id ids.ItemID) (tally.ItemFact, error)
	// ProjectItems returns every task and unit of a project.
	ProjectItems(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]tally.ItemFact, error)
	// UnitsOf returns the units of a task.
	UnitsOf(ctx context.Context, tx *gorm.DB, task ids.ItemID) ([]tally.ItemFact, error)
}

// RunSelect selects runs. Empty Projects and Items do not restrict. A finished
// run is selected when it ended in [EndedFrom, EndedTo), a zero bound being
// open. Running adds the runs that have not ended.
type RunSelect struct {
	Projects           []ids.ProjectID
	Items              []ids.ItemID
	EndedFrom, EndedTo time.Time
	Running            bool
}

// Runs reads the runs of sessions.
type Runs interface {
	// Runs returns the selected runs as facts.
	Runs(ctx context.Context, tx *gorm.DB, sel RunSelect) ([]tally.RunFact, error)
}

// RunDetail is telemetry's detail of one run. Complete is true only when the
// detail is intact, so that Subagents may be used for the split.
type RunDetail struct {
	Total, Subagents tally.Amount
	Complete         bool
}

// Details reads telemetry's details of runs.
type Details interface {
	// RunDetails returns the detail of each run telemetry knows; the others
	// are absent from the map.
	RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]RunDetail, error)
}
