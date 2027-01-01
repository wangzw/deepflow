package line

import (
	"context"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// Router gives the routes an input is registered by.
type Router interface {
	// Route returns the routes of in in the order registration applies them,
	// the items of one result in the order of design-flow "输入的清单",
	// first paragraph; none for an input that registers nothing. It reads in
	// tx, the line's transaction, and writes nothing.
	Route(ctx context.Context, tx *gorm.DB, in core.Input) ([]core.Route, error)
}

// Loader reads the state the rules decide on.
type Loader interface {
	// Load returns the snapshot of project at now with the objects of scope
	// and what their rows read; with scope.Whole, every open item, every
	// report and the dispatcher queue. It reads in tx and writes nothing.
	// The snapshot of a step's first Load, read before registration, is the
	// pre DecideFunc gets: it must also hold, as they are before
	// registration, every unit that the flow writes and actions registered
	// on it name, since core.DecidedSet reads whether such a unit counts as
	// a running engineer, and the session an action result is routed to,
	// built from its runs whether or not its owner is held, since
	// core.DecidedSet decides that session's owner again.
	Load(ctx context.Context, tx *gorm.DB, project ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error)
}

// RecordWriter writes flow's records other than stall records, timers and
// action records.
type RecordWriter interface {
	// Write applies w, a write of any kind but core.StallWrite,
	// core.TimerWrite and core.ActionWrite, to the records of project in tx.
	// at is the Now of the snapshots the step's rules read, the instant the
	// records of that step carry.
	Write(ctx context.Context, tx *gorm.DB, project ids.ProjectID, w core.FlowWrite, at time.Time) error
}

// DecideFunc returns what the engine decides again after the registration
// reg (design-flow "处理一条输入"), reading in tx. reg has passed
// core.Registration.Validate. pre is the snapshot read before registration;
// it holds, as they were then, the objects of reg.Routes and every unit that
// reg.Flow and reg.Actions name, which core.DecidedSet reads. A nil
// DecideFunc decides the whole project again.
type DecideFunc func(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, reg core.Registration) (core.Scope, error)

// Preparer does the work an input needs before its transaction, such as the
// copy of plan files (design-flow "计划的生效").
type Preparer interface {
	// Prepare returns in with what it prepared; Kind, Identity and Project
	// are unchanged. It runs outside any transaction and may run again for
	// the same input.
	Prepare(ctx context.Context, in core.Input) (core.Input, error)
}

// Checker answers, inside the line's transaction and before registration,
// the checks an input's rules need, such as whether the dependencies of a
// plan make a cycle (design-flow "计划的生效").
type Checker interface {
	// Check returns in with the answers in its Prepared; Kind, Identity and
	// Project are unchanged. pre is the snapshot of the step's first Load.
	// It reads only the database, in tx, and writes nothing.
	Check(ctx context.Context, tx *gorm.DB, pre *core.Snapshot, in core.Input) (core.Input, error)
}

// ActionRecorder keeps the action records (design-flow "核心数据结构", row
// 动作记录) in the line's transaction.
type ActionRecorder interface {
	// Record adds at at the record of each action. A record with the same
	// key and content is kept; other content, or a second unfinished
	// advancing action about one object, is store.ErrConflict, wrapped.
	Record(ctx context.Context, tx *gorm.DB, actions []core.Action, at time.Time) error
	// Finish finishes at at the action whose result in is, when its outcome
	// is done or not executed and is the latest recorded, and reports
	// whether it did.
	Finish(ctx context.Context, tx *gorm.DB, in core.Input, at time.Time) (bool, error)
	// Update applies w at at.
	Update(ctx context.Context, tx *gorm.DB, w core.ActionWrite, at time.Time) error
	// PruneActions deletes the action records of project finished before
	// before and returns how many it deleted.
	PruneActions(ctx context.Context, tx *gorm.DB, project ids.ProjectID, before time.Time) (int, error)
}

// ActionWaker wakes the executor after a commit that recorded an action,
// applied a core.ActionWrite or put or cancelled a timer.
type ActionWaker interface {
	// Wake returns without waiting for the executor.
	Wake()
}

// Roster lists the tenants; speed's tenant.Catalog satisfies it.
type Roster interface {
	List(ctx context.Context) ([]tenant.Tenant, error)
	EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error)
}
