package records

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Loader reads the snapshot a decision of a project's processing line reads
// (design-flow "现状的构成") from the ledger, agent's runs and flow's records
// in the caller's transaction; it writes nothing. It is safe for concurrent
// use.
type Loader struct {
	repo   store.Repository
	ledger port.LedgerReader
	agent  port.Agent
	train  port.Train
	clock  clock.Clock
}

// NewLoader returns a Loader over repo and the reads of the ledger, agent and
// train; clk gives the time of the snapshots RecheckSnapshot returns.
func NewLoader(repo store.Repository, ledger port.LedgerReader, agent port.Agent, train port.Train, clk clock.Clock) *Loader {
	return &Loader{repo: repo, ledger: ledger, agent: agent, train: train, clock: clk}
}

// Load returns the snapshot of project at now, read in tx, the caller's
// transaction of the store's Transact. It holds the units, tasks and reports
// of scope, each with the ledger's values and flow's records; a whole scope
// stands for every open unit and task of project, its ended units whose
// close-out is unfinished, that is whose records remain, its ended tasks
// with a question or the user's words neither delivered to their architect
// nor answered, and every report it received. With them it holds:
//
//   - every open unit of project when scope includes the dispatcher, whose
//     queue reads them;
//   - the task of each unit of scope, and the units of each task so held,
//     the ended ones too while the task has not ended, as its rules read
//     what they are, the pending items on them among it;
//   - the items that the dependencies, the waits and the unreleased holds of
//     scope's units and tasks name as counterpart, in any project, a work
//     item standing for its unit;
//   - for each unfinished urgent unit of project in scope, the items its
//     dependencies, waits and unreleased holds lead to, from one counterpart
//     to the next, a task standing for its units that have not ended
//     (design-flow "目标分支故障");
//   - every task registered for each report held, ended ones included;
//   - every unit of project whose engineer counts as running (design-flow
//     "单元从开工到批准"): the engine's run record of its engineer holds a
//     current run, or it has an unfinished action to start its engineer or
//     to prepare its worktree;
//   - the project's own state and train's target branches of project,
//     whatever the scope;
//   - the number of advancing actions ever recorded about each unit, task
//     and report held and about the project;
//   - the sessions of the units, tasks and reports held, of the open entries
//     of the dispatcher queue and of scope, each with all its runs, a session
//     of scope without a run left out, and the project's open stall records;
//   - the run records of the units, tasks and reports held, which give the
//     state of their runs.
//
// For the service level, whose project is empty, it holds the policy alone.
// At both levels it also holds the action records that scope.Actions names
// and the store holds. It returns the errors of the reads wrapped.
func (l *Loader) Load(ctx context.Context, tx *gorm.DB, project ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
	r := &reading{Loader: l, ctx: ctx, tx: tx, named: scope.Sessions, s: &core.Snapshot{
		Project: project, Now: now, Units: map[ids.ItemID]*core.UnitView{}, Tasks: map[ids.ItemID]*core.TaskView{},
		Reports: map[ids.ReportID]*core.ReportView{}, Branches: map[string]port.TargetBranchState{},
		Sessions: map[ids.SessionID]*core.SessionView{}, Runs: map[ids.RunID]*core.RunView{},
	}}
	if err := r.load(scope); err != nil {
		return nil, fmt.Errorf("records: load: %w", err)
	}
	return r.s, nil
}

// RecheckSnapshot returns the snapshot of a's project at the clock's time
// that Load returns for a scope of a's object, read in tx, for the re-check
// of a before it is executed (design-flow "处理一条输入").
func (l *Loader) RecheckSnapshot(ctx context.Context, tx *gorm.DB, a core.Action) (*core.Snapshot, error) {
	var scope core.Scope
	switch id := a.Object.ID; a.Object.Kind {
	case core.ObjectUnit:
		scope.Units = []ids.ItemID{ids.ItemID(id)}
	case core.ObjectTask:
		scope.Tasks = []ids.ItemID{ids.ItemID(id)}
	case core.ObjectReport:
		scope.Reports = []ids.ReportID{ids.ReportID(id)}
	case core.ObjectProject:
		scope.Dispatcher = true
	case core.ObjectTargetBranch:
		scope.Branches = []string{id}
	}
	return l.Load(ctx, tx, a.Project, scope, clock.NowUTC(l.clock))
}

// reading is one call of Load. named are the sessions of its scope; units,
// tasks, items and objects list the units and tasks held once the ledger's
// values are read, objects the units first.
type reading struct {
	*Loader
	ctx     context.Context
	tx      *gorm.DB
	s       *core.Snapshot
	named   []ids.SessionID
	units   []ids.ItemID
	tasks   []ids.ItemID
	items   []ids.ItemID
	objects []store.Object
}

// load reads the policy and, for a project, the ledger's values of the items
// and the reports Load holds, then flow's records of everything held, the
// project's own state and train's target branches, then the sessions, which
// read the dispatcher queue of the project's state, and last the run
// records, which read whether a stop was asked for a run.
func (r *reading) load(scope core.Scope) error {
	if err := r.policy(); err != nil {
		return err
	}
	if err := r.actions(scope.Actions); err != nil || r.s.Project == "" {
		return err
	}
	if scope.Whole {
		if err := r.whole(&scope); err != nil {
			return err
		}
	}
	if scope.Dispatcher && !scope.Whole {
		open, err := r.ledger.OpenItems(r.ctx, r.tx, r.s.Project)
		if err != nil {
			return err
		}
		scope.Units = slices.Clone(scope.Units)
		for _, in := range open {
			if in.Kind == port.ItemKindUnit {
				scope.Units = append(scope.Units, in.ID)
			}
		}
		scope.Units = unique(scope.Units)
	}
	units, tasks := scope.Units, scope.Tasks
	running, err := r.runningEngineers()
	if err != nil {
		return err
	}
	if err = r.ledgerUnits(units); err != nil {
		return err
	}
	owners := slices.Clone(tasks)
	for _, id := range units {
		owners = append(owners, r.s.Units[id].Ledger.Task)
	}
	if err = r.ledgerTasks(owners); err != nil {
		return err
	}
	more, moreTasks, err := r.counterparts(units, tasks)
	if err != nil {
		return err
	}
	for _, t := range r.s.Tasks {
		for _, u := range t.Ledger.Units {
			if !u.Status.Ended() || !t.Ledger.Status.Ended() {
				more = append(more, u.ID)
			}
		}
	}
	if err = r.ledgerUnits(append(more, running...)); err != nil {
		return err
	}
	if err = r.ledgerTasks(moreTasks); err != nil {
		return err
	}
	if err = r.reports(scope); err != nil {
		return err
	}
	if err = r.urgentChain(units); err != nil {
		return err
	}
	if err = r.queuedUnits(); err != nil {
		return err
	}
	r.units, r.tasks = keys(r.s.Units), keys(r.s.Tasks)
	r.items = append(slices.Clone(r.units), r.tasks...)
	for _, id := range r.units {
		r.objects = append(r.objects, object(flow.ObjectUnit, id))
	}
	for _, id := range r.tasks {
		r.objects = append(r.objects, object(flow.ObjectTask, id))
	}
	reads := []func() error{r.projectView, r.branches, r.advancing, r.sequences}
	if len(r.items) > 0 {
		reads = append(reads, r.unitRecords, r.trainRecords, r.taskRecords, r.queues, r.deliveries)
	}
	reads = append(reads, r.sessions, r.runRecords)
	for _, read := range reads {
		if err := read(); err != nil {
			return err
		}
	}
	return nil
}

// actions holds the action record of each of keys that the store holds; a
// status that is no core.ActionStatus, as before the first outcome, reads as
// none.
func (r *reading) actions(keys []ids.IdempotencyKey) error {
	for _, key := range keys {
		a, err := r.repo.Action(r.ctx, r.tx, key)
		if errors.Is(err, store.ErrNotFound) {
			continue
		}
		if err != nil {
			return err
		}
		status := core.ActionStatus(a.Status)
		if !status.Valid() {
			status = ""
		}
		if r.s.Actions == nil {
			r.s.Actions = map[ids.IdempotencyKey]*core.ActionView{}
		}
		r.s.Actions[key] = &core.ActionView{
			Ref: core.ActionRef{Kind: core.ActionKind(a.Kind), Key: a.Key, Object: core.ObjectRef{Kind: core.ObjectKind(a.Object.Kind), ID: a.Object.ID}},
			For: a.Purpose, Status: status, Finished: a.FinishedAt != nil,
		}
	}
	return nil
}

// runningEngineers returns the units of the project whose engineer counts as
// running.
func (r *reading) runningEngineers() ([]ids.ItemID, error) {
	current, err := r.repo.RunRecords(r.ctx, r.tx, store.RunRecordFilter{
		Projects: []ids.ProjectID{r.s.Project}, Roles: []string{string(port.SessionKindEngineer)}, Current: true,
	})
	if err != nil {
		return nil, err
	}
	var out []ids.ItemID
	for _, rec := range current {
		if rec.Object.Kind == string(flow.ObjectUnit) {
			out = append(out, ids.ItemID(rec.Object.ID))
		}
	}
	starts, err := r.repo.Actions(r.ctx, r.tx, store.ActionFilter{
		Projects: []ids.ProjectID{r.s.Project}, Unfinished: true,
		Kinds: []string{string(core.ActionStartEngineer), string(core.ActionPrepareWorktree)},
	})
	if err != nil {
		return nil, err
	}
	for _, a := range starts {
		out = append(out, ids.ItemID(a.Object.ID))
	}
	return out, nil
}

// queuedUnits holds, with the ledger's values, the units that the open
// entries of the architect queues of the tasks held name, which order the
// entries by priority and user pause though they may have ended or belong to
// another task.
func (r *reading) queuedUnits() error {
	owners := make([]store.Object, 0, len(r.s.Tasks))
	for _, id := range keys(r.s.Tasks) {
		owners = append(owners, object(flow.ObjectTask, id))
	}
	if len(owners) == 0 {
		return nil
	}
	items, err := r.repo.QueueItems(r.ctx, r.tx, store.QueueFilter{
		Projects: []ids.ProjectID{r.s.Project}, Owners: owners, Boxes: []string{BoxArchitect}, OpenOnly: true,
	})
	if err != nil {
		return err
	}
	var named []ids.ItemID
	for _, q := range items {
		named = append(named, q.Units...)
	}
	return r.ledgerUnits(named)
}

// counterparts returns the units and the tasks that the dependencies, the
// waits and the unreleased holds of the given units and tasks name, a work
// item standing for its unit.
func (r *reading) counterparts(units, tasks []ids.ItemID) (cu, ct []ids.ItemID, err error) {
	var named []ids.ItemID
	holds := func(hs []port.Hold) {
		for _, h := range hs {
			if h.Counterpart != "" && h.ReleasedAt == nil {
				named = append(named, h.Counterpart)
			}
		}
	}
	for _, id := range units {
		v := &r.s.Units[id].Ledger
		for _, d := range slices.Concat(v.Dependencies, v.Waits) {
			named = append(named, d.Dependency.Counterpart)
		}
		holds(v.Holds)
	}
	for _, id := range tasks {
		holds(r.s.Tasks[id].Ledger.Holds)
	}
	if named = unique(named); len(named) == 0 {
		return nil, nil, nil
	}
	infos, err := r.ledger.Items(r.ctx, r.tx, named)
	if err != nil {
		return nil, nil, err
	}
	for _, in := range infos {
		switch in.Kind {
		case port.ItemKindUnit, port.ItemKindWorkItem:
			cu = append(cu, in.Unit)
		case port.ItemKindTask:
			ct = append(ct, in.ID)
		}
	}
	return cu, ct, nil
}

// ledgerUnits holds the units of list not held yet, with the ledger's values.
func (r *reading) ledgerUnits(list []ids.ItemID) error {
	if list = missing(list, r.s.Units); len(list) == 0 {
		return nil
	}
	values, err := r.ledger.Units(r.ctx, r.tx, list)
	if err != nil {
		return err
	}
	for _, v := range values {
		r.s.Units[v.ID] = &core.UnitView{Ledger: v, Flow: core.UnitRecords{Run: flow.RunNone}}
	}
	return nil
}

// ledgerTasks holds the tasks of list not held yet, with the ledger's values.
func (r *reading) ledgerTasks(list []ids.ItemID) error {
	if list = missing(list, r.s.Tasks); len(list) == 0 {
		return nil
	}
	values, err := r.ledger.Tasks(r.ctx, r.tx, list)
	if err != nil {
		return err
	}
	for _, v := range values {
		r.s.Tasks[v.ID] = &core.TaskView{Ledger: v, Run: flow.RunNone}
	}
	return nil
}

// missing returns the identifiers of list that are not empty and not keys of
// held, sorted, each once.
func missing[V any](list []ids.ItemID, held map[ids.ItemID]V) []ids.ItemID {
	return slices.DeleteFunc(unique(list), func(id ids.ItemID) bool {
		_, ok := held[id]
		return ok || id == ""
	})
}

// keys returns the keys of held sorted, and an empty list rather than nil,
// which a store filter would read as no filter.
func keys[V any](held map[ids.ItemID]V) []ids.ItemID {
	out := slices.AppendSeq(make([]ids.ItemID, 0, len(held)), maps.Keys(held))
	slices.Sort(out)
	return out
}

func unique(list []ids.ItemID) []ids.ItemID {
	return slices.Compact(slices.Sorted(slices.Values(list)))
}
