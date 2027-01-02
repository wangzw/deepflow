package line

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/mapping"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
)

// ProjectLookup finds a registered project and the web link of a branch in
// its repository, in the caller's transaction; a project that is not
// registered is port.ErrNotFound. port.External satisfies it.
type ProjectLookup interface {
	Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error)
	BranchLink(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error)
}

// ActionRecorder records the actions of a processing's decisions.
type ActionRecorder interface {
	// Record is called in the processing's transaction for each decision, in
	// decision order, after the decision's rows and events are written, with
	// the state of its target branch before the decision, nil when the branch
	// had none, and after it. Its error rolls the transaction back.
	Record(ctx context.Context, tx *gorm.DB, project ids.ProjectID, target string,
		before, after *core.State, actions []core.Action, now time.Time) error
	// Grants is called once per processing in its transaction, after the
	// operation and before the first round, with the state of every target
	// branch by name, and returns the check capacity each may use in the
	// processing's rounds; a branch the result omits gets the zero grant. Its
	// error rolls the transaction back.
	Grants(ctx context.Context, tx *gorm.DB, project ids.ProjectID, states map[string]*core.State,
		now time.Time) (map[string]core.CapacityGrant, error)
}

// Config is what New needs; every field is required.
type Config struct {
	Store    store.Repository
	Projects ProjectLookup
	// Roster lists the tenants whose projects Start processes.
	Roster  tenant.Catalog
	Clock   clock.Clock
	Actions ActionRecorder
}

// New returns the processing lines of c, not started, or an error naming
// each nil field of c. A timed processing of a project runs the rounds of all
// its target branches in one transaction; Start asks for one for every
// project of every tenant of the roster that is not deleted.
func New(c Config) (*Lines, error) {
	var missing []string
	for _, f := range []struct {
		name string
		set  bool
	}{
		{"Store", c.Store != nil},
		{"Projects", c.Projects != nil},
		{"Roster", c.Roster != nil},
		{"Clock", c.Clock != nil},
		{"Actions", c.Actions != nil},
	} {
		if !f.set {
			missing = append(missing, "Config."+f.name)
		}
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("train line: nil %s", strings.Join(missing, ", "))
	}
	p := &processor{
		store: c.Store, loader: &Loader{store: c.Store}, projects: c.Projects,
		roster: c.Roster, clock: c.Clock, actions: c.Actions,
	}
	l := newLines(options{clock: c.Clock, timed: p.timed, projects: p.each, enter: c.Roster.EnterRegistered})
	l.proc = p
	return l, nil
}

type processor struct {
	store    store.Repository
	loader   *Loader
	projects ProjectLookup
	roster   tenant.Catalog
	clock    clock.Clock
	actions  ActionRecorder
}

// each calls visit with every project of every tenant of the roster that is
// not deleted, and a context of the project's tenant.
func (p *processor) each(ctx context.Context, visit func(ctx context.Context, project ids.ProjectID)) error {
	tenants, err := p.roster.List(ctx)
	if err != nil {
		return fmt.Errorf("list the tenants: %w", err)
	}
	for _, t := range tenants {
		if t.Status == tenant.StatusDeleted {
			continue
		}
		entered, enterErr := p.roster.EnterRegistered(ctx, t.ID)
		if enterErr != nil {
			return fmt.Errorf("enter tenant %s: %w", t.ID, enterErr)
		}
		projects, listErr := p.store.Projects(entered, nil)
		if listErr != nil {
			return fmt.Errorf("list the projects of tenant %s: %w", t.ID, listErr)
		}
		for _, r := range projects {
			visit(entered, r.Project)
		}
	}
	return nil
}

func (p *processor) timed(ctx context.Context, project ids.ProjectID) (time.Duration, error) {
	return p.transact(ctx, func(ctx context.Context, tx *gorm.DB) (time.Duration, error) {
		return p.process(ctx, tx, project, nil, nil)
	})
}

// transact runs fn in a transaction of the store and returns the poll
// interval fn returned once the transaction has committed.
func (p *processor) transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) (time.Duration, error)) (time.Duration, error) {
	var poll time.Duration
	err := p.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var runErr error
		poll, runErr = fn(ctx, tx)
		return runErr
	})
	if err != nil {
		return 0, err
	}
	return poll, nil
}

// process loads project with the latest entries of units, runs op, the
// rounds of every target branch and the writes in tx, and returns the
// project's poll interval.
func (p *processor) process(ctx context.Context, tx *gorm.DB, project ids.ProjectID, units []ids.ItemID, op Op) (time.Duration, error) {
	s, err := p.loader.snapshot(ctx, tx, project, units)
	if err != nil {
		return 0, err
	}
	states, err := mapping.States(s)
	if err != nil {
		return 0, fmt.Errorf("train line: %w", err)
	}
	open, err := p.store.Periods(ctx, tx, store.PeriodFilter{Projects: []ids.ProjectID{project}, Open: true})
	if err != nil {
		return 0, fmt.Errorf("train line: project %s: %w", project, err)
	}
	pr := &Processing{
		proc: p, tx: tx, id: project, now: p.clock.Now(), loaded: s, written: s, project: s.Project,
		states: states, nextEventSeq: s.Project.Counters.NextEventSeq, open: open,
	}
	if op != nil {
		if err = op(ctx, tx, pr); err != nil {
			return 0, err
		}
	}
	if err = pr.grant(ctx); err != nil {
		return 0, err
	}
	if err = pr.rounds(ctx); err != nil {
		return 0, err
	}
	if err = pr.end(ctx); err != nil {
		return 0, fmt.Errorf("train line: project %s: %w", project, err)
	}
	return pr.project.Params.CheckPollInterval, nil
}

// Op is what an operation does in its processing. It runs in the
// processing's transaction after the load and before the rounds; its error
// rolls the transaction back.
type Op func(ctx context.Context, tx *gorm.DB, p *Processing) error

// Processing is one processing of a project as its Op sees it. It is valid
// only while the Op runs and is not safe for concurrent use.
type Processing struct {
	proc         *processor
	tx           *gorm.DB
	id           ids.ProjectID
	now          time.Time
	loaded       mapping.Snapshot
	written      mapping.Snapshot
	project      store.ProjectRecord
	states       []core.State
	nextEventSeq int64
	open         []store.PeriodRecord
}

// Apply applies in to the state of target, the state of a new target branch
// that exists when target has no row, writes the decision and records its
// actions, and returns the state in was applied to with the decision. An Op
// whose input the core rejects returns an error, so that nothing is written
// and no round runs. The error of a write or of Record is returned.
func (p *Processing) Apply(ctx context.Context, target string, in core.Input) (core.State, core.Decision, error) {
	i, ok := p.index(target)
	var before *core.State
	if ok {
		was := p.states[i]
		before = &was
	} else {
		states, err := mapping.States(mapping.Snapshot{
			Project: p.project, Targets: []store.TargetRecord{{Project: p.id, Target: target, TargetExists: true}},
		})
		if err != nil {
			return core.State{}, core.Decision{}, fmt.Errorf("train line: %w", err)
		}
		p.states = append(p.states, states[0])
		slices.SortFunc(p.states, func(a, b core.State) int { return cmp.Compare(a.Branch.Name, b.Branch.Name) })
		i, _ = p.index(target)
	}
	base := p.states[i]
	d := core.Apply(base, in, p.now)
	var output string
	if f, ok := in.(core.BasicCheckFailed); ok {
		output = f.Output
	}
	if err := p.decide(ctx, i, before, d, output); err != nil {
		return core.State{}, core.Decision{}, err
	}
	return base, d, nil
}

// ApplyProject applies in, an input that acts on the whole project such as
// core.Pause or core.Resume, to the state of every target branch as it was
// before any of the decisions, so that each branch sees the project as it
// was, then writes each decision and records its actions in name order. A
// project without a target branch keeps what in changes on its row. The
// error of a write or of Record is returned.
func (p *Processing) ApplyProject(ctx context.Context, in core.Input) error {
	if len(p.states) == 0 {
		states, err := mapping.States(mapping.Snapshot{Project: p.project, Targets: []store.TargetRecord{{Project: p.id}}})
		if err != nil {
			return fmt.Errorf("train line: %w", err)
		}
		out, err := mapping.Records(mapping.Snapshot{Project: p.project}, []core.State{core.Apply(states[0], in, p.now).State}, p.now)
		if err != nil {
			return fmt.Errorf("train line: %w", err)
		}
		p.written.Project, p.project = out.Project, out.Project
		return nil
	}
	before := slices.Clone(p.states)
	decisions := make([]core.Decision, len(before))
	for i, s := range before {
		decisions[i] = core.Apply(s, in, p.now)
	}
	for i, d := range decisions {
		if err := p.decide(ctx, i, &before[i], d, ""); err != nil {
			return err
		}
	}
	return nil
}

// Params returns the project's params as this processing has them.
func (p *Processing) Params() train.Params {
	return p.project.Params
}

// SetParams gives the project params, valid by train.Params.Validate, for
// the rounds of this processing, and the processing stores them.
func (p *Processing) SetParams(params train.Params) error {
	s := p.written
	s.Project.Params = params
	states, err := mapping.States(s)
	if err != nil {
		return fmt.Errorf("train line: %w", err)
	}
	p.states, p.project.Params = states, params
	return nil
}

func (p *Processing) index(target string) (int, bool) {
	return slices.BinarySearchFunc(p.states, core.BranchRef(target), func(s core.State, name core.BranchRef) int {
		return cmp.Compare(s.Branch.Name, name)
	})
}

// grant asks the recorder for the check capacity of every target branch and
// sets each state's Capacity to its grant, for the rounds of this processing.
func (p *Processing) grant(ctx context.Context) error {
	states := make(map[string]*core.State, len(p.states))
	for i := range p.states {
		states[string(p.states[i].Branch.Name)] = &p.states[i]
	}
	grants, err := p.proc.actions.Grants(ctx, p.tx, p.id, states, p.now)
	if err != nil {
		return fmt.Errorf("train line: project %s: grant the check capacity: %w", p.id, err)
	}
	for i := range p.states {
		p.states[i].Capacity = grants[string(p.states[i].Branch.Name)]
	}
	return nil
}

// rounds runs a round on every branch in name order, then one more on each
// branch whose ForeignLanded those rounds changed.
func (p *Processing) rounds(ctx context.Context) error {
	for i := range p.states {
		if err := p.round(ctx, i); err != nil {
			return err
		}
	}
	fresh, err := mapping.States(p.written)
	if err != nil {
		return fmt.Errorf("train line: %w", err)
	}
	for _, f := range fresh {
		i, ok := p.index(string(f.Branch.Name))
		if !ok || maps.Equal(f.ForeignLanded, p.states[i].ForeignLanded) {
			continue
		}
		p.states[i].ForeignLanded = f.ForeignLanded
		if err = p.round(ctx, i); err != nil {
			return err
		}
	}
	return nil
}

func (p *Processing) round(ctx context.Context, i int) error {
	before := p.states[i]
	return p.decide(ctx, i, &before, core.Round(before, p.now), "")
}

// decide makes d's state the state of branch i and the project's fields of
// every branch, writes d and records its actions; output is the output of
// the failed basic check d handled, empty when none.
func (p *Processing) decide(ctx context.Context, i int, before *core.State, d core.Decision, output string) error {
	p.states[i] = d.State
	for j := range p.states {
		s := &p.states[j]
		s.Params, s.Paused, s.PausedAt, s.Sandbox = d.State.Params, d.State.Paused, d.State.PausedAt, d.State.Sandbox
		s.NextSequence, s.NextReport, s.NextSegment = d.State.NextSequence, d.State.NextReport, d.State.NextSegment
	}
	target := string(d.State.Branch.Name)
	if err := p.write(ctx, before, d, output); err != nil {
		return fmt.Errorf("train line: project %s, target %q: %w", p.id, target, err)
	}
	after := d.State
	if err := p.proc.actions.Record(ctx, p.tx, p.id, target, before, &after, d.Actions, p.now); err != nil {
		return fmt.Errorf("train line: project %s, target %q: record the actions: %w", p.id, target, err)
	}
	return nil
}
