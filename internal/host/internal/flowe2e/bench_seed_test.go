//go:build flowbench

package flowe2e_test

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/assembly"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// benchSize is a size of the benchmarks' seed, per project: the units and
// tasks that have not ended and the units that have.
type benchSize struct {
	name                             string
	openUnits, openTasks, endedUnits int
}

// benchSizeL is the size the flow benchmarks run at.
var benchSizeL = benchSize{name: "L", openUnits: 150, openTasks: 13, endedUnits: 600}

// benchSeedWord is the seed the benchmarks draw their seed from.
const benchSeedWord uint64 = 86

// benchState is where an open unit of the seed stands.
type benchState string

const (
	benchAwaitingPlan benchState = "awaiting-plan"
	benchPlanPending  benchState = "plan-pending"
	benchReady        benchState = "ready"
	benchImplementing benchState = "implementing"
	benchInReview     benchState = "in-review"
	benchApproved     benchState = "approved"
	benchOnTrain      benchState = "on-train"
	benchTrainIssue   benchState = "train-issue"
)

// benchStates are the open-unit states with their share of the open units in
// percent.
var benchStates = []struct {
	state   benchState
	percent int
}{
	{benchAwaitingPlan, 5},
	{benchPlanPending, 5},
	{benchReady, 20},
	{benchImplementing, 30},
	{benchInReview, 20},
	{benchApproved, 8},
	{benchOnTrain, 9},
	{benchTrainIssue, 3},
}

// The seed's parameters besides the size. The percentages are of the units
// each line names.
const (
	benchProjects          = 5
	benchUnitsPerEndedTask = 25 // ended units per ended task, rounded up
	benchUnderOpenTask     = 20 // ended units under an open task
	benchLanded            = 85 // ended units that landed
	benchCompleted         = 10 // ended units completed without landing; the rest are cancelled
	benchIssue             = 70 // open and landed units with an issue linked
	benchHighPriority      = 20 // open units of high priority
	benchUrgent            = 3  // urgent open units, at least one
	benchReturned          = 25 // units in review returned once before
	benchNewerPlan         = 10 // started open units with a second plan version pending
	benchStartDep          = 40 // units not started that wait for a started unit's approval
	benchChainDep          = 15 // units not started that wait for an earlier unit's approval
	benchBoardDep          = 15 // started units whose boarding waits for an earlier started unit's
	benchWait              = 5  // ready units waiting on an earlier unit
	benchCrossProject      = 3  // units not started that wait for a started unit of the next project to land
	benchHold              = 5  // open units with a hold naming no item
	benchHoldNaming        = 2  // open units with a hold naming an earlier unit
	benchWorkItems         = 2  // work items of each started open unit
	benchUnitsPerBatch     = 50 // units whose writes share one transaction
)

// benchFaultBranch is the target branch in fault in the seed's first project.
// The ledger has no record of a fault; the train holds it.
const benchFaultBranch = "main"

// benchSeed is what seedBench wrote.
type benchSeed struct {
	size     benchSize
	projects []*benchProject
	// faultProject is the project whose target branch benchFaultBranch is in
	// fault.
	faultProject ids.ProjectID
	// writes counts the ledger writes, elapsed is how long they took.
	writes  int
	elapsed time.Duration
	// now is the clock's reading at the last write.
	now time.Time
}

// benchProject is one project of the seed. deps are its units' dependencies
// on units of the project, cross those on units of the next project.
type benchProject struct {
	id                    ids.ProjectID
	openTasks, endedTasks []*benchTask
	open, ended           []*benchUnit
	deps, cross, waits    []benchDep
	holds                 []benchPlacedHold
}

type benchTask struct {
	ref    string
	id     ids.ItemID
	branch string
}

// benchUnit is a unit of the seed. An open unit has state, an ended one end.
type benchUnit struct {
	ref   string
	id    ids.ItemID
	task  *benchTask
	state benchState
	end   port.Status
	works []ids.ItemID
	// workItems is how many work items the unit has.
	workItems                                int
	urgent, high, issue, newerPlan, returned bool
}

// benchDep is a dependency, or a wait when until is empty, of waiting on on.
type benchDep struct {
	waiting, on *benchUnit
	until       port.Until
	blocks      port.Blocks
}

// benchPlacedHold is a hold on unit, naming counterpart unless it is nil.
type benchPlacedHold struct {
	unit, counterpart *benchUnit
}

func (u *benchUnit) started() bool {
	switch u.state {
	case benchImplementing, benchInReview, benchApproved, benchOnTrain, benchTrainIssue:
		return true
	}
	return false
}

func (u *benchUnit) workRef(i int) string { return fmt.Sprintf("%s-w%d", u.ref, i+1) }

// seedBench writes a seed of size drawn from seedWord into r's ledger through
// flow's ledger adapter: benchProjects projects built alike, each with its
// items and dependencies in one CreateItems, then its units' events and
// records, benchUnitsPerBatch units to a transaction, then its waits, holds
// and the ends of its ended tasks; the dependencies across projects come last.
// Each write is a second after the one before it, the first a second after
// rigStart. seedBench calls t.Fatalf when a write fails.
func seedBench(t testing.TB, r rig, size benchSize, seedWord uint64) *benchSeed {
	t.Helper()
	g := &benchGen{rng: rand.New(rand.NewPCG(seedWord, 0)), size: size}
	s := &benchSeed{size: size, projects: g.plan()}
	s.faultProject = s.projects[0].id
	w := &benchWriter{
		ctx: tenanttest.Enter(t, t.Context(), tenantID), r: r, l: assembly.NewLedger(r.DB, r.Ledger), now: rigStart,
	}
	start := time.Now()
	for _, p := range s.projects {
		if err := w.project(p); err != nil {
			t.Fatalf("seeding project %s: %v", p.id, err)
		}
	}
	err := w.batch(func(b *benchTx) {
		for _, p := range s.projects {
			b.cross(p)
		}
	})
	if err != nil {
		t.Fatalf("seeding the dependencies across projects: %v", err)
	}
	s.writes, s.elapsed, s.now = w.writes, time.Since(start), w.now
	return s
}

// benchGen draws the seed.
type benchGen struct {
	rng  *rand.Rand
	size benchSize
}

func (g *benchGen) pct(p int) bool { return g.rng.IntN(100) < p }

func (g *benchGen) plan() []*benchProject {
	projects := make([]*benchProject, benchProjects)
	for i := range projects {
		projects[i] = g.project(i)
	}
	for i, p := range projects {
		g.crossProject(p, projects[(i+1)%len(projects)])
	}
	return projects
}

// project draws a project's tasks and units. The last open task targets
// release, every other task main. The urgent units are evenly spaced among the
// open units, which are spread over the open tasks in turn.
func (g *benchGen) project(i int) *benchProject {
	p := &benchProject{id: ids.ProjectID(fmt.Sprintf("bench-p%d", i+1))}
	for n := range g.size.openTasks {
		branch := "main"
		if n == g.size.openTasks-1 && n > 0 {
			branch = "release"
		}
		p.openTasks = append(p.openTasks, &benchTask{ref: fmt.Sprintf("open-task-%d", n+1), branch: branch})
	}
	for n := range (g.size.endedUnits + benchUnitsPerEndedTask - 1) / benchUnitsPerEndedTask {
		p.endedTasks = append(p.endedTasks, &benchTask{ref: fmt.Sprintf("ended-task-%d", n+1), branch: "main"})
	}
	urgent := max(1, g.size.openUnits*benchUrgent/100)
	stride := g.size.openUnits / urgent
	for n, st := range g.states() {
		u := &benchUnit{
			ref: fmt.Sprintf("unit-%d", n+1), task: p.openTasks[n%len(p.openTasks)], state: st,
			urgent: n%stride == 0 && n/stride < urgent, high: g.pct(benchHighPriority), issue: g.pct(benchIssue),
		}
		if u.started() {
			u.newerPlan, u.workItems = g.pct(benchNewerPlan), benchWorkItems
		}
		u.returned = st == benchInReview && g.pct(benchReturned)
		p.open = append(p.open, u)
	}
	for n := range g.size.endedUnits {
		u := &benchUnit{ref: fmt.Sprintf("ended-unit-%d", n+1), task: p.endedTasks[n%len(p.endedTasks)]}
		if g.pct(benchUnderOpenTask) {
			u.task = p.openTasks[n%len(p.openTasks)]
		}
		switch roll := g.rng.IntN(100); {
		case roll < benchLanded:
			u.end, u.issue = port.StatusLanded, g.pct(benchIssue)
		case roll < benchLanded+benchCompleted:
			u.end = port.StatusCompleted
		default:
			u.end = port.StatusCancelled
		}
		p.ended = append(p.ended, u)
	}
	g.relations(p)
	return p
}

// states returns the states of the open units in a drawn order: each state's
// share rounded down, and the units left over given in turn to implementing,
// in review, approved and on the train.
func (g *benchGen) states() []benchState {
	var out []benchState
	for _, s := range benchStates {
		for range g.size.openUnits * s.percent / 100 {
			out = append(out, s.state)
		}
	}
	for i := 0; len(out) < g.size.openUnits; i++ {
		out = append(out, benchStates[3+i%4].state)
	}
	g.rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

// relations draws the dependencies, waits and holds within a project. A unit
// not started waits on an earlier unit or a started one, and a started unit
// only on an earlier started one, so no dependency or wait closes a cycle. An
// urgent unit not started waits for the approval of a normal unit being
// implemented.
func (g *benchGen) relations(p *benchProject) {
	var started, normalImplementing []*benchUnit
	for _, u := range p.open {
		if u.started() {
			started = append(started, u)
		}
		if u.state == benchImplementing && !u.urgent {
			normalImplementing = append(normalImplementing, u)
		}
	}
	for n, u := range p.open {
		switch {
		case !u.started():
			var on *benchUnit
			switch {
			case u.urgent && len(normalImplementing) > 0:
				on = normalImplementing[g.rng.IntN(len(normalImplementing))]
			case g.pct(benchStartDep) && len(started) > 0:
				on = started[g.rng.IntN(len(started))]
			}
			if on != nil {
				p.deps = append(p.deps, benchDep{u, on, port.UntilApproved, port.BlocksStart})
			}
			if n > 0 && g.pct(benchChainDep) {
				if earlier := p.open[g.rng.IntN(n)]; earlier != on {
					p.deps = append(p.deps, benchDep{u, earlier, port.UntilApproved, port.BlocksStart})
				}
			}
			if u.state == benchReady && n > 0 && g.pct(benchWait) {
				p.waits = append(p.waits, benchDep{waiting: u, on: p.open[g.rng.IntN(n)]})
			}
		case n > 0 && g.pct(benchBoardDep):
			if earlier := p.open[g.rng.IntN(n)]; earlier.started() {
				p.deps = append(p.deps, benchDep{u, earlier, port.UntilBoarded, port.BlocksBoard})
			}
		}
		if g.pct(benchHold) {
			p.holds = append(p.holds, benchPlacedHold{unit: u})
		}
		if n > 0 && g.pct(benchHoldNaming) {
			p.holds = append(p.holds, benchPlacedHold{unit: u, counterpart: p.open[g.rng.IntN(n)]})
		}
	}
}

// crossProject draws the dependencies of p's units not started on the landing
// of started units of next, each on a unit of its own.
func (g *benchGen) crossProject(p, next *benchProject) {
	if g.size.openUnits < 20 {
		return
	}
	var waiting, started []*benchUnit
	for _, u := range p.open {
		if !u.started() {
			waiting = append(waiting, u)
		}
	}
	for _, u := range next.open {
		if u.started() {
			started = append(started, u)
		}
	}
	if len(waiting) == 0 || len(started) == 0 {
		return
	}
	for _, i := range g.rng.Perm(len(waiting))[:max(1, len(waiting)*benchCrossProject/100)] {
		on := started[g.rng.IntN(len(started))]
		p.cross = append(p.cross, benchDep{waiting[i], on, port.UntilLanded, port.BlocksStart})
	}
}

// benchWriter applies ledger writes through flow's adapter.
type benchWriter struct {
	ctx    context.Context
	r      rig
	l      port.Ledger
	now    time.Time
	writes int
}

// batch runs fill in one transaction and returns the first error of its
// writes.
func (w *benchWriter) batch(fill func(b *benchTx)) error {
	return db.Transact(w.ctx, w.r.DB, func(ctx context.Context, tx *gorm.DB) error {
		b := &benchTx{w: w, ctx: ctx, tx: tx}
		fill(b)
		return b.err
	})
}

func (w *benchWriter) project(p *benchProject) error {
	if err := w.batch(func(b *benchTx) { b.create(p) }); err != nil {
		return err
	}
	units := slices.Concat(p.open, p.ended)
	for from := 0; from < len(units); from += benchUnitsPerBatch {
		part := units[from:min(from+benchUnitsPerBatch, len(units))]
		err := w.batch(func(b *benchTx) {
			for _, u := range part {
				b.history(u)
			}
		})
		if err != nil {
			return err
		}
	}
	return w.batch(func(b *benchTx) {
		for _, d := range p.waits {
			b.write(port.StartWait{Unit: d.waiting.id, On: d.on.id, By: because("seeded wait")})
		}
		for _, h := range p.holds {
			hold := port.PlaceHold{
				Item: h.unit.id, Reason: string(flow.HoldAwaitingArchitect), Detail: "seeded hold", By: engine,
			}
			if h.counterpart != nil {
				hold.Reason, hold.Counterpart = string(flow.HoldAwaitingPending), h.counterpart.id
			}
			b.write(hold)
		}
		for _, task := range p.endedTasks {
			b.event(task.id, port.VerificationPassed{Grounds: "The seeded task is verified."})
			b.event(task.id, port.Completed{})
		}
	})
}

// benchTx is one transaction of writes. After a write fails, the later ones
// of the transaction are skipped.
type benchTx struct {
	w   *benchWriter
	ctx context.Context
	tx  *gorm.DB
	err error
}

func (b *benchTx) write(lw port.LedgerWrite) port.WriteResult {
	if b.err != nil {
		return port.WriteResult{}
	}
	b.w.now = b.w.now.Add(time.Second)
	b.w.r.Clock.Set(b.w.now)
	b.w.writes++
	res, err := b.w.l.Write(b.ctx, b.tx, lw)
	if err != nil {
		b.err = fmt.Errorf("%s: %w", lw.Op(), err)
	}
	return res
}

func (b *benchTx) event(item ids.ItemID, p port.EventPayload) port.WriteResult {
	return b.write(port.RecordEvent{Item: item, Payload: p, By: engine})
}

// create creates p's tasks, units, work items and dependencies and gives them
// the ids the ledger assigned.
func (b *benchTx) create(p *benchProject) {
	c := port.CreateItems{Project: p.id, By: engine}
	tasks, units := slices.Concat(p.openTasks, p.endedTasks), slices.Concat(p.open, p.ended)
	for i, task := range tasks {
		c.Tasks = append(c.Tasks, port.NewTask{
			Ref: task.ref, Title: "Task " + task.ref,
			Origin:       port.Origin{Requirement: ids.RequirementID(fmt.Sprintf("REQ-%s-%03d", p.id, i+1))},
			Scope:        "the scope of " + task.ref,
			DoneCriteria: task.ref + " is delivered",
			TargetBranch: task.branch,
		})
	}
	for _, u := range units {
		nu := port.NewUnit{Ref: u.ref, Task: ref(u.task.ref), Title: "Unit " + u.ref, Priority: port.PriorityNormal}
		if u.high {
			nu.Priority = port.PriorityHigh
		}
		nu.Urgent = u.urgent
		c.Units = append(c.Units, nu)
		for i := range u.workItems {
			c.WorkItems = append(c.WorkItems, port.NewWorkItem{
				Ref: u.workRef(i), Unit: ref(u.ref), Number: fmt.Sprintf("W%d", i+1), Title: "Work item " + u.workRef(i),
			})
		}
	}
	for _, d := range p.deps {
		c.Dependencies = append(c.Dependencies, dep(ref(d.waiting.ref), ref(d.on.ref), d.until, d.blocks))
	}
	res := b.write(c)
	for _, task := range tasks {
		task.id = res.Items[task.ref]
	}
	for _, u := range units {
		u.id = res.Items[u.ref]
		for i := range u.workItems {
			u.works = append(u.works, res.Items[u.workRef(i)])
		}
	}
}

// history records the events and records of a unit from its creation on.
func (b *benchTx) history(u *benchUnit) {
	if u.issue {
		b.event(u.id, port.IssueLinked{Issue: port.IssueRef{
			Ref: "issue-" + string(u.id), URL: "https://example.com/issues/" + string(u.id),
		}})
	}
	switch u.end {
	case port.StatusCancelled:
		b.write(port.RecordEvent{Item: u.id, Payload: port.Cancelled{}, By: because("seeded cancellation")})
		return
	case port.StatusCompleted:
		b.plan(u, 1, true)
		b.event(u.id, port.Started{})
		b.event(u.id, port.Completed{})
		return
	case port.StatusLanded:
		b.plan(u, 1, true)
		b.event(u.id, port.Started{})
		b.event(u.id, port.Approved{Submission: b.submit(u, 1)})
		segment := b.board(u)
		b.event(u.id, port.Landed{Base: port.Commit("base-" + segment), Tip: port.Commit("tip-" + segment)})
		return
	}
	switch u.state {
	case benchAwaitingPlan:
		return
	case benchPlanPending:
		b.plan(u, 1, false)
		return
	}
	b.plan(u, 1, true)
	if u.state == benchReady {
		return
	}
	b.event(u.id, port.Started{})
	if u.newerPlan {
		b.plan(u, 2, false)
	}
	for i, work := range u.works {
		b.event(work, port.Started{})
		if i == 0 || u.state != benchImplementing {
			b.event(work, port.Completed{})
		}
	}
	if u.state == benchImplementing {
		return
	}
	sub := b.submit(u, 1)
	if u.returned {
		b.event(u.id, port.Returned{Submission: sub, ReturnKind: port.ReturnKindReview, Issues: []port.ReviewIssue{{
			ID: "R1", Owner: port.IssueOwnerImplementation, Text: "The seeded review asks for a change.",
		}}})
		sub = b.submit(u, 2)
	}
	if u.state == benchInReview {
		return
	}
	b.event(u.id, port.Approved{Submission: sub})
	if u.state == benchApproved {
		return
	}
	segment := b.board(u)
	if u.state == benchTrainIssue {
		b.event(u.id, port.Voided{Segment: segment, Reason: string(port.VoidReasonFailureDeadline)})
	}
}

// plan registers version of u's plan and, when current, makes it current.
func (b *benchTx) plan(u *benchUnit, version int, current bool) {
	name := fmt.Sprintf("%s-%d", u.id, version)
	b.write(port.RegisterPlanVersion{
		Item: u.id, CopyPath: ".workflow/plans/" + name + ".md", Digest: "digest-" + name,
		NeedsWorktree: true, ChangesCode: true, By: engine,
	})
	if current {
		b.event(u.id, port.PlanActivated{Version: version})
	}
}

// submit registers u's n-th submission, with commits, against plan version 1.
func (b *benchTx) submit(u *benchUnit, n int) ids.SubmissionID {
	name := fmt.Sprintf("%s-%d", u.id, n)
	return b.write(port.RegisterSubmission{
		Unit: u.id, PlanVersion: 1, Commits: &port.CommitRange{Base: port.Commit("base-" + name), Tip: port.Commit("tip-" + name)},
		Evidence: artifact("evidence", name), Export: artifact("export", name), Size: ptr(size(2)), By: engine,
	}).Submission
}

// board records u's boarding on its task's target branch and returns the
// segment.
func (b *benchTx) board(u *benchUnit) string {
	segment := "segment-" + string(u.id)
	b.event(u.id, port.Boarded{
		TargetBranch: u.task.branch, Segment: segment,
		Base: port.Commit("base-" + segment), Tip: port.Commit("tip-" + segment),
	})
	return segment
}

// cross adds p's dependencies on units of another project, each with its
// dependency-arranged event.
func (b *benchTx) cross(p *benchProject) {
	for _, d := range p.cross {
		b.write(port.UpdateItem{Item: d.waiting.id, AddDependencies: []port.DependencySpec{{
			On: d.on.id, Until: d.until, Blocks: d.blocks, Reason: "waits until " + string(d.until),
		}}, By: engine})
		b.event(d.waiting.id, port.DependencyArranged{Dependency: port.Dependency{
			Kind: port.ConstraintKindDependency, Waiting: d.waiting.id, Counterpart: d.on.id, Until: d.until, Blocks: d.blocks,
		}})
	}
}
