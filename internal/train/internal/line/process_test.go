package line

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
)

const (
	benchProject   ids.ProjectID = "proj-x"
	unknownProject ids.ProjectID = "proj-unknown"
	tenantOne      tenant.ID     = "tenant-one"
)

var (
	errWrite  = errors.New("write failed")
	errRecord = errors.New("record failed")
)

// call is one call of recorder.Record.
type call struct {
	tenant  tenant.ID
	project ids.ProjectID
	target  string
	before  *core.State
	after   core.State
	actions []core.Action
}

// recorder is the ActionRecorder of the tests. It calls hook first when set,
// fails with fail when set, and otherwise keeps the call and sends it on seen
// when set.
type recorder struct {
	mu    sync.Mutex
	calls []call
	hook  func(ctx context.Context, tx *gorm.DB, c call)
	fail  error
	seen  chan call

	grants    []grantCall
	grantWith func(states map[string]*core.State) map[string]core.CapacityGrant
	grantFail error
}

// grantCall is one call of recorder.Grants: the branches it got, and the
// state of each as it was then.
type grantCall struct {
	tx     *gorm.DB
	states map[string]core.State
}

func (r *recorder) Grants(_ context.Context, tx *gorm.DB, _ ids.ProjectID, states map[string]*core.State,
	_ time.Time,
) (map[string]core.CapacityGrant, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c := grantCall{tx: tx, states: make(map[string]core.State, len(states))}
	for name, s := range states {
		c.states[name] = *s
	}
	r.grants = append(r.grants, c)
	if r.grantFail != nil {
		return nil, r.grantFail
	}
	if r.grantWith == nil {
		return nil, nil
	}
	return r.grantWith(states), nil
}

func (r *recorder) grantCalls() []grantCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.grants)
}

// next waits for the next decision the recorder sends on seen, and fails the
// test when none comes within a minute.
func (r *recorder) next(t *testing.T) call {
	t.Helper()
	select {
	case c := <-r.seen:
		return c
	case <-time.After(time.Minute):
		t.Fatal("no decision was recorded")
		return call{}
	}
}

func (r *recorder) Record(ctx context.Context, tx *gorm.DB, project ids.ProjectID, target string,
	before, after *core.State, actions []core.Action, _ time.Time,
) error {
	id, _ := tenant.FromContext(ctx)
	c := call{tenant: id, project: project, target: target, before: before, after: *after, actions: actions}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.hook != nil {
		r.hook(ctx, tx, c)
	}
	if r.fail != nil {
		return r.fail
	}
	r.calls = append(r.calls, c)
	if r.seen != nil {
		r.seen <- c
	}
	return nil
}

func (r *recorder) mark() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

func (r *recorder) since(mark int) []call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.calls[mark:])
}

// pending is a recorded action the bench has not answered.
type pending struct {
	target string
	action core.Action
}

// bench is Lines on a fresh database in one tenant, with a recorder and a
// project lookup that finds every project and links every branch. It keeps
// the actions that committed processings recorded, to answer them as a test
// drives it.
type bench struct {
	t       *testing.T
	ctx     context.Context
	db      *gorm.DB
	store   *store.Store
	repo    *storefake.FailingRepository
	rec     *recorder
	roster  *roster
	ext     *porttest.External
	lines   *Lines
	pending []pending
	read    int
}

func newBench(t *testing.T) *bench {
	t.Helper()
	db := storetest.Open(t)
	st, err := store.New(store.Config{DB: db, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	b := &bench{
		t: t, ctx: tenanttest.Enter(t, t.Context(), tenantOne), db: db, store: st, repo: storefake.Failing(st),
		rec:    &recorder{},
		roster: &roster{t: t, tenants: []tenant.Tenant{{ID: tenantOne, Status: tenant.StatusActive}}},
	}
	b.lines = b.newLines(b.rec)
	return b
}

func (b *bench) newLines(rec *recorder) *Lines {
	b.t.Helper()
	found := func(_ context.Context, _ *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error) {
		if project == unknownProject {
			return port.ProjectInfo{}, port.ErrNotFound
		}
		return port.ProjectInfo{MainClone: "/srv/clone", Remote: "https://git.example/x.git"}, nil
	}
	b.ext = &porttest.External{ProjectFunc: found, BranchLinkFunc: linkOf}
	l, err := New(Config{
		Store: b.repo, Projects: b.ext, Roster: b.roster,
		Clock: clocktest.New(epoch), Actions: rec,
	})
	if err != nil {
		b.t.Fatalf("New: %v", err)
	}
	b.t.Cleanup(func() {
		if stopErr := l.Stop(context.Background()); stopErr != nil {
			b.t.Errorf("Stop: %v", stopErr)
		}
	})
	return l
}

// linkOf is the link of branch in the processing's transaction.
func linkOf(_ context.Context, tx *gorm.DB, _ ids.ProjectID, branch string) (string, error) {
	if tx == nil {
		return "", errors.New("link read outside the processing's transaction")
	}
	return "https://git.example/x/tree/" + branch, nil
}

// settle keeps the actions of the calls since the last settle when the
// processing committed, and drops them with its transaction otherwise.
func (b *bench) settle(err error) {
	calls := b.rec.since(b.read)
	b.read += len(calls)
	if err != nil {
		return
	}
	for _, c := range calls {
		for _, a := range c.actions {
			b.pending = append(b.pending, pending{target: c.target, action: a})
		}
	}
}

func (b *bench) handle(units []ids.ItemID, op Op) error {
	err := b.lines.Handle(b.ctx, benchProject, units, op)
	b.settle(err)
	return err
}

func (b *bench) submit(target, unit string, deps ...string) error {
	in := core.Submit{
		Unit: core.UnitRef(unit), Approval: core.ApprovalRef(unit + "-approval"), Priority: core.PriorityRegular,
		Commits:  core.CommitRange{From: core.CommitRef("from-" + unit), To: core.CommitRef("to-" + unit)},
		Location: core.BuildLocationRef("loc-" + unit),
	}
	units := []ids.ItemID{ids.ItemID(unit)}
	for _, d := range deps {
		in.Dependencies = append(in.Dependencies, core.Dependency{Unit: core.UnitRef(d), Step: core.DependencyLanded})
		units = append(units, ids.ItemID(d))
	}
	return b.handle(units, func(ctx context.Context, _ *gorm.DB, p *Processing) error {
		_, d, err := p.Apply(ctx, target, in)
		if err == nil && d.Reply != nil {
			err = d.Reply.Err
		}
		return err
	})
}

func (b *bench) mustSubmit(target, unit string, deps ...string) {
	b.t.Helper()
	if err := b.submit(target, unit, deps...); err != nil {
		b.t.Fatalf("submit %s to %s: %v", unit, target, err)
	}
}

func (b *bench) deliver(target string, in core.Input) error {
	err := b.lines.Deliver(b.ctx, benchProject, target, in, nil)
	b.settle(err)
	return err
}

// process runs a processing without an input.
func (b *bench) process() {
	b.t.Helper()
	if err := b.handle(nil, nil); err != nil {
		b.t.Fatalf("processing: %v", err)
	}
}

func (b *bench) mustSetParams(change func(*train.Params)) {
	b.t.Helper()
	err := b.handle(nil, func(_ context.Context, _ *gorm.DB, p *Processing) error {
		params := p.Params()
		change(&params)
		return p.SetParams(params)
	})
	if err != nil {
		b.t.Fatalf("set params: %v", err)
	}
}

// changeTarget stores the row of target, a new one when it has none, as
// change leaves it.
func (b *bench) changeTarget(target string, change func(*store.TargetRecord)) {
	b.t.Helper()
	err := b.store.Transact(b.ctx, func(ctx context.Context, tx *gorm.DB) error {
		f := store.TargetFilter{Projects: []ids.ProjectID{benchProject}, Targets: []string{target}}
		rows, err := b.store.Targets(ctx, tx, f)
		if err != nil {
			return err
		}
		row := store.TargetRecord{Project: benchProject, Target: target, TargetExists: true}
		if len(rows) == 1 {
			row = rows[0]
		}
		change(&row)
		return b.store.PutTarget(ctx, tx, row)
	})
	if err != nil {
		b.t.Fatalf("change target %s: %v", target, err)
	}
}

func (b *bench) setBroken(target string, broken bool) {
	b.changeTarget(target, func(r *store.TargetRecord) { r.Broken = broken })
}

// seedTip records a tip for target, which the first segment on it takes as
// its base.
func (b *bench) seedTip(target string) {
	b.changeTarget(target, func(r *store.TargetRecord) { r.Tip = train.Commit("tip-" + target) })
}

// driveTo answers the pending actions with successes, in order, and runs a
// processing without an input when none is pending, until an action matches
// want, which it takes and returns.
func (b *bench) driveTo(want func(core.Action) bool) pending {
	b.t.Helper()
	for idle := false; len(b.pending) > 0 || !idle; {
		if len(b.pending) == 0 {
			b.process()
			idle = true
			continue
		}
		idle = false
		next := b.pending[0]
		b.pending = b.pending[1:]
		if want(next.action) {
			return next
		}
		if in := b.result(next); in != nil {
			if err := b.deliver(next.target, in); err != nil {
				b.t.Fatalf("deliver %T: %v", in, err)
			}
		}
	}
	b.t.Fatal("no pending action matches")
	return pending{}
}

// result returns the result of p's action that succeeded, as success does,
// with a fetch finding the target branch at its recorded tip.
func (b *bench) result(p pending) core.Input {
	if f, ok := p.action.(core.Fetch); ok {
		return core.FetchDone{Key: f.Key(), Tip: b.branch(p.target).Branch.RecordedTip}
	}
	return success(p.action)
}

// take removes the first pending action want matches and returns it,
// answering none of the others.
func (b *bench) take(want func(core.Action) bool) pending {
	b.t.Helper()
	i := slices.IndexFunc(b.pending, func(p pending) bool { return want(p.action) })
	if i < 0 {
		b.t.Fatalf("no pending action matches among %+v", b.pending)
	}
	p := b.pending[i]
	b.pending = slices.Delete(b.pending, i, i+1)
	return p
}

func is[A core.Action](a core.Action) bool {
	_, ok := a.(A)
	return ok
}

// success returns the result of a that succeeded, or nil when a has no
// result to deliver.
func success(a core.Action) core.Input {
	switch a := a.(type) {
	case core.Fetch:
		return core.FetchDone{Key: a.Key()}
	case core.Replay:
		return core.ReplayDone{Key: a.Key(), Tip: core.CommitRef("tip-" + string(a.Key()))}
	case core.RunBasicCheck:
		return core.BasicCheckDone{Key: a.Key()}
	case core.Push:
		return core.PushDone{Key: a.Key(), Branch: a.Branch}
	case core.StartCheck:
		return core.CheckStartDone{Key: a.Key(), Request: core.CheckRequestRef("req-" + string(a.Branch)), Link: "https://checks.example/1"}
	case core.ReadConclusion:
		return core.CheckConcluded{Key: a.Key(), Conclusion: core.ConclusionPassed}
	case core.FastForward:
		return core.FastForwardDone{Key: a.Key(), Outcome: core.FastForwardSucceeded}
	}
	return nil
}

func conflict(a core.Action) core.Input {
	return core.ReplayConflict{Key: a.Key(), Commits: []core.CommitRef{"c1"}, Files: []string{"a.go"}}
}

func (b *bench) branches() []core.State {
	b.t.Helper()
	l, err := NewLoader(b.store)
	if err != nil {
		b.t.Fatalf("NewLoader: %v", err)
	}
	states, err := l.Branches(b.ctx, nil, benchProject)
	if err != nil {
		b.t.Fatalf("Branches: %v", err)
	}
	return states
}

func (b *bench) branch(target string) core.State {
	b.t.Helper()
	for _, s := range b.branches() {
		if string(s.Branch.Name) == target {
			return s
		}
	}
	b.t.Fatalf("no target branch %s", target)
	return core.State{}
}

func entryOf(t *testing.T, s core.State, unit string) core.BoardingEntry {
	t.Helper()
	for _, e := range slices.Backward(s.Entries) {
		if string(e.Unit) == unit {
			return e
		}
	}
	t.Fatalf("no entry of %s on %s", unit, s.Branch.Name)
	return core.BoardingEntry{}
}

// dump is what a processing can change that the store shows.
type dump struct {
	States  []core.State
	Project store.ProjectRecord
	Events  []train.Event
	Periods []store.PeriodRecord
}

func (b *bench) dump() dump {
	b.t.Helper()
	d := dump{States: b.branches()}
	var err1, err2, err3 error
	d.Project, err1 = b.store.Project(b.ctx, nil, benchProject)
	d.Events, err2 = b.store.Events(b.ctx, nil, benchProject, 0, 1000)
	d.Periods, err3 = b.store.Periods(b.ctx, nil, store.PeriodFilter{Projects: []ids.ProjectID{benchProject}})
	if err := errors.Join(err1, err2, err3); err != nil {
		b.t.Fatalf("dump: %v", err)
	}
	return d
}

// wantOneCommit checks that the change sequence grew by one since seq, and
// that an action want matches was recorded for target since mark.
func (b *bench) wantOneCommit(mark int, seq uint64, target string, want func(core.Action) bool) {
	b.t.Helper()
	if got := b.store.ChangeSeq(); got != seq+1 {
		b.t.Errorf("change sequence = %d, want %d after one commit", got, seq+1)
	}
	for _, c := range b.rec.since(mark) {
		if c.target == target && slices.ContainsFunc(c.actions, want) {
			return
		}
	}
	b.t.Errorf("the processing recorded no such action for %s", target)
}

func (b *bench) wantPeriods(want ...string) {
	b.t.Helper()
	d := b.dump()
	var got []string
	for _, p := range d.Periods {
		end := "open"
		if !p.EndedAt.IsZero() {
			end = "ended"
		}
		got = append(got, fmt.Sprintf("%s %s %s", p.Target, p.Reason, end))
	}
	if !slices.Equal(got, want) {
		b.t.Errorf("periods = %q, want %q", got, want)
	}
}

// TestRoundCommitsDecisionAtomically checks that a processing whose write
// fails leaves nothing visible and does not move the change sequence, and
// succeeds when given again.
func TestRoundCommitsDecisionAtomically(t *testing.T) {
	submit := func(b *bench) func() error { return func() error { return b.submit("main", "x") } }
	answer := func(want func(core.Action) bool, result func(core.Action) core.Input) func(*bench) func() error {
		return func(b *bench) func() error {
			b.seedTip("main")
			b.mustSubmit("main", "x")
			p := b.driveTo(want)
			return func() error { return b.deliver(p.target, result(p.action)) }
		}
	}
	for _, tc := range []struct {
		method string
		step   func(*bench) func() error
	}{
		{"PutTarget", submit},
		{"PutEntry", submit},
		{"AdvanceCounters", submit},
		{"PutSegment", answer(is[core.Push], success)},
		{"AppendEvents", answer(is[core.Push], success)},
		{"OpenPeriod", answer(is[core.Push], success)},
		{"PutReport", answer(is[core.Replay], conflict)},
		{"ClosePeriod", answer(is[core.FastForward], success)},
	} {
		t.Run(tc.method, func(t *testing.T) {
			b := newBench(t)
			b.mustSetParams(func(p *train.Params) { p.MaxSegments = 1 })
			step := tc.step(b)
			before, seq := b.dump(), b.store.ChangeSeq()
			b.repo.FailNext(tc.method, errWrite, 1)
			if err := step(); !errors.Is(err, errWrite) {
				t.Fatalf("processing with %s failing = %v, want %v", tc.method, err, errWrite)
			}
			if got := b.dump(); !reflect.DeepEqual(got, before) {
				t.Errorf("a failed processing left changes:\n got %+v\nwant %+v", got, before)
			}
			if got := b.store.ChangeSeq(); got != seq {
				t.Errorf("change sequence = %d after a failed processing, want %d", got, seq)
			}
			if err := step(); err != nil {
				t.Fatalf("processing given again: %v", err)
			}
			if got := b.dump(); reflect.DeepEqual(got, before) {
				t.Error("the processing given again changed nothing")
			}
		})
	}
}

// TestRoundInSameTransaction checks that the rounds an input triggers commit
// with it: a submit to an idle branch with the build started, a passed
// conclusion with the landing intent, and a dependency landing on one target
// branch with its dependant's build started on another.
func TestRoundInSameTransaction(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	mark, seq := b.rec.mark(), b.store.ChangeSeq()
	b.mustSubmit("main", "x")
	if got := entryOf(t, b.branch("main"), "x").Status; got != core.EntryBuilding {
		t.Errorf("x after the submit is %s, want building", got)
	}
	b.wantOneCommit(mark, seq, "main", is[core.Fetch])

	p := b.driveTo(is[core.ReadConclusion])
	mark, seq = b.rec.mark(), b.store.ChangeSeq()
	if err := b.deliver(p.target, success(p.action)); err != nil {
		t.Fatalf("deliver the passed conclusion: %v", err)
	}
	if got := b.branch("main").Segments; len(got) != 1 || got[0].Landing == "" {
		t.Errorf("segments after the passed conclusion = %+v, want the head with a landing intent", got)
	}
	b.wantOneCommit(mark, seq, "main", is[core.FastForward])

	b.mustSubmit("release", "y", "x")
	p = b.driveTo(is[core.FastForward])
	mark, seq = b.rec.mark(), b.store.ChangeSeq()
	if err := b.deliver(p.target, success(p.action)); err != nil {
		t.Fatalf("deliver the landing: %v", err)
	}
	if got := entryOf(t, b.branch("main"), "x").Status; got != core.EntryLanded {
		t.Errorf("x is %s, want landed", got)
	}
	if got := entryOf(t, b.branch("release"), "y").Status; got != core.EntryBuilding {
		t.Errorf("y after x landed is %s, want building", got)
	}
	b.wantOneCommit(mark, seq, "release", is[core.Fetch])
	rounds := 0
	for _, c := range b.rec.since(mark) {
		if c.target == "release" {
			rounds++
		}
	}
	if rounds != 2 {
		t.Errorf("release had %d decisions, want its round and one more after x landed", rounds)
	}
}

// TestNoChangeWritesNothing checks that a processing that changes nothing,
// and an operation on a project that is not registered, write nothing and
// leave the change sequence where it was.
func TestNoChangeWritesNothing(t *testing.T) {
	b := newBench(t)
	b.process()
	err := b.lines.Handle(b.ctx, unknownProject, nil, func(_ context.Context, _ *gorm.DB, p *Processing) error {
		params := p.Params()
		params.MaxSegments = 1
		return p.SetParams(params)
	})
	if !errors.Is(err, train.ErrProjectUnknown) {
		t.Errorf("operation on an unregistered project = %v, want %v", err, train.ErrProjectUnknown)
	}
	if got := b.store.ChangeSeq(); got != 0 {
		t.Errorf("change sequence after processing a project without rows = %d, want 0", got)
	}
	b.mustSubmit("main", "x")
	b.mustSubmit("release", "y")
	before, seq, mark := b.dump(), b.store.ChangeSeq(), b.rec.mark()
	b.process()
	if got := b.store.ChangeSeq(); got != seq {
		t.Errorf("change sequence = %d, want %d", got, seq)
	}
	if got := b.dump(); !reflect.DeepEqual(got, before) {
		t.Errorf("records changed:\n got %+v\nwant %+v", got, before)
	}
	if got := len(b.rec.since(mark)); got != 2 {
		t.Errorf("%d decisions recorded, want a round of each target branch", got)
	}
}

// TestNumbersUniqueAcrossBranches checks that builds starting on two target
// branches in one processing get different segment numbers, and entries of
// two branches different sequence numbers.
func TestNumbersUniqueAcrossBranches(t *testing.T) {
	b := newBench(t)
	b.setBroken("main", true)
	b.setBroken("release", true)
	b.mustSubmit("main", "x")
	b.mustSubmit("release", "y")
	b.setBroken("main", false)
	b.setBroken("release", false)
	b.process()
	x, y := entryOf(t, b.branch("main"), "x"), entryOf(t, b.branch("release"), "y")
	if x.Sequence == y.Sequence {
		t.Errorf("x and y both have sequence number %d", x.Sequence)
	}
	if x.Build == nil || y.Build == nil {
		t.Fatalf("builds = %+v and %+v, want both started", x.Build, y.Build)
	}
	if x.Build.Segment == y.Build.Segment {
		t.Errorf("both builds have segment %d", x.Build.Segment)
	}
	want := store.Counters{NextEntrySeq: 3, NextReportNumber: 1, NextSegmentNumber: 3, NextEventSeq: 1}
	if got := b.dump().Project.Counters; got != want {
		t.Errorf("counters = %+v, want %+v", got, want)
	}
}

// TestCountersAfterAppendEvents checks that a processing that appends events
// and advances the counters commits, with the event counter past the events.
func TestCountersAfterAppendEvents(t *testing.T) {
	b := newBench(t)
	b.mustSubmit("main", "x")
	p := b.driveTo(is[core.Replay])
	if err := b.deliver(p.target, conflict(p.action)); err != nil {
		t.Fatalf("deliver the conflict: %v", err)
	}
	d := b.dump()
	if len(d.Events) != 1 || d.Events[0].Kind != train.EventNeedsAuthor {
		t.Errorf("events = %+v, want one that needs the author", d.Events)
	}
	want := store.Counters{NextEntrySeq: 2, NextReportNumber: 2, NextSegmentNumber: 2, NextEventSeq: 2}
	if d.Project.Counters != want {
		t.Errorf("counters = %+v, want %+v", d.Project.Counters, want)
	}
}

// applyProject runs a processing whose operation applies in to the whole
// project.
func (b *bench) applyProject(in core.Input) {
	b.t.Helper()
	err := b.handle(nil, func(ctx context.Context, _ *gorm.DB, p *Processing) error { return p.ApplyProject(ctx, in) })
	if err != nil {
		b.t.Fatalf("apply %T to the project: %v", in, err)
	}
}

// TestPauseReachesEveryTarget checks that a pause and its resume reach every
// target branch: the failure deadline of each report stops and counts again,
// and each build whose base changed while the project was paused is given up
// at the resume and built again on the new base; and that a project without a
// target branch keeps its pause for the first submit.
func TestPauseReachesEveryTarget(t *testing.T) {
	b := newBench(t)
	targets := []string{"main", "release"}
	for _, target := range targets {
		b.seedTip(target)
		b.mustSubmit(target, "x-"+target)
		replay := b.driveTo(is[core.Replay])
		b.mustDeliver(replay.target, conflict(replay.action))
	}
	for _, target := range targets {
		b.mustSubmit(target, "y-"+target)
	}
	b.applyProject(core.Pause{})
	for range targets {
		fetch := b.take(is[core.Fetch])
		b.mustDeliver(fetch.target, b.result(fetch))
		b.changeTarget(fetch.target, func(r *store.TargetRecord) { r.Tip = train.Commit("moved-" + r.Target) })
	}
	for _, target := range targets {
		s := b.branch(target)
		if r := reportOf(t, s, entryOf(t, s, "x-"+target).Report); !r.StoppedSince.Equal(epoch) {
			t.Errorf("report on %s while paused = %+v, want its deadline stopped at the pause", target, r)
		}
	}
	b.applyProject(core.Resume{})
	for _, target := range targets {
		s := b.branch(target)
		if r := reportOf(t, s, entryOf(t, s, "x-"+target).Report); !r.StoppedSince.IsZero() {
			t.Errorf("report on %s after the resume = %+v, want its deadline counting", target, r)
		}
		if y := entryOf(t, s, "y-"+target); y.Build == nil || y.Build.Base != core.CommitRef("moved-"+target) {
			t.Errorf("y-%s after the resume is %s with build %+v, want it built again on moved-%s", target, y.Status, y.Build, target)
		}
	}

	fresh := newBench(t)
	fresh.applyProject(core.Pause{})
	if p := fresh.dump().Project; !p.PausedSince.Equal(epoch) {
		t.Errorf("project without a target branch after the pause = %+v, want it paused", p)
	}
	fresh.mustSubmit("main", "z")
	if s := fresh.branch("main"); !s.Paused || entryOf(t, s, "z").Status != core.EntryQueued {
		t.Errorf("main after the first submit = %+v, want the project paused and z queued", s)
	}
}

// TestPeriodsFollowState checks that the full, broken and missing periods of
// a target branch and the paused period of the project open and close with
// the states.
func TestPeriodsFollowState(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.mustSubmit("main", "x")
	b.mustSetParams(func(p *train.Params) { p.MaxSegments = 1 })
	b.wantPeriods()
	p := b.driveTo(is[core.FastForward])
	b.wantPeriods("main full open")
	if err := b.deliver(p.target, success(p.action)); err != nil {
		t.Fatalf("deliver the landing: %v", err)
	}
	b.wantPeriods("main full ended")
	b.setBroken("main", true)
	b.process()
	b.wantPeriods("main full ended", "main broken open")
	b.setBroken("main", false)
	b.process()
	b.wantPeriods("main full ended", "main broken ended")
	b.applyProject(core.Pause{})
	b.wantPeriods("main full ended", "main broken ended", " paused open")
	b.applyProject(core.Resume{})
	b.wantPeriods("main full ended", "main broken ended", " paused ended")
	b.mustDeliver("main", core.TipReadDone{Key: b.branch("main").Branch.TipRead})
	b.wantPeriods("main full ended", "main broken ended", " paused ended", "main missing open")
	b.changeTarget("main", func(r *store.TargetRecord) { r.TargetExists = true })
	b.process()
	b.wantPeriods("main full ended", "main broken ended", " paused ended", "main missing ended")
}

// TestRecordCalledPerDecision checks that Record is called for each decision
// of a processing in order, after the decision's rows are written, with the
// state before it, and that its error rolls the processing back.
func TestRecordCalledPerDecision(t *testing.T) {
	b := newBench(t)
	b.mustSubmit("release", "y")
	var seen []string
	b.rec.hook = func(ctx context.Context, tx *gorm.DB, c call) {
		f := store.EntryFilter{Projects: []ids.ProjectID{benchProject}, Units: []ids.ItemID{"x"}}
		state := "none"
		if entries, err := b.store.Entries(ctx, tx, f); err == nil && len(entries) == 1 {
			state = string(entries[0].State)
		}
		seen = append(seen, c.target+" "+state)
	}
	mark := b.rec.mark()
	b.mustSubmit("main", "x")
	b.rec.hook = nil
	if want := []string{"main queued", "main building", "release building"}; !slices.Equal(seen, want) {
		t.Fatalf("decisions with the stored state of x = %q, want %q", seen, want)
	}
	calls := b.rec.since(mark)
	if calls[0].before != nil {
		t.Errorf("before of the new branch's first decision = %+v, want nil", calls[0].before)
	}
	if calls[1].before == nil || !reflect.DeepEqual(*calls[1].before, calls[0].after) {
		t.Errorf("before of main's round = %+v, want the state after the submit", calls[1].before)
	}
	if !slices.ContainsFunc(calls[1].actions, is[core.Fetch]) {
		t.Errorf("actions of main's round = %+v, want the fetch", calls[1].actions)
	}
	if calls[2].before == nil || entryOf(t, *calls[2].before, "y").Status != core.EntryBuilding {
		t.Errorf("before of release's round = %+v, want y building", calls[2].before)
	}

	b.rec.fail = errRecord
	seq := b.store.ChangeSeq()
	if err := b.submit("hotfix", "z"); !errors.Is(err, errRecord) {
		t.Fatalf("submit with Record failing = %v, want %v", err, errRecord)
	}
	b.rec.fail = nil
	if got := b.store.ChangeSeq(); got != seq {
		t.Errorf("change sequence = %d after Record failed, want %d", got, seq)
	}
	if got := len(b.branches()); got != 2 {
		t.Errorf("%d target branches after Record failed, want 2", got)
	}
}

// inSnapshot passes reads to a repository and notes each one that has no tx,
// or runs while its ReadOnly runs with a tx other than the one ReadOnly gave.
type inSnapshot struct {
	store.ReadRepository
	current *gorm.DB
	reads   int
	outside []string
}

func (r *inSnapshot) ReadOnly(ctx context.Context, fn func(tx *gorm.DB) error) error {
	return r.ReadRepository.ReadOnly(ctx, func(tx *gorm.DB) error {
		r.current = tx
		defer func() { r.current = nil }()
		return fn(tx)
	})
}

func (r *inSnapshot) note(method string, tx *gorm.DB) {
	r.reads++
	if tx == nil || (r.current != nil && tx != r.current) {
		r.outside = append(r.outside, method)
	}
}

func (r *inSnapshot) Project(ctx context.Context, tx *gorm.DB, p ids.ProjectID) (store.ProjectRecord, error) {
	r.note("Project", tx)
	return r.ReadRepository.Project(ctx, tx, p)
}

func (r *inSnapshot) Targets(ctx context.Context, tx *gorm.DB, f store.TargetFilter) ([]store.TargetRecord, error) {
	r.note("Targets", tx)
	return r.ReadRepository.Targets(ctx, tx, f)
}

func (r *inSnapshot) Entries(ctx context.Context, tx *gorm.DB, f store.EntryFilter) ([]store.EntryRecord, error) {
	r.note("Entries", tx)
	return r.ReadRepository.Entries(ctx, tx, f)
}

func (r *inSnapshot) Segments(ctx context.Context, tx *gorm.DB, f store.SegmentFilter) ([]store.SegmentRecord, error) {
	r.note("Segments", tx)
	return r.ReadRepository.Segments(ctx, tx, f)
}

func (r *inSnapshot) Reports(ctx context.Context, tx *gorm.DB, f store.ReportFilter) ([]store.ReportRecord, error) {
	r.note("Reports", tx)
	return r.ReadRepository.Reports(ctx, tx, f)
}

func (r *inSnapshot) BaseChecks(ctx context.Context, tx *gorm.DB, p ids.ProjectID, digest string, bases []train.Commit) ([]store.BaseCheckRecord, error) {
	r.note("BaseChecks", tx)
	return r.ReadRepository.BaseChecks(ctx, tx, p, digest, bases)
}

// readCalls returns how many times the reads of r were called, ReadOnly not
// counted.
func readCalls(r *storefake.FailingRepository) int {
	n := 0
	rt := reflect.TypeFor[store.ReadRepository]()
	for i := range rt.NumMethod() {
		if name := rt.Method(i).Name; name != "ReadOnly" {
			n += r.Calls(name)
		}
	}
	return n
}

// TestLoaderReadOnly checks that Branches gives the same states in a
// caller's read-only transaction, in a write transaction and without one,
// runs all its reads in one read-only transaction of the store without one,
// writes nothing, and gives what the next processing loads.
func TestLoaderReadOnly(t *testing.T) {
	if _, err := NewLoader(nil); err == nil {
		t.Error("NewLoader(nil) gave no error")
	}
	b := newBench(t)
	b.seedTip("main")
	b.mustSubmit("main", "x")
	b.mustSubmit("release", "y", "x")
	check := &inSnapshot{ReadRepository: b.repo}
	loader, err := NewLoader(check)
	if err != nil {
		t.Fatalf("NewLoader: %v", err)
	}
	seq := b.store.ChangeSeq()
	opened, reads := b.repo.Calls("ReadOnly"), readCalls(b.repo)
	own, err := loader.Branches(b.ctx, nil, benchProject)
	if err != nil {
		t.Fatalf("Branches without a transaction: %v", err)
	}
	if got := b.repo.Calls("ReadOnly") - opened; got != 1 {
		t.Errorf("Branches without a transaction opened %d read-only transactions, want 1", got)
	}
	if got := readCalls(b.repo) - reads; len(check.outside) > 0 || got != check.reads {
		t.Errorf("Branches without a transaction: %d reads, %d checked, outside its transaction: %v",
			got, check.reads, check.outside)
	}
	errRead := errors.New("read failed")
	b.repo.FailNext("ReadOnly", errRead, 1)
	if _, err = loader.Branches(b.ctx, nil, benchProject); !errors.Is(err, errRead) {
		t.Errorf("Branches with ReadOnly failing = %v, want %v", err, errRead)
	}
	opened, check.outside = b.repo.Calls("ReadOnly"), nil
	var readOnly, write []core.State
	err = dbtx.ReadOnly(b.ctx, b.db, nil, func(tx *gorm.DB) error {
		var readErr error
		readOnly, readErr = loader.Branches(b.ctx, tx, benchProject)
		return readErr
	})
	if err != nil {
		t.Fatalf("Branches in a read-only transaction: %v", err)
	}
	err = b.store.Transact(b.ctx, func(ctx context.Context, tx *gorm.DB) error {
		var readErr error
		write, readErr = loader.Branches(ctx, tx, benchProject)
		return readErr
	})
	if err != nil {
		t.Fatalf("Branches in a write transaction: %v", err)
	}
	if got := b.repo.Calls("ReadOnly") - opened; got != 0 {
		t.Errorf("Branches in a caller's transaction opened %d read-only transactions, want 0", got)
	}
	if len(check.outside) > 0 {
		t.Errorf("Branches read without the caller's transaction: %v", check.outside)
	}
	if len(own) != 2 || own[0].Branch.Name != "main" || own[1].Branch.Name != "release" {
		t.Fatalf("Branches = %+v, want main and release", own)
	}
	if !reflect.DeepEqual(readOnly, own) || !reflect.DeepEqual(write, own) {
		t.Errorf("Branches differ by transaction:\n read-only %+v\n write %+v\n none %+v", readOnly, write, own)
	}
	if got := b.store.ChangeSeq(); got != seq {
		t.Errorf("change sequence = %d after loading, want %d", got, seq)
	}
	mark := b.rec.mark()
	b.process()
	for i, c := range b.rec.since(mark) {
		if c.before == nil || !reflect.DeepEqual(*c.before, own[i]) {
			t.Errorf("the processing loaded %s as %+v, want %+v", c.target, c.before, own[i])
		}
	}
}

// TestLoaderLoadsAnsweredReports checks that a report of a loaded entry is
// loaded after its answer took effect, so the core still finds the report
// when the same answer is given again.
func TestLoaderLoadsAnsweredReports(t *testing.T) {
	b := newBench(t)
	b.mustSubmit("main", "x")
	p := b.driveTo(is[core.Replay])
	if err := b.deliver(p.target, conflict(p.action)); err != nil {
		t.Fatalf("deliver the conflict: %v", err)
	}
	number := entryOf(t, b.branch("main"), "x").Report
	err := b.handle(nil, func(ctx context.Context, _ *gorm.DB, pr *Processing) error {
		_, d, applyErr := pr.Apply(ctx, "main", core.RebuildAnswer{Report: number})
		if applyErr == nil && d.Reply != nil {
			applyErr = d.Reply.Err
		}
		return applyErr
	})
	if err != nil {
		t.Fatalf("answer report %d: %v", number, err)
	}
	s := b.branch("main")
	if e := entryOf(t, s, "x"); number == 0 || e.Report != 0 {
		t.Fatalf("x waits for report %d after answering report %d, want none", e.Report, number)
	}
	if len(s.Reports) != 1 || s.Reports[0].Number != number || s.Reports[0].Answer == nil {
		t.Errorf("reports of main = %+v, want report %d with its answer", s.Reports, number)
	}
}

// storedEntry returns the latest stored entry of unit.
func (b *bench) storedEntry(unit string) store.EntryRecord {
	b.t.Helper()
	f := store.EntryFilter{Projects: []ids.ProjectID{benchProject}, Units: []ids.ItemID{ids.ItemID(unit)}, NewestFirst: true, Limit: 1}
	got, err := b.store.Entries(b.ctx, nil, f)
	if err != nil || len(got) != 1 {
		b.t.Fatalf("Entries(%s) = %+v, %v; want one", unit, got, err)
	}
	return got[0]
}

func (b *bench) mustDeliver(target string, in core.Input) {
	b.t.Helper()
	if err := b.deliver(target, in); err != nil {
		b.t.Fatalf("deliver %T: %v", in, err)
	}
}

func reportOf(t *testing.T, s core.State, number core.ReportNumber) core.TrainReport {
	t.Helper()
	for _, r := range s.Reports {
		if r.Number == number && number != 0 {
			return r
		}
	}
	t.Fatalf("no report %d on %s", number, s.Branch.Name)
	return core.TrainReport{}
}

// TestFirstSegmentOnNewTarget checks the first build on a target branch with
// no recorded tip when the fetch returns before the observation: the fetch
// sends the build back to the queue, no build starts while the tip it found
// differs, and once the observation records the branch's tip the next build
// and its segment take that tip as their base.
func TestFirstSegmentOnNewTarget(t *testing.T) {
	b := newBench(t)
	b.mustSubmit("main", "x")
	observe, fetch := b.take(is[core.ReadTip]), b.take(is[core.Fetch])
	if observe.action.Key() != "tip/main/" {
		t.Fatalf("observation of the new target = %+v, want key tip/main/", observe.action)
	}
	b.mustDeliver("main", core.FetchDone{Key: fetch.action.Key(), Tip: "tip-1"})
	mark := b.rec.mark()
	b.process()
	s := b.branch("main")
	if x := entryOf(t, s, "x"); x.Status != core.EntryQueued || x.Build != nil {
		t.Errorf("x after the fetch found another tip is %s with build %+v, want queued without one", x.Status, x.Build)
	}
	if s.Branch.FetchedTip != "tip-1" || s.Branch.FetchedAgainst != "" {
		t.Errorf("fetched tip %q against %q, want tip-1 against the empty recorded tip", s.Branch.FetchedTip, s.Branch.FetchedAgainst)
	}
	for _, c := range b.rec.since(mark) {
		if slices.ContainsFunc(c.actions, is[core.Fetch]) {
			t.Errorf("a timed processing started a build while the fetched tip differs: %+v", c.actions)
		}
	}

	b.mustDeliver("main", core.TipReadDone{
		Key: observe.action.Key(), Tip: "tip-1", Exists: true, Commits: []core.CommitOnBranch{{Commit: "", On: false}},
	})
	s = b.branch("main")
	if s.Branch.RecordedTip != "tip-1" || s.Branch.FetchedTip != "" {
		t.Errorf("after the observation the recorded tip is %q and the fetched tip %q, want tip-1 and none",
			s.Branch.RecordedTip, s.Branch.FetchedTip)
	}
	if x := entryOf(t, s, "x"); x.Build == nil || x.Build.Base != "tip-1" {
		t.Fatalf("build of x after the observation = %+v, want one on tip-1", x.Build)
	}
	b.mustDeliver("main", core.LandedPageChecked{Key: b.take(is[core.CheckLandedPage]).action.Key()})
	b.driveTo(is[core.StartCheck])
	if g := b.branch("main").Segments; len(g) != 1 || g[0].Base != "tip-1" {
		t.Errorf("segments = %+v, want one on tip-1", g)
	}
}

// TestBaseCheckResultStoredAndReused checks that a basic check failing on a
// build's tip leads to the check on its base, whose result is stored with the
// digest of the command that check ran and the output it failed with; that a
// later build on that base runs no check on it; and that one runs again once
// the command has changed.
func TestBaseCheckResultStoredAndReused(t *testing.T) {
	onBase := func(a core.Action) bool { r, ok := a.(core.RunBasicCheck); return ok && r.Base }
	onTipOf := func(unit string) func(core.Action) bool {
		return func(a core.Action) bool {
			r, ok := a.(core.RunBasicCheck)
			return ok && !r.Base && r.Location == core.BuildLocationRef("loc-"+unit)
		}
	}
	b := newBench(t)
	b.seedTip("main")
	b.mustSetParams(func(p *train.Params) { p.BasicCheckCommand = "make check" })
	b.mustSubmit("main", "x")
	tip := b.driveTo(onTipOf("x"))
	b.mustDeliver(tip.target, core.BasicCheckFailed{Key: tip.action.Key(), Output: "x.go: broken"})
	base := b.take(onBase)
	digest := store.DigestCommand("make check")
	if got := b.storedEntry("x").Build; got == nil || !got.OnBase || got.BaseCheckDigest != digest {
		t.Errorf("stored build of x with its check on the base in flight = %+v, want on the base with digest %s", got, digest)
	}
	b.mustDeliver(base.target, core.BasicCheckFailed{Key: base.action.Key(), Output: "base broken"})
	got, ok, err := b.store.BaseCheck(b.ctx, nil, benchProject, "tip-main", digest)
	want := store.BaseCheckRecord{Project: benchProject, Base: "tip-main", CommandDigest: digest, FailureSummary: "base broken", RecordedAt: epoch}
	if err != nil || !ok || !reflect.DeepEqual(got, want) {
		t.Errorf("stored result on tip-main = %+v, %v, %v; want %+v", got, ok, err, want)
	}

	b.changeTarget("release", func(r *store.TargetRecord) { r.Tip = "tip-main" })
	b.mustSubmit("release", "y")
	tip = b.driveTo(onTipOf("y"))
	mark := b.rec.mark()
	b.mustDeliver(tip.target, core.BasicCheckFailed{Key: tip.action.Key(), Output: "y.go: broken"})
	for _, c := range b.rec.since(mark) {
		if slices.ContainsFunc(c.actions, onBase) {
			t.Errorf("a check on the base that has a result was issued for %s: %+v", c.target, c.actions)
		}
	}
	if y := entryOf(t, b.branch("release"), "y"); y.Build == nil || y.Build.Step != core.StepPush {
		t.Errorf("build of y after its basic check failed = %+v, want it pushing", y.Build)
	}

	b.mustSetParams(func(p *train.Params) { p.BasicCheckCommand = "make verify" })
	b.changeTarget("hotfix", func(r *store.TargetRecord) { r.Tip = "tip-main" })
	b.mustSubmit("hotfix", "z")
	tip = b.driveTo(onTipOf("z"))
	b.mustDeliver(tip.target, core.BasicCheckFailed{Key: tip.action.Key(), Output: "z.go: broken"})
	if a, _ := b.take(onBase).action.(core.RunBasicCheck); a.Tip != "tip-main" || a.Command != "make verify" {
		t.Errorf("check on the base after the command changed = %+v, want make verify on tip-main", a)
	}
}

// TestWalkEndMarksGoneEntriesReported checks that a landed, ended boarding
// entry a rollback walk finds no longer on the target branch is reported once
// when the walk ends, and stored as reported.
func TestWalkEndMarksGoneEntriesReported(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.mustSubmit("main", "x")
	landing := b.driveTo(is[core.FastForward])
	b.mustDeliver(landing.target, success(landing.action))
	x, s := b.storedEntry("x"), b.branch("main")
	if x.State != train.EntryLanded || x.EndedAt.IsZero() {
		t.Fatalf("x = %+v, want landed and ended", x)
	}
	landedTip := s.Branch.RecordedTip
	b.mustDeliver("main", core.TipReadDone{
		Key: s.Branch.TipRead, Tip: "rolled-back", Exists: true, Commits: []core.CommitOnBranch{{Commit: landedTip, On: false}},
	})
	gone := core.LandedCheck{
		GoneUnit: core.GoneUnit{Entry: core.SequenceNumber(x.Seq), Unit: "x", Approval: "x-approval", LandedTip: landedTip},
		Update:   core.TipUpdate(x.LandedTipUpdate),
	}
	b.mustDeliver("main", core.LandedPageChecked{Key: b.take(is[core.CheckLandedPage]).action.Key(), Entries: []core.LandedCheck{gone}})
	if s = b.branch("main"); s.Branch.Walk == nil || entryOf(t, s, "x").Status != core.EntryLanded {
		t.Fatalf("main while the walk goes on = %+v, want the walk with x loaded landed", s)
	}
	b.mustDeliver("main", core.LandedPageChecked{Key: b.take(is[core.CheckLandedPage]).action.Key()})
	if !b.storedEntry("x").GoneReported {
		t.Error("x is not stored as reported after the walk ended")
	}
	b.process()
	var reported []train.Payload
	for _, e := range b.dump().Events {
		if e.Kind == train.EventLandedContentGone {
			reported = append(reported, e.Payload)
		}
	}
	want := train.LandedContentGonePayload{
		Target: "main", OldTip: train.Commit(landedTip), NewTip: "rolled-back",
		Units: []train.GoneUnit{{Unit: "x", Approval: "x-approval", LandedTip: train.Commit(landedTip)}},
	}
	if len(reported) != 1 || !reflect.DeepEqual(reported[0], want) {
		t.Errorf("x reported gone as %+v, want once as %+v", reported, want)
	}
}

// TestTargetMissingAcrossProcessings checks that an observation finding the
// target branch missing voids its train and reports its entries, that the
// branch stays missing in later processings, where an entry submitted
// afterwards is reported when its turn to build comes, and that a submit to a
// new target branch does not take it for a missing one.
func TestTargetMissingAcrossProcessings(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.mustSubmit("main", "x")
	b.driveTo(is[core.ReadConclusion])
	b.mustDeliver("main", core.TipReadDone{Key: b.branch("main").Branch.TipRead})
	s := b.branch("main")
	if !s.Branch.Missing {
		t.Fatal("main is not missing after the observation found it missing")
	}
	if g := s.Segments; len(g) != 1 || g[0].Status != core.SegmentVoided || g[0].VoidReason != core.VoidTargetMissing {
		t.Errorf("segments of main = %+v, want x's voided as the target is missing", g)
	}
	if r := reportOf(t, s, entryOf(t, s, "x").Report); r.Reason != core.ReasonTargetMissing {
		t.Errorf("report of x = %+v, want one on the missing target", r)
	}
	b.process()
	rows, err := b.store.Targets(b.ctx, nil, store.TargetFilter{Projects: []ids.ProjectID{benchProject}, Targets: []string{"main"}})
	if err != nil || len(rows) != 1 || rows[0].TargetExists {
		t.Errorf("row of main after a later processing = %+v, %v; want one whose branch does not exist", rows, err)
	}
	b.mustSubmit("main", "y")
	s = b.branch("main")
	if y := entryOf(t, s, "y"); y.Build != nil || reportOf(t, s, y.Report).Reason != core.ReasonTargetMissing {
		t.Errorf("y submitted to the missing target = %+v, want reported and not building", y)
	}
	b.mustSubmit("release", "z")
	if r := b.branch("release"); r.Branch.Missing || entryOf(t, r, "z").Build == nil {
		t.Errorf("release after the first submit to it = %+v, want it existing with z building", r)
	}
}

// TestBoardedEventCarriesBranchLink checks that the link of a segment's
// branch is read once, by the processing that first writes the segment, and
// is stored with it and carried by its boarded event; that a branch the
// platform does not know leaves both empty; and that another error writes
// nothing and the processing given again succeeds.
func TestBoardedEventCarriesBranchLink(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.seedTip("dev")
	b.mustSubmit("main", "x")
	push := b.driveTo(is[core.Push])
	errLink := errors.New("link failed")
	b.ext.BranchLinkFunc = func(context.Context, *gorm.DB, ids.ProjectID, string) (string, error) { return "", errLink }
	before := b.dump()
	if err := b.deliver(push.target, success(push.action)); !errors.Is(err, errLink) {
		t.Fatalf("deliver the push with the link failing = %v, want %v", err, errLink)
	}
	if got := b.dump(); !reflect.DeepEqual(got, before) {
		t.Errorf("a failed link read left changes:\n got %+v\nwant %+v", got, before)
	}
	b.ext.BranchLinkFunc = linkOf
	if err := b.deliver(push.target, success(push.action)); err != nil {
		t.Fatalf("deliver the push again: %v", err)
	}
	b.driveTo(is[core.ReadConclusion])

	b.ext.BranchLinkFunc = func(context.Context, *gorm.DB, ids.ProjectID, string) (string, error) { return "", port.ErrNotFound }
	b.mustSubmit("dev", "y")
	push = b.driveTo(is[core.Push])
	if err := b.deliver(push.target, success(push.action)); err != nil {
		t.Fatalf("deliver the push of y: %v", err)
	}
	segments, err1 := b.store.Segments(b.ctx, nil, store.SegmentFilter{Projects: []ids.ProjectID{benchProject}})
	events, err2 := b.store.Events(b.ctx, nil, benchProject, 0, 1000)
	if err := errors.Join(err1, err2); err != nil || len(segments) != 2 {
		t.Fatalf("segments %+v, %v; want x's and y's", segments, err)
	}
	var links, boarded, reads []string
	for _, g := range segments {
		links = append(links, g.Target+" "+g.BranchLink)
	}
	for _, e := range events {
		if p, ok := e.Payload.(train.BoardedPayload); ok {
			boarded = append(boarded, e.Entry.Target+" "+p.BranchLink)
		}
	}
	for _, c := range b.ext.Calls() {
		if c.Method == "BranchLink" {
			reads = append(reads, fmt.Sprint(c.Args...))
		}
	}
	want := []string{"main https://git.example/x/tree/" + segments[0].Branch, "dev "}
	if !slices.Equal(links, want) || !slices.Equal(boarded, want) {
		t.Errorf("stored links %q and boarded links %q, want %q", links, boarded, want)
	}
	x, y := fmt.Sprint(benchProject, segments[0].Branch), fmt.Sprint(benchProject, segments[1].Branch)
	if wantReads := []string{x, x, y}; !slices.Equal(reads, wantReads) {
		t.Errorf("link reads %q, want %q: the failed and the committed read of x's branch, one of y's", reads, wantReads)
	}
}

// TestGrantsOncePerProcessing checks that the recorder is asked for the
// capacity once per processing, in its transaction, with the state of every
// branch after the input, that the grant governs the checks the rounds start,
// and that a failing grant writes nothing.
func TestGrantsOncePerProcessing(t *testing.T) {
	b := newBench(t)
	b.seedTip("main")
	b.seedTip("release")
	b.mustSubmit("main", "x")
	calls := b.rec.grantCalls()
	if len(calls) != 1 || calls[0].tx == nil {
		t.Fatalf("grant calls after one submit = %+v, want one, in the transaction", calls)
	}
	got := calls[0].states
	if len(got) != 2 || got["release"].Branch.Name != "release" || len(got["main"].Entries) != 1 {
		t.Errorf("grants asked for %+v, want main with x boarded and release", got)
	}
	b.process()
	if n := len(b.rec.grantCalls()); n != 2 {
		t.Errorf("grant calls after a processing without input = %d, want 2 in all", n)
	}

	b.rec.grantWith = func(states map[string]*core.State) map[string]core.CapacityGrant {
		return map[string]core.CapacityGrant{"main": {Provided: true, Grant: 0}}
	}
	for len(b.pending) > 0 && !slices.ContainsFunc(b.pending, func(p pending) bool { return is[core.StartCheck](p.action) }) {
		next := b.pending[0]
		b.pending = b.pending[1:]
		if in := b.result(next); in != nil {
			if err := b.deliver(next.target, in); err != nil {
				t.Fatalf("deliver %T: %v", in, err)
			}
		}
	}
	b.process()
	if got := b.branch("main").Segments; len(got) != 1 || got[0].Status != core.SegmentAwaitingCheck {
		t.Errorf("segments with a grant of zero = %+v, want one awaiting check", got)
	}
	if slices.ContainsFunc(b.pending, func(p pending) bool { return is[core.StartCheck](p.action) }) {
		t.Errorf("a check started with a grant of zero provided: %+v", b.pending)
	}

	b.rec.grantWith = nil
	b.process()
	b.take(is[core.StartCheck])

	b.rec.grantFail = errors.New("no capacity reading")
	mark, seq, before := b.rec.mark(), b.store.ChangeSeq(), b.dump()
	if err := b.handle(nil, nil); !errors.Is(err, b.rec.grantFail) {
		t.Fatalf("processing with the grant failing = %v, want %v", err, b.rec.grantFail)
	}
	if b.store.ChangeSeq() != seq || len(b.rec.since(mark)) != 0 || !reflect.DeepEqual(b.dump(), before) {
		t.Errorf("a failed grant wrote something: seq %d -> %d, %d decisions", seq, b.store.ChangeSeq(), len(b.rec.since(mark)))
	}
	b.rec.grantFail = nil
	b.process()
}
