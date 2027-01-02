package assembly_test

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/assembly"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/train/steps"
)

const (
	mainClone    = "/projects/repo"
	checkCommand = "make check"
	pollInterval = 20 * time.Second
)

// commit returns the full commit id made of c.
func commit(c byte) string { return strings.Repeat(string(c), 40) }

// e2eRig is a train module assembled over a test database of one connection, with the production adapters in front
// of externaltest and exectest and the world answering the commands. It runs inside a synctest bubble on a manual
// clock, so that synctest.Wait lets every processing and action due run to its end. The project's targets are at
// the tips given, with the basic check command checkCommand; prepare runs before the module starts.
type e2eRig struct {
	t       *testing.T
	ctx     context.Context
	handle  *gorm.DB
	store   *store.Store
	clock   *clocktest.Manual
	ext     *externaltest.Fake
	x       *exectest.Fake
	w       *world
	logs    *logSink
	project ids.ProjectID

	mu    sync.Mutex
	inst  *assembly.Instance
	gates map[externaltest.Method]chan struct{}
}

// e2eUnit is a unit with its build location.
type e2eUnit struct {
	id       ids.ItemID
	location string
}

func newUnit(name string) e2eUnit {
	return e2eUnit{id: ids.New[ids.ItemID](), location: "/srv/worktrees/" + name}
}

func newE2ERig(t *testing.T, targets map[string]string, prepare ...func(*e2eRig)) *e2eRig {
	t.Helper()
	handle := storetest.Open(t)
	pool, err := handle.DB()
	if err != nil {
		t.Fatalf("connection pool: %v", err)
	}
	// Concurrent transactions then wait for the connection, which synctest counts as blocked, not in SQLite's busy
	// handler, whose sleep it does not.
	pool.SetMaxOpenConns(1)
	clk := clocktest.New(epoch)
	r := &e2eRig{
		t: t, handle: handle, store: newStore(t, handle), clock: clk, ext: externaltest.New(),
		x: exectest.New(exectest.WithClock(clk.Now)), logs: &logSink{}, project: ids.New[ids.ProjectID](),
		gates: map[externaltest.Method]chan struct{}{},
	}
	r.ctx = tenanttest.Enter(t, log.WithLogger(context.WithoutCancel(t.Context()), r.logs.logger()), tenantOne)
	r.ext.AddProject(external.Project{ID: r.project, Name: "repo", Root: mainClone, DefaultBranch: "main"},
		"https://forge.example/o/repo.git")
	r.x.AddProject(r.project)
	if _, err = r.x.Sandboxes().Create(r.ctx, exec.CreateRequest{
		Key: "sandbox-key", Project: r.project, Kind: exec.KindDedicated, Declaration: exec.Declaration{Image: "img"},
	}); err != nil {
		t.Fatalf("create the dedicated sandbox: %v", err)
	}
	for target, tip := range targets {
		r.ext.SetHead(r.project, target, external.BranchHead{Head: tip, Exists: true})
		err = r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
			return r.store.PutTarget(ctx, tx, store.TargetRecord{Project: r.project, Target: target, Tip: train.Commit(tip), TargetExists: true})
		})
		if err != nil {
			t.Fatalf("seed %s: %v", target, err)
		}
	}
	r.w = newWorld(t, r.ctx, r.project, r.x, r.ext)
	for _, p := range prepare {
		p(r)
	}
	r.start()
	t.Cleanup(func() {
		r.stop()
		r.logs.noWarnings(t)
	})
	params := train.DefaultParams()
	params.BasicCheckCommand = checkCommand
	if err = r.instance().SetParams(r.ctx, r.project, params); err != nil {
		t.Fatalf("SetParams: %v", err)
	}
	r.settle()
	return r
}

// start assembles an instance on the rig's database and doubles and starts it.
func (r *e2eRig) start() {
	r.t.Helper()
	inst, err := assembly.Assemble(assembly.Config{
		DB: r.handle, Roster: &roster{t: r.t}, Clock: r.clock,
		Projects: r.ext, Materials: r.ext, Checks: gatedChecks{Checks: r.ext, r: r}, Branches: checkedBranches{Branches: r.ext, r: r},
		Sandboxes: r.x.Sandboxes(), Commands: worldCommands{Commands: r.x.Commands(), w: r.w, mainClone: mainClone},
		Credentials: r.x.Credentials(),
	})
	if err != nil {
		r.t.Fatalf("Assemble: %v", err)
	}
	if err = inst.Start(r.ctx); err != nil {
		r.t.Fatalf("Start: %v", err)
	}
	r.mu.Lock()
	r.inst = inst
	r.mu.Unlock()
}

// stop stops the running instance, if any.
func (r *e2eRig) stop() {
	r.t.Helper()
	r.mu.Lock()
	inst := r.inst
	r.inst = nil
	r.mu.Unlock()
	if inst != nil {
		if err := inst.Stop(r.ctx); err != nil {
			r.t.Errorf("Stop: %v", err)
		}
	}
}

func (r *e2eRig) instance() *assembly.Instance {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.inst
}

// hold keeps the calls of method to externaltest waiting until release.
func (r *e2eRig) hold(method externaltest.Method) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gates[method] = make(chan struct{})
}

// release lets the held calls of method go on and settles.
func (r *e2eRig) release(method externaltest.Method) {
	r.t.Helper()
	r.mu.Lock()
	gate := r.gates[method]
	delete(r.gates, method)
	r.mu.Unlock()
	close(gate)
	r.settle()
}

// releaseHeld lets the calls of method held so far go on, keeps holding the later ones and settles.
func (r *e2eRig) releaseHeld(method externaltest.Method) {
	r.t.Helper()
	r.mu.Lock()
	gate := r.gates[method]
	r.gates[method] = make(chan struct{})
	r.mu.Unlock()
	close(gate)
	r.settle()
}

// pass waits while the calls of method are held.
func (r *e2eRig) pass(ctx context.Context, method externaltest.Method) {
	r.mu.Lock()
	gate := r.gates[method]
	r.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
		}
	}
}

// gatedChecks is externaltest's checks with its check starts held while the test asks.
type gatedChecks struct {
	external.Checks
	r *e2eRig
}

func (c gatedChecks) StartCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, head, target string) (external.CheckRequestRef, error) {
	c.r.pass(ctx, externaltest.MethodStartCheck)
	return c.Checks.StartCheck(ctx, key, project, branch, head, target)
}

// checkedBranches is externaltest's branches with its fast-forwards held while the test asks and each checked
// against the double's head and the reader: it starts at the head and moves to the tip of the segment at the head
// of the train, which has passed or was waived (properties 1 and 2).
type checkedBranches struct {
	external.Branches
	r *e2eRig
}

func (b checkedBranches) FastForward(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, expected, next string) (external.FastForwardResult, error) {
	t := b.r.t
	b.r.pass(ctx, externaltest.MethodFastForward)
	head, err := b.Head(ctx, project, branch)
	if err != nil || head.Head != expected {
		t.Errorf("fast-forward of %s from %s while its head is %+v, %v", branch, expected, head, err)
	}
	if inst := b.r.instance(); inst != nil {
		v, viewErr := inst.TrainView(ctx, nil, project)
		i := slices.IndexFunc(v.Branches, func(bv train.BranchView) bool { return bv.Target == branch })
		switch {
		case viewErr != nil || i < 0 || len(v.Branches[i].Train) == 0:
			t.Errorf("fast-forward of %s with no train in view: %v", branch, viewErr)
		case v.Branches[i].Train[0].Base != train.Commit(expected) || v.Branches[i].Train[0].Tip != train.Commit(next) ||
			v.Branches[i].Train[0].State != train.SegmentPassed:
			t.Errorf("fast-forward of %s from %s to %s, head of the train %+v", branch, expected, next, v.Branches[i].Train[0])
		}
	}
	return b.Branches.FastForward(ctx, key, project, branch, expected, next)
}

// settle lets everything due run to its end, then checks that every unfinished entry and segment waits for
// something.
func (r *e2eRig) settle() {
	r.t.Helper()
	synctest.Wait()
	for _, b := range r.view().Branches {
		for _, e := range b.Entries {
			if len(e.Waits) == 0 {
				r.t.Errorf("entry of %s, %s on %s, waits for nothing", e.Unit, e.State, b.Target)
			}
		}
		for _, g := range b.Train {
			if len(g.Waits) == 0 {
				r.t.Errorf("segment %s, %s on %s, waits for nothing", g.ID, g.State, b.Target)
			}
		}
	}
}

// poll lets one poll interval pass.
func (r *e2eRig) poll() {
	r.t.Helper()
	r.clock.Advance(pollInterval)
	r.settle()
}

// quiet lets three poll intervals pass and checks that they bring no event, no action record and no change of the
// view (property 12).
func (r *e2eRig) quiet() {
	r.t.Helper()
	events, keys, view := r.events(0), r.actionKeys(), r.view()
	for range 3 {
		r.poll()
	}
	if got := r.events(0); len(got) != len(events) {
		r.t.Errorf("events after three poll intervals: %d, want %d", len(got), len(events))
	}
	if got := r.actionKeys(); !slices.Equal(got, keys) {
		r.t.Errorf("action records after three poll intervals: %v, want %v", got, keys)
	}
	if got := r.view(); !reflect.DeepEqual(got, view) {
		r.t.Errorf("view after three poll intervals:\n%+v\nwant\n%+v", got, view)
	}
}

// running returns the running command of step, failing the test when there is none.
func (r *e2eRig) running(step steps.Name) map[string]string {
	r.t.Helper()
	c, ok := r.w.running(step)
	if !ok {
		r.t.Fatalf("no %s command runs", step)
	}
	return c.args
}

// step answers the oldest running command of step and settles.
func (r *e2eRig) step(step steps.Name) {
	r.t.Helper()
	r.w.release(step, nil)
	r.settle()
}

// conclude makes the platform conclude the check of u's last segment at its tip as state with evidence, from one
// run named ci.
func (r *e2eRig) conclude(u e2eUnit, state external.ConclusionState, evidence ...external.Evidence) {
	r.t.Helper()
	h := r.history(u)
	if len(h) == 0 || h[len(h)-1].CheckRequest == nil {
		r.t.Fatalf("no check request for %s: %+v", u.id, h)
	}
	g, at := h[len(h)-1], r.clock.Now()
	req := external.CheckRequestRef{Ref: g.CheckRequest.Ref, URL: g.CheckRequest.Link}
	r.ext.SetSegmentConclusion(r.project, req, string(g.Tip), external.SegmentConclusion{
		Conclusion: external.Conclusion{
			State: state, Runs: []external.Run{{Name: "ci", URL: req.URL + "/ci", Started: at, Ended: at}}, Evidence: evidence,
		},
		RequestOpen: true,
	})
}

func (r *e2eRig) submit(u e2eUnit, target string, priority train.Priority) train.SubmitResult {
	r.t.Helper()
	res, err := r.instance().Submit(r.ctx, train.SubmitRequest{
		Project: r.project, Unit: u.id, Approval: ids.New[ids.ApprovalID](), Target: target, Priority: priority,
		Range:         train.CommitRange{From: train.Commit(commit('1')), To: train.Commit(commit('2'))},
		BuildLocation: u.location,
	})
	if err != nil {
		r.t.Fatalf("Submit: %v", err)
	}
	r.settle()
	return res
}

func (r *e2eRig) view() train.TrainView {
	r.t.Helper()
	v, err := r.instance().TrainView(r.ctx, nil, r.project)
	if err != nil {
		r.t.Fatalf("TrainView: %v", err)
	}
	return v
}

func (r *e2eRig) branch(target string) train.BranchView {
	r.t.Helper()
	for _, b := range r.view().Branches {
		if b.Target == target {
			return b
		}
	}
	r.t.Fatalf("no branch %s in the view", target)
	return train.BranchView{}
}

func (r *e2eRig) entry(u e2eUnit) train.EntryDetail {
	r.t.Helper()
	e, err := r.instance().Entry(r.ctx, nil, r.project, u.id)
	if err != nil {
		r.t.Fatalf("Entry: %v", err)
	}
	return e
}

func (r *e2eRig) history(u e2eUnit) []train.SegmentView {
	r.t.Helper()
	h, err := r.instance().SegmentHistory(r.ctx, nil, r.project, u.id)
	if err != nil {
		r.t.Fatalf("SegmentHistory: %v", err)
	}
	return h
}

// events returns the events after seq.
func (r *e2eRig) events(after int64) []train.Event {
	r.t.Helper()
	es, err := r.instance().ReadEvents(r.ctx, nil, r.project, after, 1000)
	if err != nil {
		r.t.Fatalf("ReadEvents: %v", err)
	}
	return es
}

// lastEvent returns the number of the project's last event, zero when there is none.
func (r *e2eRig) lastEvent() int64 {
	r.t.Helper()
	es := r.events(0)
	if len(es) == 0 {
		return 0
	}
	return es[len(es)-1].Seq
}

// actionKeys returns the keys of the project's action records, in order.
func (r *e2eRig) actionKeys() []ids.IdempotencyKey {
	r.t.Helper()
	rs, err := r.store.Actions(r.ctx, nil, store.ActionFilter{Projects: []ids.ProjectID{r.project}})
	if err != nil {
		r.t.Fatalf("read the action records: %v", err)
	}
	keys := make([]ids.IdempotencyKey, len(rs))
	for i, a := range rs {
		keys[i] = a.Key
	}
	slices.Sort(keys)
	return keys
}

// titles returns the titles of what the query kind name lists under filter, the project's only.
func (r *e2eRig) titles(name string, filter map[string]any) []string {
	r.t.Helper()
	f := map[string]any{"project": []any{string(r.project)}}
	for k, v := range filter {
		f[k] = v
	}
	for _, k := range r.instance().Kinds() {
		if k.Descriptor().Name != name {
			continue
		}
		page, err := k.List(r.ctx, nil, querykind.ListRequest{Filter: f, Limit: 500})
		if err != nil || page.Total != len(page.Items) {
			r.t.Fatalf("%s List = %+v, %v", name, page, err)
		}
		out := make([]string, len(page.Items))
		for i, s := range page.Items {
			out[i] = s.Title
		}
		return out
	}
	r.t.Fatalf("no kind %s", name)
	return nil
}

// actionCount returns how many action records of kind train.action lists.
func (r *e2eRig) actionCount(kind train.ActionKind) int {
	r.t.Helper()
	return len(r.titles("train.action", map[string]any{"kind": []any{string(kind)}}))
}

// newEvents checks that the events after *seen are of kinds, in order, that train.event lists the same kinds for
// target, and moves *seen past them.
func (r *e2eRig) newEvents(seen *int64, target string, kinds ...train.EventKind) []train.Event {
	r.t.Helper()
	es := r.events(*seen)
	got := make([]train.EventKind, len(es))
	for i, e := range es {
		got[i] = e.Kind
	}
	if !slices.Equal(got, kinds) {
		r.t.Errorf("events after %d: %v, want %v", *seen, got, kinds)
	}
	if len(es) > 0 {
		*seen = es[len(es)-1].Seq
	}
	var all []string
	for _, e := range r.events(0) {
		if e.Entry != nil && e.Entry.Target == target {
			all = append(all, string(e.Kind))
		}
	}
	if listed := r.titles("train.event", map[string]any{"target": []any{target}}); !slices.Equal(listed, all) {
		r.t.Errorf("train.event for %s lists %v, want %v", target, listed, all)
	}
	return es
}

// calls returns the calls of method externaltest received.
func (r *e2eRig) calls(method externaltest.Method) []externaltest.Call {
	var out []externaltest.Call
	for _, c := range r.ext.Calls() {
		if c.Method == method {
			out = append(out, c)
		}
	}
	return out
}
