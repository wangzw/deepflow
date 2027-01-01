package line_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/internal/line/linetest"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	tenantOne = tenant.ID("tenant-one")
	tenantTwo = tenant.ID("tenant-two")
	project2  = ids.ProjectID("0190a0b2-0000-7000-8000-000000000002")
	// hung is how long a test waits for the lines before it fails.
	hung = 10 * time.Second
)

// roster lists tenant-one and enters any tenant with tenanttest.Enter.
type roster struct{ t testing.TB }

func (roster) List(context.Context) ([]tenant.Tenant, error) {
	return []tenant.Tenant{{ID: tenantOne, Name: string(tenantOne)}}, nil
}

func (r roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// logBuffer keeps log records and signals each write to a waiting test.
type logBuffer struct {
	mu    sync.Mutex
	buf   bytes.Buffer
	wrote chan struct{}
}

func (b *logBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	n, err := b.buf.Write(p)
	select {
	case b.wrote <- struct{}{}:
	default:
	}
	return n, err
}

func (b *logBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// counter counts events of a double for a test that waits for them.
type counter chan struct{}

func newCounter() counter { return make(counter, 100) }

func (c counter) hit() { c <- struct{}{} }

func (c counter) wait(t *testing.T, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(hung):
		t.Fatalf("no %s", what)
	}
}

// linesRig is a rig with what New needs: the store behind
// storefake.Failing, the linetest doubles, rules with a precondition, a
// manual clock only tests move, a roster of tenant-one and a start context
// whose logger writes JSON into logs.
type linesRig struct {
	*rig
	failing *storefake.Failing
	clock   *clocktest.Manual
	clk     clock.Clock
	rules   core.Rules
	router  linetest.Router
	loader  linetest.Loader
	writes  linetest.LedgerWriter
	records linetest.RecordWriter
	actions linetest.ActionRecorder
	prep    linetest.Preparer
	waker   linetest.ActionWaker
	opts    line.Options
	base    context.Context
	logs    *logBuffer
}

func newLinesRig(t *testing.T) *linesRig {
	t.Helper()
	r := &linesRig{rig: newRig(t), clock: clocktest.New(stepAt), logs: &logBuffer{wrote: make(chan struct{}, 1)}}
	r.clk = r.clock
	r.failing = storefake.NewFailing(r.store)
	r.ledger.WriteFunc = r.writes.Write
	if err := r.rules.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }); err != nil {
		t.Fatalf("SetPrecondition: %v", err)
	}
	r.base = log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(r.logs, nil)))
	return r
}

func (r *linesRig) config(t *testing.T) line.Config {
	return line.Config{
		Store: r.failing, Ledger: r.ledger, External: r.external, Train: r.train, Agent: r.agent,
		Rules: &r.rules, Router: &r.router, Loader: &r.loader, Records: &r.records, Actions: &r.actions,
		Preparer: &r.prep, Waker: &r.waker, Roster: roster{t: t}, Clock: r.clk, Options: r.opts,
	}
}

// start returns started lines; they are stopped when the test ends.
func (r *linesRig) start(t *testing.T) *line.Lines {
	t.Helper()
	return r.startWith(t, r.config(t))
}

// startWith returns lines started from c; they are stopped when the test ends.
func (r *linesRig) startWith(t *testing.T, c line.Config) *line.Lines {
	t.Helper()
	l, err := line.New(c)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := l.Start(r.base); err != nil {
		t.Fatalf("Start: %v", err)
	}
	t.Cleanup(func() {
		if err := l.Stop(context.Background()); err != nil {
			t.Errorf("Stop: %v", err)
		}
	})
	return l
}

// await waits until cond holds, checking it again after each commit of the
// store.
func (r *linesRig) await(t *testing.T, what string, cond func() bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), hung)
	defer cancel()
	for seen := r.store.ChangeSeq(); !cond(); {
		var err error
		if seen, err = r.store.WaitChange(ctx, seen); err != nil {
			t.Fatalf("waiting for %s: %v", what, err)
		}
	}
}

// awaitLog waits until the log holds want.
func (r *linesRig) awaitLog(t *testing.T, want string) {
	t.Helper()
	deadline := time.After(hung)
	for !strings.Contains(r.logs.String(), want) {
		select {
		case <-r.logs.wrote:
		case <-deadline:
			t.Fatalf("no log record with %q in:\n%s", want, r.logs.String())
		}
	}
}

func (r *linesRig) addPolicy(t *testing.T, p ids.ProjectID) {
	t.Helper()
	err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		return r.store.PutPolicy(ctx, tx, store.Policy{Project: p, Document: json.RawMessage(`{}`), UpdatedAt: stepAt})
	})
	if err != nil {
		t.Fatalf("PutPolicy: %v", err)
	}
}

func (r *linesRig) position(t *testing.T, ctx context.Context, p ids.ProjectID, src flow.InputSource) int64 {
	t.Helper()
	got, err := line.ReadPositions(ctx, nil, r.store, p)
	if err != nil {
		t.Fatalf("ReadPositions: %v", err)
	}
	return got[src]
}

func (r *linesRig) own(t *testing.T, p ids.ProjectID) int64 {
	return r.position(t, r.ctx, p, flow.SourceOwn)
}

func (r *linesRig) timer(t *testing.T, key string) *store.Timer {
	t.Helper()
	timers, err := r.store.Timers(r.ctx, nil, store.TimerFilter{Projects: []ids.ProjectID{project}})
	if err != nil {
		t.Fatalf("Timers: %v", err)
	}
	for _, x := range timers {
		if x.Key == key {
			return &x
		}
	}
	return nil
}

func pauseOf(p ids.ProjectID, s int64) core.Input {
	return coretest.Control(p, at(s), ids.IdempotencyKey(fmt.Sprintf("conversation:pause-%d", s)), flow.PauseProject{Project: p})
}

func lineName(id tenant.ID, p string) string { return "flow-line/" + string(id) + "/" + p }

// none serves no change of any project.
func none[C any](context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]C, error) { return nil, nil }

// TestOneLinePerProject checks that each project with a policy gets a line
// of its own beside the tenant's service line, that two projects' lines run
// at the same time, and that each handles its inputs strictly in order.
func TestOneLinePerProject(t *testing.T) {
	r := newLinesRig(t)
	r.addPolicy(t, project)
	r.addPolicy(t, project2)
	r.ledger.ChangesFunc = none[port.LedgerChange]
	r.external.ChangesFunc = none[port.ExternalChange]
	r.train.EventsFunc = none[port.TrainEvent]
	for s := range int64(3) {
		r.addInputs(t, pauseOf(project, s+1), pauseOf(project2, s+1))
	}
	arrived := map[ids.ProjectID]chan struct{}{project: make(chan struct{}), project2: make(chan struct{})}
	var first sync.Map
	r.prep.Func = func(_ context.Context, in core.Input) (core.Input, error) {
		if _, again := first.LoadOrStore(in.Project, true); again {
			return in, nil
		}
		close(arrived[in.Project])
		other := map[ids.ProjectID]ids.ProjectID{project: project2, project2: project}[in.Project]
		select {
		case <-arrived[other]:
			return in, nil
		case <-time.After(hung):
			return in, fmt.Errorf("the line of %s did not run meanwhile", other)
		}
	}
	var mu sync.Mutex
	routed := map[ids.ProjectID][]string{}
	r.router.Func = func(_ context.Context, _ *gorm.DB, in core.Input) ([]core.Route, error) {
		mu.Lock()
		defer mu.Unlock()
		routed[in.Project] = append(routed[in.Project], in.Identity)
		return nil, nil
	}
	l := r.start(t)
	r.await(t, "both projects' inputs", func() bool { return r.own(t, project) == 3 && r.own(t, project2) == 3 })
	want := []string{lineName(tenantOne, string(project)), lineName(tenantOne, string(project2)), lineName(tenantOne, "service")}
	if got := l.Names(); !slices.Equal(got, want) {
		t.Errorf("lines %v, want %v", got, want)
	}
	mu.Lock()
	defer mu.Unlock()
	for _, p := range []ids.ProjectID{project, project2} {
		if want := []string{pauseOf(p, 1).Identity, pauseOf(p, 2).Identity, pauseOf(p, 3).Identity}; !slices.Equal(routed[p], want) {
			t.Errorf("inputs of %s handled as %v, want %v", p, routed[p], want)
		}
	}
}

// feed serves changes a test appends while the lines run. A read that finds
// nothing right after one that found a change signals idle: the round that
// ends a line's run asks last the source that gave its last entry.
type feed[C any] struct {
	mu    sync.Mutex
	list  []C
	found bool
	idle  counter
}

func newFeed[C any]() *feed[C] { return &feed[C]{idle: newCounter()} }

func (f *feed[C]) add(c C) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.list = append(f.list, c)
}

func (f *feed[C]) serve(read func([]C) []C) []C {
	f.mu.Lock()
	defer f.mu.Unlock()
	got := read(f.list)
	if len(got) == 0 && f.found {
		f.idle.hit()
	}
	f.found = len(got) > 0
	return got
}

// TestLowerChangesWakeLines checks that a change of the ledger, the train,
// agent or external wakes an idle line, which then reads it.
func TestLowerChangesWakeLines(t *testing.T) {
	r := newLinesRig(t)
	r.addPolicy(t, project)
	ledger, external, train, agent := newFeed[port.LedgerChange](), newFeed[port.ExternalChange](), newFeed[port.TrainEvent](), newFeed[port.RunChange]()
	r.ledger.ChangesFunc = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after int64, limit int) ([]port.LedgerChange, error) {
		return ledger.serve(func(cs []port.LedgerChange) []port.LedgerChange {
			got, _ := changes(ledgerNumber, cs...)(ctx, tx, p, after, limit)
			return got
		}), nil
	}
	r.external.ChangesFunc = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after int64, limit int) ([]port.ExternalChange, error) {
		return external.serve(func(cs []port.ExternalChange) []port.ExternalChange {
			got, _ := changes(externalNumber, cs...)(ctx, tx, p, after, limit)
			return got
		}), nil
	}
	r.train.EventsFunc = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after int64, limit int) ([]port.TrainEvent, error) {
		return train.serve(func(cs []port.TrainEvent) []port.TrainEvent {
			got, _ := changes(trainSeq, cs...)(ctx, tx, p, after, limit)
			return got
		}), nil
	}
	r.agent.RunChangesFunc = func(ctx context.Context, tx *gorm.DB, s port.ChangeStream, after uint64, limit int) ([]port.RunChange, error) {
		if s != port.ProjectStream(project) {
			return nil, nil
		}
		return agent.serve(func(cs []port.RunChange) []port.RunChange {
			got, _ := runChanges(map[port.ChangeStream][]port.RunChange{s: cs})(ctx, tx, s, after, limit)
			return got
		}), nil
	}
	seqs := map[flow.InputSource]changeseq.Seq{
		flow.SourceLedger: changeseq.New(), flow.SourceExternal: changeseq.New(), flow.SourceTrain: changeseq.New(), flow.SourceAgent: changeseq.New(),
	}
	r.ledger.ChangeSeqFunc, r.ledger.WaitChangeFunc = seqs[flow.SourceLedger].ChangeSeq, seqs[flow.SourceLedger].WaitChange
	r.train.ChangeSeqFunc, r.train.WaitChangeFunc = seqs[flow.SourceTrain].ChangeSeq, seqs[flow.SourceTrain].WaitChange
	r.agent.ChangeSeqFunc, r.agent.WaitChangeFunc = seqs[flow.SourceAgent].ChangeSeq, seqs[flow.SourceAgent].WaitChange
	r.external.ChangesAppendedFunc = func() changeseq.Waiter { return seqs[flow.SourceExternal] }
	confirmed := func(seq uint64) port.RunChange {
		return port.RunChange{Seq: seq, Kind: port.RunChangeMessageConfirmed, At: at(int64(seq)), Run: run, Session: session}
	}
	agent.add(confirmed(1))
	r.start(t)
	agent.idle.wait(t, "the end of the first run")
	report := port.TrainEvent{
		Project: project, Seq: 40, Kind: port.TrainEventNeedsAuthor, At: at(5),
		Payload: port.ReportPayload{Report: 12, ReportKind: port.ReportKindNeedsAuthor},
	}
	for _, c := range []struct {
		source   flow.InputSource
		position int64
		add      func()
		idle     counter
	}{
		{flow.SourceLedger, 7, func() {
			ledger.add(port.LedgerChange{Number: 7, Project: project, Item: unit, Kind: port.LedgerChangeHoldReleased, At: at(3)})
		}, ledger.idle},
		{flow.SourceTrain, 40, func() { train.add(report) }, train.idle},
		{flow.SourceAgent, 2, func() { agent.add(confirmed(2)) }, agent.idle},
		{flow.SourceExternal, 3, func() {
			external.add(port.ExternalChange{Number: 3, Project: project, Kind: port.ExternalChangeKindIssueClosed, At: at(4)})
		}, external.idle},
	} {
		c.add()
		seqs[c.source].Bump()
		r.await(t, string(c.source)+"'s change", func() bool { return r.position(t, r.ctx, project, c.source) == c.position })
		c.idle.wait(t, "the end of the run after "+string(c.source)+"'s change")
	}
}

// TestFailedWaitForChangesRetried checks that when waiting for the ledger's
// changes fails twice in a row, the lines log the class once, wait again
// after the minimum backoff each time, and a change after that wakes an
// idle line.
func TestFailedWaitForChangesRetried(t *testing.T) {
	const secret = "/var/lib/deepflow/ledger.sock"
	r := newLinesRig(t)
	clk := timerClock{Manual: r.clock, armed: make(chan time.Duration, 10)}
	r.clk = clk
	r.addPolicy(t, project)
	ledger := newFeed[port.LedgerChange]()
	r.ledger.ChangesFunc = func(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after int64, limit int) ([]port.LedgerChange, error) {
		return ledger.serve(func(cs []port.LedgerChange) []port.LedgerChange {
			got, _ := changes(ledgerNumber, cs...)(ctx, tx, p, after, limit)
			return got
		}), nil
	}
	seq, waits := changeseq.New(), newCounter()
	var calls atomic.Int64
	r.ledger.ChangeSeqFunc = seq.ChangeSeq
	r.ledger.WaitChangeFunc = func(ctx context.Context, seen uint64) (uint64, error) {
		waits.hit()
		if calls.Add(1) <= 2 {
			return 0, fmt.Errorf("read %s: %w", secret, errInjected)
		}
		return seq.WaitChange(ctx, seen)
	}
	hold := func(n int64) port.LedgerChange {
		return port.LedgerChange{Number: n, Project: project, Item: unit, Kind: port.LedgerChangeHoldReleased, At: at(n)}
	}
	ledger.add(hold(1))
	r.start(t)
	ledger.idle.wait(t, "the end of the first run")
	for i := range 2 {
		waits.wait(t, fmt.Sprintf("failed wait %d", i+1))
		select {
		case d := <-clk.armed:
			if d != time.Second {
				t.Errorf("the lines wait %v after failed wait %d, want the minimum backoff of 1s", d, i+1)
			}
			r.clock.Advance(d)
		case <-time.After(hung):
			t.Fatalf("after failed wait %d for ledger changes the lines do not wait to try again", i+1)
		}
	}
	waits.wait(t, "the wait after the failures")
	ledger.add(hold(7))
	seq.Bump()
	r.await(t, "the ledger change after the failed waits", func() bool { return r.position(t, r.ctx, project, flow.SourceLedger) == 7 })
	logs := r.logs.String()
	if n := strings.Count(logs, `"msg":"flow lines cannot wait for changes"`); n != 1 || strings.Contains(logs, secret) ||
		!strings.Contains(logs, `"source":"ledger","class":"failed"`) {
		t.Errorf("%d records of the failed waits, want one with the source and the class only:\n%s", n, logs)
	}
}

// TestWakeStartsNewProjectLine checks that a wake for a project or a
// tenant without a line starts one that handles its inputs, and that a
// second wake starts no second line.
func TestWakeStartsNewProjectLine(t *testing.T) {
	r := newLinesRig(t)
	l := r.start(t)
	if got := l.Names(); !slices.Equal(got, []string{lineName(tenantOne, "service")}) {
		t.Fatalf("lines before the wakes %v, want the service line only", got)
	}
	r.addInputs(t, pauseControl(1))
	l.Wake(r.ctx, project)
	r.await(t, "the new project's input", func() bool { return r.own(t, project) == 1 })
	two := tenanttest.Enter(t, t.Context(), tenantTwo)
	err := r.store.Transact(two, func(ctx context.Context, tx *gorm.DB) error {
		rec, err := inputs.Encode(coretest.Situation(core.InputSituationNoOutput, "", at(2), run, session))
		if err == nil {
			_, _, err = r.store.AddInput(ctx, tx, rec)
		}
		return err
	})
	if err != nil {
		t.Fatalf("adding tenant-two's input: %v", err)
	}
	l.Wake(two, "")
	r.await(t, "tenant-two's service input", func() bool { return r.position(t, two, "", flow.SourceOwn) == 1 })
	l.Wake(r.ctx, project)
	want := []string{lineName(tenantOne, string(project)), lineName(tenantOne, "service"), lineName(tenantTwo, "service")}
	if got := l.Names(); !slices.Equal(got, want) {
		t.Errorf("lines %v, want %v", got, want)
	}
}

// TestStartUpArmsFetchTimer checks that a project line's start-up pass puts
// the timed fetch of the target branches due at once, for a new line and for
// a restarted one whose entry has fired and gone, replaces an entry that is
// due later, and leaves one already due.
func TestStartUpArmsFetchTimer(t *testing.T) {
	after := func(d time.Duration) *time.Duration { return &d }
	for _, c := range []struct {
		name   string
		stored *time.Duration
		pass   time.Duration
		want   time.Duration
	}{
		{"new line", nil, 0, 0},
		{"restarted line after the entry fired", nil, 5 * time.Minute, 5 * time.Minute},
		{"later entry replaced", after(time.Hour), 0, 0},
		{"entry already due kept", after(-time.Hour), 0, -time.Hour},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newLinesRig(t)
			r.addPolicy(t, project)
			r.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, _ core.Scope, now time.Time) (*core.Snapshot, error) {
				s := coretest.NewSnapshot(p, now)
				s.ProjectView.Policy.Retention = 24 * time.Hour
				return s, nil
			}
			if c.stored != nil {
				err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
					return r.store.PutTimer(ctx, tx, store.Timer{
						Project: project, Key: core.FetchTimerKey, Kind: string(core.InputTimerFetchTargetBranch),
						Object: store.Object{Kind: string(core.ObjectProject)}, DueAt: stepAt.Add(*c.stored), CreatedAt: stepAt,
					})
				})
				if err != nil {
					t.Fatalf("PutTimer: %v", err)
				}
			}
			r.clock.Advance(c.pass)
			r.start(t)
			r.await(t, "the retention timer", func() bool { return r.timer(t, "action-records-expired") != nil })
			x := r.timer(t, core.FetchTimerKey)
			if x == nil || x.Kind != string(core.InputTimerFetchTargetBranch) || x.Object.Kind != string(core.ObjectProject) ||
				!x.DueAt.Equal(stepAt.Add(c.want)) {
				t.Errorf("fetch timer %+v, want one about the project due at %v", x, stepAt.Add(c.want))
			}
		})
	}
}

// TestNewCheckerOptional checks that New builds lines from a Config without a
// Checker, still refuses one without a part it needs, and that lines built
// with a Checker check each input.
func TestNewCheckerOptional(t *testing.T) {
	r := newLinesRig(t)
	missing := r.config(t)
	missing.Router = nil
	if _, err := line.New(missing); !errors.Is(err, core.ErrInvalid) || !strings.Contains(err.Error(), "Router") {
		t.Errorf("New without a router = %v, want core.ErrInvalid naming it", err)
	}
	if _, err := line.New(r.config(t)); err != nil {
		t.Errorf("New without a checker: %v", err)
	}
	var checker linetest.Checker
	c := r.config(t)
	c.Checker = &checker
	l := r.startWith(t, c)
	r.addInputs(t, pauseControl(1))
	l.Wake(r.ctx, project)
	r.await(t, "the project's input", func() bool { return r.own(t, project) == 1 })
	if calls := checker.Calls(); len(calls) != 1 || calls[0].Input.Identity != pauseControl(1).Identity {
		t.Errorf("checks %+v, want one of own input 1", calls)
	}
}

// TestRestartContinuesFromPositions checks that lines started on the
// database of stopped lines, which committed one input and failed the next
// before its commit, handle the rest once from the stored positions, and
// that their start-up pass, a whole-project load before they route input 2,
// records nothing new for the settled project.
func TestRestartContinuesFromPositions(t *testing.T) {
	r := newLinesRig(t)
	r.addPolicy(t, project)
	r.addInputs(t, pauseControl(1), pauseControl(2), pauseControl(3))
	var mu sync.Mutex
	var routed []string
	// wholeAt holds, for each whole-project load, how many routings came before it.
	var wholeAt []int
	failed, failedOnce := newCounter(), false
	r.router.Func = func(_ context.Context, _ *gorm.DB, in core.Input) ([]core.Route, error) {
		mu.Lock()
		defer mu.Unlock()
		routed = append(routed, in.Identity)
		return []core.Route{unitRoute(unit2Ref, 0)}, nil
	}
	r.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
		mu.Lock()
		defer mu.Unlock()
		if scope.Whole {
			wholeAt = append(wholeAt, len(routed))
		}
		if scope.Whole && len(routed) > 0 && routed[len(routed)-1] == pauseControl(2).Identity && !failedOnce {
			failedOnce = true
			failed.hit()
			return nil, errInjected
		}
		state := flow.UnitImplementing
		if len(r.records.Writes()) > 0 {
			state = flow.UnitInReview
		}
		return coretest.NewSnapshot(p, now, coretest.WithUnit(unit, state), coretest.WithUnit(unit2, flow.UnitInReview)), nil
	}
	check := func(in core.Input) core.Action {
		return core.Action{Kind: core.ActionComputeChangeSize, Project: project, Object: unit2Ref, Key: ids.IdempotencyKey("restart:" + in.Identity)}
	}
	register := func(_ *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
		return core.Plan{Row: row, Verdict: core.VerdictApply, Ledger: []port.LedgerWrite{port.PlaceHold{Item: unit2, Reason: in.Identity}}, Actions: []core.Action{check(in)}}
	}
	settle := func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Row: row, Flow: []core.FlowWrite{stepWrite(o)}}, true
	}
	if err := errors.Join(r.rules.Units.Add(testInput, flow.UnitInReview, core.WhereOwn, row, register), r.rules.UnitNext.Add(flow.UnitImplementing, 1, row, settle)); err != nil {
		t.Fatalf("adding rules: %v", err)
	}
	first := r.start(t)
	failed.wait(t, "the failure of input 2")
	if err := first.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	mu.Lock()
	restart := len(wholeAt)
	mu.Unlock()
	r.start(t)
	r.await(t, "the rest of the inputs", func() bool { return r.own(t, project) == 3 })
	var holds []port.LedgerWrite
	var actions []core.Action
	for _, in := range []core.Input{pauseControl(1), pauseControl(2), pauseControl(3)} {
		holds = append(holds, port.PlaceHold{Item: unit2, Reason: in.Identity})
		actions = append(actions, check(in))
	}
	if got := r.writes.Writes(); !reflect.DeepEqual(got, holds) {
		t.Errorf("ledger writes %v, want one per input %v", got, holds)
	}
	if got := r.actions.Actions(); !slices.EqualFunc(got, actions, func(a, b core.Action) bool { return a.Key == b.Key }) {
		t.Errorf("actions %+v, want one per input", got)
	}
	if got := r.records.Writes(); !reflect.DeepEqual(got, []linetest.Write{stepOf(unitRef)}) {
		t.Errorf("records %+v, want the first start-up pass's only", got)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{pauseControl(1).Identity, pauseControl(2).Identity, pauseControl(2).Identity, pauseControl(3).Identity}
	if !slices.Equal(routed, want) {
		t.Errorf("handled %v, want %v", routed, want)
	}
	if after := wholeAt[restart:]; len(after) == 0 || after[0] != 2 {
		t.Errorf("the restarted lines' whole-project loads came after %v routings, want the first after 2, before input 2 is routed again", after)
	}
}

// TestLineErrorsCarryClassOnly checks that neither the errors the lines
// return to their loops nor their log records carry the text of a failing
// seam's error, from the start-up pass or from an input.
func TestLineErrorsCarryClassOnly(t *testing.T) {
	const secret = "/var/lib/deepflow/tenant-one/flow.db"
	leak := fmt.Errorf("open %s: %w", secret, errInjected)
	r := newLinesRig(t)
	r.addPolicy(t, project)
	r.addInputs(t, pauseControl(1))
	settled, tries := newCounter(), newCounter()
	var once sync.Once
	r.loader.Func = func(_ context.Context, _ *gorm.DB, p ids.ProjectID, scope core.Scope, now time.Time) (*core.Snapshot, error) {
		var err error
		if scope.Whole {
			once.Do(func() { settled.hit(); err = leak })
		}
		return coretest.NewSnapshot(p, now), err
	}
	r.router.Func = func(context.Context, *gorm.DB, core.Input) ([]core.Route, error) {
		tries.hit()
		return nil, leak
	}
	l := r.start(t)
	settled.wait(t, "the failed start-up pass")
	l.Wake(r.ctx, project)
	for range 2 {
		tries.wait(t, "a try of the input")
		l.Wake(r.ctx, project)
	}
	r.awaitLog(t, `"msg":"flow line deferred an input"`)
	logs := r.logs.String()
	if strings.Contains(logs, secret) {
		t.Errorf("log records carry the error's text:\n%s", logs)
	}
	for _, want := range []string{"flow line: the start-up pass failed: failed", "flow line: handling an input failed: failed", `"class":"failed"`} {
		if !strings.Contains(logs, want) {
			t.Errorf("log records lack %q:\n%s", want, logs)
		}
	}
	if st := r.stalls(t, true); len(st) != 1 || strings.Contains(st[0].Detail, secret) {
		t.Errorf("stalls %+v, want one without the error's text", st)
	}
}

// TestStartLogsToGivenContext checks that the lines log through the logger
// of Start's context with the tenant bound: a run that handles two inputs
// leaves one record with the project, the count and its times.
func TestStartLogsToGivenContext(t *testing.T) {
	r := newLinesRig(t)
	r.addPolicy(t, project)
	r.addInputs(t, pauseControl(1), pauseControl(2))
	r.start(t)
	r.awaitLog(t, `"msg":"flow line handled inputs"`)
	var rec struct {
		Tenant  string        `json:"tenant_id"`
		Project ids.ProjectID `json:"project"`
		Count   int           `json:"count"`
		Elapsed *int64        `json:"elapsed"`
		Held    *int64        `json:"held"`
	}
	for l := range strings.Lines(r.logs.String()) {
		if strings.Contains(l, `"msg":"flow line handled inputs"`) {
			if err := json.Unmarshal([]byte(l), &rec); err != nil {
				t.Fatalf("record %s: %v", l, err)
			}
		}
	}
	if rec.Tenant != string(tenantOne) || rec.Project != project || rec.Count != 2 || rec.Elapsed == nil || rec.Held == nil {
		t.Errorf("record %+v, want tenant-one, the project, count 2 and the times", rec)
	}
}

// TestStopEndsLines checks that Stop cancels a run in progress and ends the
// lines and the goroutines that wait for lower changes, after which the
// lines are quiescent and a wake starts nothing.
func TestStopEndsLines(t *testing.T) {
	r := newLinesRig(t)
	r.addPolicy(t, project)
	r.addInputs(t, pauseControl(1))
	seq, waiting, entered := changeseq.New(), atomic.Int64{}, newCounter()
	r.ledger.ChangeSeqFunc = seq.ChangeSeq
	r.ledger.WaitChangeFunc = func(ctx context.Context, seen uint64) (uint64, error) {
		waiting.Add(1)
		defer waiting.Add(-1)
		entered.hit()
		return seq.WaitChange(ctx, seen)
	}
	blocked := newCounter()
	r.prep.Func = func(ctx context.Context, in core.Input) (core.Input, error) {
		blocked.hit()
		<-ctx.Done()
		return in, ctx.Err()
	}
	l := r.start(t)
	blocked.wait(t, "a run in progress")
	entered.wait(t, "a wait for ledger changes")
	if err := l.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if n := waiting.Load(); n != 0 || !l.Quiescent() {
		t.Errorf("after Stop: %d waits for ledger changes, quiescent %v; want none and true", n, l.Quiescent())
	}
	l.Wake(r.ctx, project2)
	if got := l.Names(); slices.Contains(got, lineName(tenantOne, string(project2))) {
		t.Errorf("lines after a wake after Stop %v", got)
	}
	if p := r.own(t, project); p != 0 {
		t.Errorf("own position %d after Stop, want 0", p)
	}
}
