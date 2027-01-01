package lifecycle

import (
	"context"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// trace records in order the calls the service makes to the stubs and the sandbox double and the
// writes of the records fake, and collects the calls made inside a records transaction.
type trace struct {
	mu    sync.Mutex
	calls []string
	inTx  []string
}

// add records a call of a stub or the double.
func (tr *trace) add(c string) {
	if tr == nil {
		return
	}
	in := inTransaction()
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.calls = append(tr.calls, c)
	if in {
		tr.inTx = append(tr.inTx, c)
	}
}

// note records a write of the records fake, which runs inside its transaction.
func (tr *trace) note(c string) {
	if tr == nil {
		return
	}
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.calls = append(tr.calls, c)
}

// mark returns the position of the next call, for since.
func (tr *trace) mark() int {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return len(tr.calls)
}

// since returns the calls from position i on.
func (tr *trace) since(i int) []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.calls[i:])
}

func (tr *trace) insideTx() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.inTx)
}

// inTransaction reports whether the calling goroutine runs inside a transaction of the records fake.
func inTransaction() bool {
	pc := make([]uintptr, 128)
	frames := runtime.CallersFrames(pc[:runtime.Callers(2, pc)])
	for {
		f, more := frames.Next()
		if strings.HasSuffix(f.Function, ".(*recordsFake).run") {
			return true
		}
		if !more {
			return false
		}
	}
}

// callLog records the calls of a stub in order, and in the harness's trace when it has one.
type callLog struct {
	mu    sync.Mutex
	calls []string
	trace *trace
}

func (l *callLog) add(c string) {
	l.trace.add(c)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, c)
}

func (l *callLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.calls...)
}

type pathsStub struct {
	callLog
	err error
}

func (s *pathsStub) CheckMounts(_ context.Context, _ []exec.Mount) error {
	s.add("CheckMounts")
	return s.err
}

type deliveryStub struct {
	callLog
	prepared     port.Prepared
	prepareErr   error
	signer       port.SignerCommand
	deliverErr   error
	forgetErr    error
	launchEnv    map[string]string
	launchEnvErr error
}

func (s *deliveryStub) Prepare(_ context.Context, _ ids.SandboxID) (port.Prepared, error) {
	s.add("Prepare")
	return s.prepared, s.prepareErr
}

func (s *deliveryStub) Deliver(_ context.Context, _ ids.SandboxID, backendID string, kind port.DeliverKind) (port.SignerCommand, error) {
	s.add("Deliver " + backendID + " " + string(kind))
	return s.signer, s.deliverErr
}

func (s *deliveryStub) Forget(_ context.Context, backendID string) error {
	s.add("Forget " + backendID)
	return s.forgetErr
}

func (s *deliveryStub) LaunchEnv(_ context.Context, _ port.Launch) (map[string]string, error) {
	s.add("LaunchEnv")
	return s.launchEnv, s.launchEnvErr
}

func (s *deliveryStub) Variables() ([]string, []string) { return nil, nil }

type toolsStub struct {
	callLog
	declare    func(d *sandbox.Declaration)
	declareErr error
	prepareErr error
}

func (s *toolsStub) Declare(d *sandbox.Declaration) error {
	s.add("Declare")
	if s.declare != nil {
		s.declare(d)
	}
	return s.declareErr
}

func (s *toolsStub) Prepare(_ context.Context, backendID string) error {
	s.add("ToolsPrepare " + backendID)
	return s.prepareErr
}

func (s *toolsStub) Env() map[string]string { return nil }
func (s *toolsStub) Variables() []string    { return nil }

type externalStub struct {
	callLog
	projects map[ids.ProjectID]port.Project
}

func (s *externalStub) Project(_ context.Context, id ids.ProjectID) (port.Project, error) {
	s.add("Project " + string(id))
	p, ok := s.projects[id]
	if !ok {
		return port.Project{}, exec.ErrNoSuchProject
	}
	return p, nil
}

func (s *externalStub) Platforms(context.Context) ([]port.Platform, error) { return nil, nil }

const (
	testProjectsRoot = "/srv/projects"
	testProgramDir   = "/srv/programs"
)

// harness is a Service over the sandbox double, the records fake and the stubs, with a manual clock.
// A test using it fails when the service calls a stub or the double inside a records transaction.
type harness struct {
	t        *testing.T
	svc      *Service
	cfg      Config
	trace    *trace
	sandbox  *sandboxfake.Fake
	records  *recordsFake
	clock    *clocktest.Manual
	paths    *pathsStub
	delivery *deliveryStub
	tools    *toolsStub
	external *externalStub
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	h := &harness{
		t:        t,
		clock:    clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)),
		records:  newRecordsFake(),
		paths:    &pathsStub{},
		delivery: &deliveryStub{},
		tools:    &toolsStub{},
		external: &externalStub{projects: map[ids.ProjectID]port.Project{}},
	}
	h.trace = &trace{}
	h.records.trace = h.trace
	h.paths.trace = h.trace
	h.delivery.trace = h.trace
	h.tools.trace = h.trace
	h.external.trace = h.trace
	h.sandbox = sandboxfake.New(sandboxfake.WithClock(h.clock.Now))
	h.cfg = Config{
		Sandboxes:  &tracedSandboxes{Sandboxes: h.sandbox, trace: h.trace},
		Pinger:     &tracedPinger{Pinger: h.sandbox, trace: h.trace},
		Records:    h.records,
		Paths:      h.paths,
		Delivery:   h.delivery,
		Tools:      h.tools,
		External:   h.external,
		Clock:      h.clock,
		UID:        1000,
		GID:        1000,
		ProgramDir: testProgramDir,
		MountSources: []exec.MountSource{
			{Name: "projects", Root: testProjectsRoot, Projects: true},
			{Name: "programs", Root: testProgramDir},
		},
	}
	svc, err := New(h.cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	h.svc = svc
	t.Cleanup(func() {
		if calls := h.trace.insideTx(); len(calls) > 0 {
			t.Errorf("calls inside a records transaction: %q", calls)
		}
	})
	return h
}

// enter returns a context carrying the named tenant.
func (h *harness) enter(name string) context.Context {
	h.t.Helper()
	return tenanttest.Enter(h.t, context.Background(), tenant.ID(name))
}

// ctx returns a context carrying the tenant "tenant-a".
func (h *harness) ctx() context.Context { return h.enter("tenant-a") }

// restart replaces the service with a new one over the same double, records and stubs, as after a
// restart of the process.
func (h *harness) restart() {
	h.t.Helper()
	svc, err := New(h.cfg)
	if err != nil {
		h.t.Fatalf("New: %v", err)
	}
	h.svc = svc
}

// spySandboxes wraps the double: it records the specs Run receives and, while holdCancel is set,
// answers Cancel without ending the command.
type spySandboxes struct {
	*sandboxfake.Fake
	mu         sync.Mutex
	specs      []sandbox.CommandSpec
	cancelled  []string
	holdCancel bool
}

func (s *spySandboxes) Run(ctx context.Context, id string, spec sandbox.CommandSpec) (sandbox.Command, error) {
	s.mu.Lock()
	s.specs = append(s.specs, spec)
	s.mu.Unlock()
	return s.Fake.Run(ctx, id, spec)
}

func (s *spySandboxes) Cancel(ctx context.Context, id string) error {
	s.mu.Lock()
	s.cancelled = append(s.cancelled, id)
	hold := s.holdCancel
	s.mu.Unlock()
	if hold {
		return nil
	}
	return s.Fake.Cancel(ctx, id)
}

func (s *spySandboxes) seen() ([]sandbox.CommandSpec, []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.specs), slices.Clone(s.cancelled)
}

// tracedSandboxes records the service's calls of the sandbox module's lifecycle and command
// methods in the trace.
type tracedSandboxes struct {
	sandbox.Sandboxes
	trace *trace
}

func (s *tracedSandboxes) Create(ctx context.Context, d sandbox.Declaration) (sandbox.Sandbox, error) {
	s.trace.add("sandbox.Create " + d.IdempotencyKey)
	return s.Sandboxes.Create(ctx, d)
}

func (s *tracedSandboxes) Get(ctx context.Context, id string) (sandbox.Sandbox, error) {
	s.trace.add("sandbox.Get " + id)
	return s.Sandboxes.Get(ctx, id)
}

func (s *tracedSandboxes) List(ctx context.Context, q sandbox.ListQuery) ([]sandbox.Sandbox, error) {
	s.trace.add("sandbox.List")
	return s.Sandboxes.List(ctx, q)
}

func (s *tracedSandboxes) Suspend(ctx context.Context, id string, opts sandbox.SuspendOptions) error {
	if opts.Force {
		s.trace.add("sandbox.Suspend " + id + " force")
	} else {
		s.trace.add("sandbox.Suspend " + id)
	}
	return s.Sandboxes.Suspend(ctx, id, opts)
}

func (s *tracedSandboxes) Resume(ctx context.Context, id string) error {
	s.trace.add("sandbox.Resume " + id)
	return s.Sandboxes.Resume(ctx, id)
}

func (s *tracedSandboxes) Destroy(ctx context.Context, id string) error {
	s.trace.add("sandbox.Destroy " + id)
	return s.Sandboxes.Destroy(ctx, id)
}

func (s *tracedSandboxes) Run(ctx context.Context, id string, spec sandbox.CommandSpec) (sandbox.Command, error) {
	s.trace.add("sandbox.Run " + spec.IdempotencyKey)
	return s.Sandboxes.Run(ctx, id, spec)
}

func (s *tracedSandboxes) Command(ctx context.Context, id string) (sandbox.Command, error) {
	s.trace.add("sandbox.Command " + id)
	return s.Sandboxes.Command(ctx, id)
}

func (s *tracedSandboxes) Commands(ctx context.Context, id string, q sandbox.CommandQuery) ([]sandbox.Command, error) {
	s.trace.add("sandbox.Commands " + id)
	return s.Sandboxes.Commands(ctx, id, q)
}

func (s *tracedSandboxes) Cancel(ctx context.Context, id string) error {
	s.trace.add("sandbox.Cancel " + id)
	return s.Sandboxes.Cancel(ctx, id)
}

// tracedPinger records the service's probes of the backend in the trace.
type tracedPinger struct {
	sandbox.Pinger
	trace *trace
}

func (p *tracedPinger) Ping(ctx context.Context) error {
	p.trace.add("sandbox.Ping")
	return p.Pinger.Ping(ctx)
}

// spy puts a spySandboxes over the harness's double under a new service and returns it.
func (h *harness) spy() *spySandboxes {
	h.t.Helper()
	sp := &spySandboxes{Fake: h.sandbox}
	h.cfg.Sandboxes = &tracedSandboxes{Sandboxes: sp, trace: h.trace}
	h.restart()
	return sp
}

// seedRunning records a sandbox running in a new backend sandbox of the double and returns its
// record.
func (h *harness) seedRunning(ctx context.Context) SandboxRecord {
	h.t.Helper()
	rec := mustCreateRecord(h.t, h.records, ctx, newRecord(string(ids.New[ids.SandboxID]())))
	h.addBackend(ctx, rec.ID, 1)
	h.transition(ctx, rec.ID, StateCreating, StateRunning)
	return getRecord(h.t, h.records, ctx, rec.ID)
}

// addBackend creates the sandbox's backend sandbox number seq in the double and makes it current.
func (h *harness) addBackend(ctx context.Context, id ids.SandboxID, seq int) string {
	h.t.Helper()
	sb, err := h.sandbox.Create(ctx, sandbox.Declaration{IdempotencyKey: backendKey(id, seq), Image: "img"})
	if err != nil {
		h.t.Fatalf("backend Create: %v", err)
	}
	if err := update(h.t, h.records, ctx, func(tx RecordTx) error {
		return tx.SetBackend(id, sb.ID, h.clock.Now().UTC())
	}); err != nil {
		h.t.Fatalf("SetBackend: %v", err)
	}
	return sb.ID
}

// transition moves the record from one state to another at the clock's time.
func (h *harness) transition(ctx context.Context, id ids.SandboxID, from, to RecordState) {
	h.t.Helper()
	if err := update(h.t, h.records, ctx, func(tx RecordTx) error {
		if from == StateRunning && to == StateSuspending {
			return tx.BeginSuspend(id)
		}
		return tx.TransitionSandbox(id, []RecordState{from}, to, h.clock.Now().UTC())
	}); err != nil {
		h.t.Fatalf("%s -> %s: %v", from, to, err)
	}
}

// suspendAll leaves the sandbox as a finished suspend does: its signing helper cancelled, its backend
// sandbox suspended and its record suspended at the clock's time.
func (h *harness) suspendAll(ctx context.Context, id ids.SandboxID) SandboxRecord {
	h.t.Helper()
	rec := getRecord(h.t, h.records, ctx, id)
	if rec.SignerCommandID != "" {
		if err := h.sandbox.Cancel(ctx, rec.SignerCommandID); err != nil {
			h.t.Fatalf("Cancel: %v", err)
		}
	}
	if err := h.sandbox.Suspend(ctx, rec.BackendID, sandbox.SuspendOptions{}); err != nil {
		h.t.Fatalf("Suspend: %v", err)
	}
	h.transition(ctx, id, StateRunning, StateSuspended)
	return getRecord(h.t, h.records, ctx, id)
}

// commandsOf returns the double's commands of a backend sandbox.
func (h *harness) commandsOf(ctx context.Context, backendID string) []sandbox.Command {
	h.t.Helper()
	cs, err := h.sandbox.Commands(ctx, backendID, sandbox.CommandQuery{})
	if err != nil {
		h.t.Fatalf("Commands: %v", err)
	}
	return cs
}

// turnRefs returns how many operations hold or wait for the sandbox's turn.
func (h *harness) turnRefs(id ids.SandboxID) int {
	tt := &h.svc.turns
	tt.mu.Lock()
	defer tt.mu.Unlock()
	if e := tt.m[id]; e != nil {
		return e.refs
	}
	return 0
}

// waitFor fails the test when cond does not hold within five seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
