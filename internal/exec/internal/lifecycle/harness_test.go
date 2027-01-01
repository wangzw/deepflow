package lifecycle

import (
	"context"
	"slices"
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

// callLog records the calls of a stub in order.
type callLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *callLog) add(c string) {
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
type harness struct {
	t        *testing.T
	svc      *Service
	cfg      Config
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
	h.sandbox = sandboxfake.New(sandboxfake.WithClock(h.clock.Now))
	h.cfg = Config{
		Sandboxes:  h.sandbox,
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

// spy puts a spySandboxes over the harness's double under a new service and returns it.
func (h *harness) spy() *spySandboxes {
	h.t.Helper()
	sp := &spySandboxes{Fake: h.sandbox}
	h.cfg.Sandboxes = sp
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
