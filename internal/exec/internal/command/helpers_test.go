package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
	"github.com/wangzw/deepflow/internal/exec/output"
)

// recordingSandboxes is the sandbox double with every Run spec kept, Env included, Run held back
// while a gate is set, a Run interrupted after the command is recorded while cut is set, every
// Commands call counted and failing with lookupErr while it is set (those failures counted too), else
// as unreachable while lookupDown is set, every Output call kept with its outcome and held back while
// outputGate is set, and the answers of Command changed per command.
type recordingSandboxes struct {
	*sandboxfake.Fake

	mu             sync.Mutex
	specs          []sandbox.CommandSpec
	gate           chan struct{}
	outputGate     chan struct{}
	cut            error
	lookups        int
	lookupFailures int
	lookupDown     bool
	lookupErr      error
	outputs        []outputCall
	answers        map[string]func(*sandbox.Command)
}

func (r *recordingSandboxes) Command(ctx context.Context, id string) (sandbox.Command, error) {
	cmd, err := r.Fake.Command(ctx, id)
	r.mu.Lock()
	change := r.answers[id]
	r.mu.Unlock()
	if err == nil && change != nil {
		change(&cmd)
	}
	return cmd, err
}

// answer makes every later answer of Command about the command go through change.
func (r *recordingSandboxes) answer(id string, change func(*sandbox.Command)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.answers == nil {
		r.answers = map[string]func(*sandbox.Command){}
	}
	r.answers[id] = change
}

// outputCall is one Output call and whether it opened a reader.
type outputCall struct {
	command string
	query   sandbox.OutputQuery
	opened  bool
}

func (r *recordingSandboxes) Output(ctx context.Context, id string, q sandbox.OutputQuery) (sandbox.OutputReader, error) {
	r.mu.Lock()
	gate := r.outputGate
	r.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	rd, err := r.Fake.Output(ctx, id, q)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outputs = append(r.outputs, outputCall{command: id, query: q, opened: err == nil})
	return rd, err
}

// holdOutput makes Output wait until the returned channel is closed.
func (r *recordingSandboxes) holdOutput() chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outputGate = make(chan struct{})
	return r.outputGate
}

// outputCalls returns the Output calls made for the backend command.
func (r *recordingSandboxes) outputCalls(command string) []outputCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []outputCall
	for _, c := range r.outputs {
		if c.command == command {
			out = append(out, c)
		}
	}
	return out
}

func (r *recordingSandboxes) Commands(ctx context.Context, id string, q sandbox.CommandQuery) ([]sandbox.Command, error) {
	r.mu.Lock()
	r.lookups++
	down, fail := r.lookupDown, r.lookupErr
	if fail != nil {
		r.lookupFailures++
	}
	r.mu.Unlock()
	if fail != nil {
		return nil, fail
	}
	if down {
		return nil, fmt.Errorf("recordingSandboxes: listing commands: %w", sandbox.ErrRuntimeUnavailable)
	}
	return r.Fake.Commands(ctx, id, q)
}

// failLookups makes every later Commands call fail with err, whatever setLookupDown says; nil lets
// them through again.
func (r *recordingSandboxes) failLookups(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lookupErr = err
}

// setLookupDown makes every later Commands call fail as unreachable, or lets it through again.
func (r *recordingSandboxes) setLookupDown(down bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lookupDown = down
}

func (r *recordingSandboxes) lookupCalls() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lookups
}

// failedLookups returns the number of Commands calls that failed with the error of failLookups.
func (r *recordingSandboxes) failedLookups() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.lookupFailures
}

func (r *recordingSandboxes) Run(ctx context.Context, id string, spec sandbox.CommandSpec) (sandbox.Command, error) {
	r.mu.Lock()
	kept := spec
	kept.Argv = slices.Clone(spec.Argv)
	kept.Env = maps.Clone(spec.Env)
	r.specs = append(r.specs, kept)
	gate, cut := r.gate, r.cut
	r.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return sandbox.Command{}, ctx.Err()
		}
	}
	cmd, err := r.Fake.Run(ctx, id, spec)
	if err == nil && cut != nil {
		return cmd, cut
	}
	return cmd, err
}

// cutWith makes every later Run return the recorded command together with err.
func (r *recordingSandboxes) cutWith(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.cut = err
}

// hold makes Run wait until the returned channel is closed.
func (r *recordingSandboxes) hold() chan struct{} {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.gate = make(chan struct{})
	return r.gate
}

func (r *recordingSandboxes) runs() []sandbox.CommandSpec {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.specs)
}

// stubDelivery gives a fixed launch environment; per origin it can refuse named credentials, fail,
// or hold the call back until a gate is closed.
type stubDelivery struct {
	mu       sync.Mutex
	env      map[string]string
	refused  map[exec.OriginID][]exec.MissingCredential
	failing  map[exec.OriginID]error
	gates    map[exec.OriginID]chan struct{}
	launches []port.Launch
}

var _ port.Delivery = (*stubDelivery)(nil)

func (d *stubDelivery) Prepare(context.Context, ids.SandboxID) (port.Prepared, error) {
	return port.Prepared{}, nil
}

func (d *stubDelivery) Deliver(context.Context, ids.SandboxID, string, port.DeliverKind) (port.SignerCommand, error) {
	return port.SignerCommand{}, nil
}

func (d *stubDelivery) Forget(context.Context, string) error { return nil }

func (d *stubDelivery) Variables() (names, prefixes []string) { return nil, nil }

func (d *stubDelivery) LaunchEnv(ctx context.Context, l port.Launch) (map[string]string, error) {
	d.mu.Lock()
	l.Names = slices.Clone(l.Names)
	d.launches = append(d.launches, l)
	gate := d.gates[l.Origin]
	missing, refused := d.refused[l.Origin]
	err := d.failing[l.Origin]
	env := maps.Clone(d.env)
	d.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if refused {
		return nil, &exec.NotStartedError{Reason: exec.NotStartedCredentials, Missing: slices.Clone(missing)}
	}
	if err != nil {
		return nil, err
	}
	return env, nil
}

func (d *stubDelivery) setEnv(env map[string]string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.env = env
}

func (d *stubDelivery) refuse(origin exec.OriginID, missing ...exec.MissingCredential) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.refused[origin] = missing
}

func (d *stubDelivery) fail(origin exec.OriginID, err error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.failing[origin] = err
}

func (d *stubDelivery) hold(origin exec.OriginID) chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	g := make(chan struct{})
	d.gates[origin] = g
	return g
}

func (d *stubDelivery) calls() []port.Launch {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.launches)
}

// stubTools adds fixed variables to every command.
type stubTools struct {
	env map[string]string
}

var _ port.Tools = (*stubTools)(nil)

func (t *stubTools) Declare(*sandbox.Declaration) error    { return nil }
func (t *stubTools) Prepare(context.Context, string) error { return nil }
func (t *stubTools) Env() map[string]string                { return maps.Clone(t.env) }
func (t *stubTools) Variables() []string                   { return slices.Sorted(maps.Keys(t.env)) }

// stubSigner keeps the sandboxes it was asked about and answers err.
type stubSigner struct {
	mu    sync.Mutex
	err   error
	asked []ids.SandboxID
}

var _ port.Signer = (*stubSigner)(nil)

func (s *stubSigner) EnsureRunning(_ context.Context, sb ids.SandboxID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked = append(s.asked, sb)
	return s.err
}

// rig is a service over the doubles, with one running session sandbox in tenant "tenant-a".
type rig struct {
	t        *testing.T
	ctx      context.Context
	svc      *Service
	fake     *sandboxfake.Fake
	sb       *recordingSandboxes
	records  *recordsFake
	delivery *stubDelivery
	tools    *stubTools
	signer   *stubSigner
	sandbox  ids.SandboxID
	backend  string
	// outDir is the root of the output store.
	outDir string
	// opened records the streams whose writer the service has opened.
	opened *openedWriters
}

// openedWriters records the streams whose writer the service has opened.
type openedWriters struct {
	mu   sync.Mutex
	keys map[output.Key]bool
}

// install records every writer the service opens from now on.
func (o *openedWriters) install(svc *Service) {
	open := svc.openWriter
	svc.openWriter = func(k output.Key) (streamWriter, error) {
		w, err := open(k)
		if err == nil {
			o.mu.Lock()
			o.keys[k] = true
			o.mu.Unlock()
		}
		return w, err
	}
}

func (o *openedWriters) has(k output.Key) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.keys[k]
}

// newRig returns a rig; opts change the service's options before it is made.
func newRig(t *testing.T, opts ...func(*Options)) *rig {
	t.Helper()
	ctx := tenantCtx(t, "tenant-a")
	fake := sandboxfake.New()
	backend, err := fake.Create(ctx, sandbox.Declaration{Image: "img"})
	if err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	store, err := output.NewStore(outDir)
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{
		t:        t,
		ctx:      ctx,
		fake:     fake,
		sb:       &recordingSandboxes{Fake: fake},
		records:  newRecordsFake(),
		delivery: &stubDelivery{refused: map[exec.OriginID][]exec.MissingCredential{}, failing: map[exec.OriginID]error{}, gates: map[exec.OriginID]chan struct{}{}},
		tools:    &stubTools{},
		signer:   &stubSigner{},
		sandbox:  ids.New[ids.SandboxID](),
		backend:  backend.ID,
		outDir:   outDir,
	}
	r.records.SeedSandbox(ctx, Sandbox{
		ID: r.sandbox, Project: ids.New[ids.ProjectID](), Kind: exec.KindSession, State: SandboxRunning, BackendID: backend.ID,
	})
	o := Options{
		Sandboxes:     r.sb,
		Pinger:        r.sb,
		Records:       r.records,
		Output:        store,
		Delivery:      r.delivery,
		Tools:         r.tools,
		Signer:        r.signer,
		RetryInterval: time.Millisecond,
	}
	for _, opt := range opts {
		opt(&o)
	}
	r.svc, err = New(o)
	if err != nil {
		t.Fatal(err)
	}
	r.opened = &openedWriters{keys: map[output.Key]bool{}}
	r.opened.install(r.svc)
	t.Cleanup(func() {
		if err := r.svc.Close(); err != nil {
			t.Error(err)
		}
	})
	return r
}

// req is a start request in the rig's sandbox.
func (r *rig) req(key string) exec.StartRequest {
	return exec.StartRequest{
		Sandbox: exec.ByID(r.sandbox),
		Key:     ids.IdempotencyKey(key),
		Origin:  "origin",
		Argv:    []string{"make", "check"},
		Dir:     "/work",
	}
}

// interrupted records req as a start request the service stopped during leaves it: starting, with the
// rig's backend sandbox and no backend command id, created at createdAt.
func (r *rig) interrupted(req exec.StartRequest, createdAt time.Time) Record {
	r.t.Helper()
	rec, created, err := r.records.InsertCommand(r.ctx, Record{
		ID: ids.New[ids.CommandID](), Key: req.Key, Sandbox: r.sandbox, Origin: req.Origin, Argv: req.Argv,
		Dir: req.Dir, Env: req.Env, Credentials: req.Credentials, KeepStdin: req.KeepStdin, Timeout: req.Timeout,
		MainClone: req.MainClone, State: exec.CommandStarting, CreatedAt: createdAt, BackendSandboxID: r.backend,
	})
	if err != nil || !created {
		r.t.Fatalf("InsertCommand %s: created %v, err %v", req.Key, created, err)
	}
	return rec
}

func (r *rig) start(req exec.StartRequest) exec.StartResult {
	r.t.Helper()
	res, err := r.svc.Start(r.ctx, req)
	if err != nil {
		r.t.Fatalf("Start %s: %v", req.Key, err)
	}
	return res
}

func (r *rig) record(id ids.CommandID) Record {
	r.t.Helper()
	rec, err := r.records.Command(r.ctx, id)
	if err != nil {
		r.t.Fatalf("record %s: %v", id, err)
	}
	return rec
}

// gone checks that the command has no record.
func (r *rig) gone(id ids.CommandID) {
	r.t.Helper()
	if _, err := r.records.Command(r.ctx, id); !errors.Is(err, exec.ErrNoSuchCommand) {
		r.t.Fatalf("record %s: want ErrNoSuchCommand, got %v", id, err)
	}
}

// listed returns the records of the rig's sandbox.
func (r *rig) listed() []Record {
	r.t.Helper()
	recs, err := r.records.ListCommands(r.ctx, r.sandbox, exec.CommandQuery{})
	if err != nil {
		r.t.Fatal(err)
	}
	return recs
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting until %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// await waits for a signal on ch, failing the test after the time eventually allows.
func await(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting until %s", what)
	}
}

// followWaits makes every following Next of the service signal the returned channel as it starts to
// wait. Call it before the Next it is for starts.
func (r *rig) followWaits() <-chan struct{} {
	ch := make(chan struct{}, 1)
	r.svc.followWait = func() {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	return ch
}

func wantNotStarted(t *testing.T, err error, reason exec.NotStartedReason) *exec.NotStartedError {
	t.Helper()
	var ns *exec.NotStartedError
	if !errors.As(err, &ns) || ns.Reason != reason {
		t.Fatalf("want *exec.NotStartedError with %s, got %v", reason, err)
	}
	return ns
}
