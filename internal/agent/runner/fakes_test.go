package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// testWait bounds every wait of the fakes, so a broken runner fails the test
// instead of hanging it; passing tests never reach it.
const testWait = 5 * time.Second

// testTenant is the tenant every rig runs in.
const testTenant tenant.ID = "tenant-test"

// call is one recorded call of a fake; Args holds the arguments except ctx
// and tx.
type call struct {
	Method string
	Tenant tenant.ID
	Args   []any
}

// recorder is the call log, error script and change notification every fake
// shares. Its methods other than record and changed take mu themselves.
type recorder struct {
	mu    sync.Mutex
	wake  chan struct{}
	calls []call
	errs  map[string][]error
}

func (f *recorder) init() {
	f.wake = make(chan struct{})
	f.errs = map[string][]error{}
}

// record logs a call and returns the error scripted for it; mu is held.
func (f *recorder) record(ctx context.Context, method string, args ...any) error {
	t, _ := tenant.FromContext(ctx)
	f.calls = append(f.calls, call{method, t, args})
	f.changed()
	if q := f.errs[method]; len(q) > 0 {
		f.errs[method] = q[1:]
		return q[0]
	}
	return nil
}

// changed wakes every waiter; mu is held.
func (f *recorder) changed() {
	close(f.wake)
	f.wake = make(chan struct{})
}

// fail makes the next calls of method return errs, one each.
func (f *recorder) fail(method string, errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs[method] = append(f.errs[method], errs...)
}

func (f *recorder) callsOf(method string) []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []call
	for _, c := range f.calls {
		if c.Method == method {
			out = append(out, c)
		}
	}
	return out
}

func (f *recorder) methods() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.calls))
	for i, c := range f.calls {
		out[i] = c.Method
	}
	return out
}

// await blocks until cond, evaluated with mu held, is true.
func (f *recorder) await(t *testing.T, what string, cond func() bool) {
	t.Helper()
	timer := time.NewTimer(testWait)
	defer timer.Stop()
	for {
		f.mu.Lock()
		ok, wake := cond(), f.wake
		f.mu.Unlock()
		if ok {
			return
		}
		select {
		case <-wake:
		case <-timer.C:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// fakeRequireTenant is the store's and the credential module's refusal of a
// context without a tenant.
func fakeRequireTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

// Sandbox states of the exec fake.
const (
	sandboxRunning   = "running"
	sandboxSuspended = "suspended"
	sandboxDestroyed = "destroyed"
)

type sandboxResult struct {
	id  ids.SandboxID
	err error
}

type startResult struct {
	start port.CommandStart
	err   error
}

type inputResult struct {
	result port.InputResult
	err    error
}

// inputCall is one WriteInput or CloseInput call in order; Data is nil for a
// close.
type inputCall struct {
	Data   []byte
	Result port.InputResult
}

type execCommand struct {
	spec     port.CommandSpec
	status   port.CommandStatus
	output   map[agent.OutputStream][]agent.OutputItem
	readErrs map[agent.OutputStream][]error
	writes   []inputResult
	closes   []inputResult
	stdin    []inputCall
	closed   bool
}

// execFake is an in-memory port.Exec. Errors scripted with fail end a call
// before it acts; CreateSandbox, StartCommand, WriteInput and CloseInput
// also take scripted results, and the default is success. Readers from
// OpenOutput block until output is appended, the command ends or ctx ends.
type execFake struct {
	recorder
	declaredNames, declaredPrefixes []string
	missing                         map[string]bool
	sandboxes                       map[ids.IdempotencyKey]ids.SandboxID
	sandboxState                    map[ids.SandboxID]string
	createScript                    []sandboxResult
	startScript                     []startResult
	commandKeys                     map[ids.IdempotencyKey]ids.CommandID
	commands                        map[ids.CommandID]*execCommand
	files                           map[port.FileRef][]byte
	openReaders                     int
}

var _ port.Exec = (*execFake)(nil)

func newExecFake() *execFake {
	f := &execFake{
		missing:      map[string]bool{},
		sandboxes:    map[ids.IdempotencyKey]ids.SandboxID{},
		sandboxState: map[ids.SandboxID]string{},
		commandKeys:  map[ids.IdempotencyKey]ids.CommandID{},
		commands:     map[ids.CommandID]*execCommand{},
		files:        map[port.FileRef][]byte{},
	}
	f.init()
	return f
}

func (f *execFake) DeclareEnv(ctx context.Context, names, prefixes []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "DeclareEnv", slices.Clone(names), slices.Clone(prefixes)); err != nil {
		return err
	}
	f.declaredNames, f.declaredPrefixes = slices.Clone(names), slices.Clone(prefixes)
	return nil
}

func (f *execFake) CheckCredentials(ctx context.Context, names []string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "CheckCredentials", slices.Clone(names)); err != nil {
		return nil, err
	}
	var missing []string
	for _, n := range names {
		if f.missing[n] {
			missing = append(missing, n)
		}
	}
	return missing, nil
}

func (f *execFake) CreateSandbox(ctx context.Context, spec port.SandboxSpec) (ids.SandboxID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "CreateSandbox", spec); err != nil {
		return "", err
	}
	if len(f.createScript) > 0 {
		res := f.createScript[0]
		f.createScript = f.createScript[1:]
		if res.id != "" {
			f.sandboxes[spec.Key] = res.id
			f.sandboxState[res.id] = sandboxRunning
		}
		return res.id, res.err
	}
	id, ok := f.sandboxes[spec.Key]
	if !ok {
		id = ids.New[ids.SandboxID]()
		f.sandboxes[spec.Key] = id
		f.sandboxState[id] = sandboxRunning
	}
	return id, nil
}

// setSandbox moves a known sandbox to state; mu is held.
func (f *execFake) setSandbox(id ids.SandboxID, state string) error {
	if _, ok := f.sandboxState[id]; !ok {
		return port.ErrUnknownSandbox
	}
	f.sandboxState[id] = state
	return nil
}

func (f *execFake) ResumeSandbox(ctx context.Context, id ids.SandboxID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "ResumeSandbox", id); err != nil {
		return err
	}
	return f.setSandbox(id, sandboxRunning)
}

func (f *execFake) SuspendSandbox(ctx context.Context, id ids.SandboxID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "SuspendSandbox", id); err != nil {
		return err
	}
	return f.setSandbox(id, sandboxSuspended)
}

func (f *execFake) DestroySandbox(ctx context.Context, id ids.SandboxID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "DestroySandbox", id); err != nil {
		return err
	}
	return f.setSandbox(id, sandboxDestroyed)
}

// newCommand registers a running command; mu is held.
func (f *execFake) newCommand(id ids.CommandID, spec port.CommandSpec) {
	f.commands[id] = &execCommand{
		spec:     spec,
		status:   port.CommandStatus{State: port.CommandRunning, BackendReachable: true},
		output:   map[agent.OutputStream][]agent.OutputItem{},
		readErrs: map[agent.OutputStream][]error{},
	}
}

func (f *execFake) StartCommand(ctx context.Context, spec port.CommandSpec) (port.CommandStart, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "StartCommand", spec); err != nil {
		return port.CommandStart{}, err
	}
	if len(f.startScript) > 0 {
		res := f.startScript[0]
		f.startScript = f.startScript[1:]
		if id := res.start.ID; id != "" && f.commands[id] == nil {
			f.newCommand(id, spec)
			f.commandKeys[spec.Key] = id
		}
		return res.start, res.err
	}
	if id, ok := f.commandKeys[spec.Key]; ok {
		return port.CommandStart{ID: id}, nil
	}
	id := ids.New[ids.CommandID]()
	f.newCommand(id, spec)
	f.commandKeys[spec.Key] = id
	return port.CommandStart{ID: id}, nil
}

// command returns a known command; mu is held.
func (f *execFake) command(id ids.CommandID) (*execCommand, error) {
	c, ok := f.commands[id]
	if !ok {
		return nil, port.ErrUnknownCommand
	}
	return c, nil
}

func (f *execFake) Command(ctx context.Context, id ids.CommandID) (port.CommandStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "Command", id); err != nil {
		return port.CommandStatus{}, err
	}
	c, err := f.command(id)
	if err != nil {
		return port.CommandStatus{}, err
	}
	st := c.status
	if st.ExitCode != nil {
		code := *st.ExitCode
		st.ExitCode = &code
	}
	return st, nil
}

func (f *execFake) CommandActivity(ctx context.Context, _ *gorm.DB, cmds []ids.CommandID) (map[ids.CommandID]time.Time, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "CommandActivity", slices.Clone(cmds)); err != nil {
		return nil, err
	}
	out := map[ids.CommandID]time.Time{}
	for _, id := range cmds {
		if c := f.commands[id]; c != nil && !c.status.LastOutputAt.IsZero() {
			out[id] = c.status.LastOutputAt
		}
	}
	return out, nil
}

func (f *execFake) OpenOutput(ctx context.Context, id ids.CommandID, stream agent.OutputStream, from int64, follow bool) (port.OutputReader, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "OpenOutput", id, stream, from, follow); err != nil {
		return nil, err
	}
	if _, err := f.command(id); err != nil {
		return nil, err
	}
	f.openReaders++
	return &execReader{f: f, cmd: id, stream: stream, pos: from, follow: follow}, nil
}

func (f *execFake) WriteInput(ctx context.Context, id ids.CommandID, data []byte) (port.InputResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "WriteInput", id, string(data)); err != nil {
		return "", err
	}
	c, err := f.command(id)
	if err != nil {
		return "", err
	}
	res := inputResult{result: port.InputWritten}
	switch {
	case c.closed:
		res.result = port.InputNotWritten
	case len(c.writes) > 0:
		res, c.writes = c.writes[0], c.writes[1:]
	}
	c.stdin = append(c.stdin, inputCall{slices.Clone(data), res.result})
	return res.result, res.err
}

func (f *execFake) CloseInput(ctx context.Context, id ids.CommandID) (port.InputResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "CloseInput", id); err != nil {
		return "", err
	}
	c, err := f.command(id)
	if err != nil {
		return "", err
	}
	res := inputResult{result: port.InputWritten}
	if len(c.closes) > 0 {
		res, c.closes = c.closes[0], c.closes[1:]
	}
	if res.err == nil && res.result != port.InputNotWritten {
		c.closed = true
	}
	c.stdin = append(c.stdin, inputCall{nil, res.result})
	return res.result, res.err
}

func (f *execFake) Cancel(ctx context.Context, id ids.CommandID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "Cancel", id); err != nil {
		return err
	}
	_, err := f.command(id)
	return err
}

func (f *execFake) WriteFile(ctx context.Context, ref port.FileRef, data []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "WriteFile", ref); err != nil {
		return err
	}
	f.files[ref] = slices.Clone(data)
	return nil
}

func (f *execFake) ReadFile(ctx context.Context, ref port.FileRef) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "ReadFile", ref); err != nil {
		return nil, err
	}
	data, ok := f.files[ref]
	if !ok {
		return nil, port.ErrFileNotFound
	}
	return slices.Clone(data), nil
}

func (f *execFake) ListDir(ctx context.Context, ref port.FileRef) ([]port.DirEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "ListDir", ref); err != nil {
		return nil, err
	}
	prefix := ""
	if ref.Path != "" {
		prefix = ref.Path + "/"
	}
	found := map[string]port.DirEntry{}
	for fr, data := range f.files {
		rest, ok := strings.CutPrefix(fr.Path, prefix)
		if fr.Project != ref.Project || !ok {
			continue
		}
		name, _, dir := strings.Cut(rest, "/")
		e := port.DirEntry{Name: name, Dir: dir}
		if !dir {
			e.Size = int64(len(data))
		}
		found[name] = e
	}
	if len(found) == 0 {
		return nil, port.ErrFileNotFound
	}
	out := slices.Collect(maps.Values(found))
	slices.SortFunc(out, func(a, b port.DirEntry) int { return strings.Compare(a.Name, b.Name) })
	return out, nil
}

// execReader is a reader of the exec fake; one goroutine uses it.
type execReader struct {
	f      *execFake
	cmd    ids.CommandID
	stream agent.OutputStream
	pos    int64
	follow bool
	closed bool
}

func (r *execReader) Next(ctx context.Context) (agent.OutputItem, error) {
	f := r.f
	for {
		f.mu.Lock()
		c := f.commands[r.cmd]
		if q := c.readErrs[r.stream]; len(q) > 0 {
			c.readErrs[r.stream] = q[1:]
			f.mu.Unlock()
			return agent.OutputItem{}, q[0]
		}
		item, ok := fakeItemAt(c.output[r.stream], r.pos)
		ended, wake := c.status.State == port.CommandEnded, f.wake
		f.mu.Unlock()
		if ok {
			r.pos = fakeItemEnd(item)
			return item, nil
		}
		if ended || !r.follow {
			return agent.OutputItem{}, io.EOF
		}
		select {
		case <-ctx.Done():
			return agent.OutputItem{}, ctx.Err()
		case <-wake:
		}
	}
}

func (r *execReader) Close() error {
	r.f.mu.Lock()
	defer r.f.mu.Unlock()
	if !r.closed {
		r.closed = true
		r.f.openReaders--
		r.f.changed()
	}
	return nil
}

// fakeItemAt returns the part of items from pos on, up to the end of the item
// that holds pos.
func fakeItemAt(items []agent.OutputItem, pos int64) (agent.OutputItem, bool) {
	for _, it := range items {
		if it.Gap != nil {
			if pos >= it.Gap.From && pos < it.Gap.To {
				return agent.OutputItem{Offset: pos, Gap: &agent.Gap{From: pos, To: it.Gap.To}}, true
			}
			continue
		}
		if pos >= it.Offset && pos < fakeItemEnd(it) {
			return agent.OutputItem{Offset: pos, Data: slices.Clone(it.Data[pos-it.Offset:])}, true
		}
	}
	return agent.OutputItem{}, false
}

func fakeItemEnd(it agent.OutputItem) int64 {
	if it.Gap != nil {
		return it.Gap.To
	}
	return it.Offset + int64(len(it.Data))
}

// withCommand runs fn on a known command with mu held and wakes waiters.
func (f *execFake) withCommand(t *testing.T, id ids.CommandID, fn func(c *execCommand)) {
	t.Helper()
	f.mu.Lock()
	defer f.mu.Unlock()
	c, ok := f.commands[id]
	if !ok {
		t.Fatalf("exec fake: unknown command %s", id)
	}
	fn(c)
	f.changed()
}

// addCommand registers a running command that no StartCommand call made.
func (f *execFake) addCommand(id ids.CommandID, spec port.CommandSpec) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.newCommand(id, spec)
	f.changed()
}

func (f *execFake) appendOutput(t *testing.T, id ids.CommandID, stream agent.OutputStream, data string) {
	t.Helper()
	f.withCommand(t, id, func(c *execCommand) {
		c.output[stream] = append(c.output[stream], agent.OutputItem{Offset: fakeStreamEnd(c.output[stream]), Data: []byte(data)})
	})
}

func (f *execFake) appendGap(t *testing.T, id ids.CommandID, stream agent.OutputStream, size int64) {
	t.Helper()
	f.withCommand(t, id, func(c *execCommand) {
		from := fakeStreamEnd(c.output[stream])
		c.output[stream] = append(c.output[stream], agent.OutputItem{Offset: from, Gap: &agent.Gap{From: from, To: from + size}})
	})
}

func fakeStreamEnd(items []agent.OutputItem) int64 {
	if len(items) == 0 {
		return 0
	}
	return fakeItemEnd(items[len(items)-1])
}

// endCommand ends a command; readers return io.EOF once they read all of its
// output.
func (f *execFake) endCommand(t *testing.T, id ids.CommandID, reason port.EndReason, exitCode *int) {
	t.Helper()
	f.withCommand(t, id, func(c *execCommand) {
		c.status.State, c.status.EndReason, c.status.ExitCode = port.CommandEnded, reason, exitCode
	})
}

func (f *execFake) scriptWrites(t *testing.T, id ids.CommandID, results ...inputResult) {
	t.Helper()
	f.withCommand(t, id, func(c *execCommand) { c.writes = append(c.writes, results...) })
}

func (f *execFake) scriptCloses(t *testing.T, id ids.CommandID, results ...inputResult) {
	t.Helper()
	f.withCommand(t, id, func(c *execCommand) { c.closes = append(c.closes, results...) })
}

// failRead makes the next reads of the stream return errs, one each.
func (f *execFake) failRead(t *testing.T, id ids.CommandID, stream agent.OutputStream, errs ...error) {
	t.Helper()
	f.withCommand(t, id, func(c *execCommand) { c.readErrs[stream] = append(c.readErrs[stream], errs...) })
}

func (f *execFake) stdinOf(t *testing.T, id ids.CommandID) []inputCall {
	t.Helper()
	var out []inputCall
	f.withCommand(t, id, func(c *execCommand) { out = slices.Clone(c.stdin) })
	return out
}

func (f *execFake) scriptCreate(results ...sandboxResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.createScript = append(f.createScript, results...)
}

func (f *execFake) scriptStart(results ...startResult) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.startScript = append(f.startScript, results...)
}

// setMissing makes CheckCredentials report names as having no value.
func (f *execFake) setMissing(names ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range names {
		f.missing[n] = true
	}
}

func (f *execFake) sandboxStateOf(id ids.SandboxID) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.sandboxState[id]
}

func (f *execFake) file(ref port.FileRef) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.files[ref]
	return slices.Clone(data), ok
}

func (f *execFake) putFile(ref port.FileRef, data []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.files[ref] = slices.Clone(data)
	f.changed()
}

func (f *execFake) declared() (names, prefixes []string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.declaredNames), slices.Clone(f.declaredPrefixes)
}

func (f *execFake) readersOpen() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.openReaders
}

// credFake is an in-memory credential.Credentials holding each tenant's
// credentials; Create, List and Delete work, the rest are unsupported.
type credFake struct {
	recorder
	creds  map[tenant.ID]map[string]credential.Credential
	fields map[string]map[string][]byte
	inUse  map[string]bool
	nextID int
}

var _ credential.Credentials = (*credFake)(nil)

func newCredFake() *credFake {
	f := &credFake{
		creds:  map[tenant.ID]map[string]credential.Credential{},
		fields: map[string]map[string][]byte{},
		inUse:  map[string]bool{},
	}
	f.init()
	return f
}

// add stores c in tenant t, with an ID when it has none, and returns it; mu
// is held.
func (f *credFake) add(t tenant.ID, c credential.Credential) credential.Credential {
	if c.ID == "" {
		f.nextID++
		c.ID = fmt.Sprintf("cred-%03d", f.nextID)
	}
	if f.creds[t] == nil {
		f.creds[t] = map[string]credential.Credential{}
	}
	f.creds[t][c.ID] = c
	return c
}

func (f *credFake) Create(ctx context.Context, s credential.Spec) (credential.Credential, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "Create", s); err != nil {
		return credential.Credential{}, err
	}
	if err := fakeRequireTenant(ctx); err != nil {
		return credential.Credential{}, err
	}
	t, _ := tenant.FromContext(ctx)
	for _, c := range f.creds[t] {
		switch {
		case c.Name == s.Name && c.Owner == s.Owner:
			return credential.Credential{}, credential.ErrNameTaken
		case s.ID != "" && c.ID == s.ID:
			return credential.Credential{}, credential.ErrIDTaken
		}
	}
	c := f.add(t, credential.Credential{
		ID: s.ID, Name: s.Name, Owner: s.Owner, Kind: s.Kind, Form: credential.FormValue, State: credential.StateValid,
	})
	f.fields[c.ID] = maps.Clone(s.Fields)
	return c, nil
}

func (f *credFake) List(ctx context.Context, q credential.ListQuery) ([]credential.Credential, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "List", q); err != nil {
		return nil, err
	}
	if err := fakeRequireTenant(ctx); err != nil {
		return nil, err
	}
	t, _ := tenant.FromContext(ctx)
	var out []credential.Credential
	for _, c := range f.creds[t] {
		if (q.Owner == nil || c.Owner == *q.Owner) && (q.Kind == "" || c.Kind == q.Kind) {
			out = append(out, c)
		}
	}
	slices.SortFunc(out, func(a, b credential.Credential) int { return strings.Compare(a.ID, b.ID) })
	return out, nil
}

func (f *credFake) Delete(ctx context.Context, id string, o credential.DeleteOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "Delete", id, o); err != nil {
		return err
	}
	if err := fakeRequireTenant(ctx); err != nil {
		return err
	}
	t, _ := tenant.FromContext(ctx)
	if _, ok := f.creds[t][id]; !ok {
		return credential.ErrNotFound
	}
	if f.inUse[id] && !o.Force {
		return credential.ErrInUse
	}
	delete(f.creds[t], id)
	delete(f.fields, id)
	return nil
}

func (f *credFake) unsupported(ctx context.Context, method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, method); err != nil {
		return err
	}
	return credential.ErrUnsupported
}

func (f *credFake) Replace(ctx context.Context, _ string, _ map[string][]byte) (credential.Credential, error) {
	return credential.Credential{}, f.unsupported(ctx, "Replace")
}

func (f *credFake) Update(ctx context.Context, _ string, _ credential.Patch) (credential.Credential, error) {
	return credential.Credential{}, f.unsupported(ctx, "Update")
}

func (f *credFake) Disable(ctx context.Context, _ string) error { return f.unsupported(ctx, "Disable") }

func (f *credFake) Enable(ctx context.Context, _ string) error { return f.unsupported(ctx, "Enable") }

func (f *credFake) Get(ctx context.Context, _ string) (credential.Credential, error) {
	return credential.Credential{}, f.unsupported(ctx, "Get")
}

func (f *credFake) Holders(ctx context.Context, _ string) ([]credential.Holder, error) {
	return nil, f.unsupported(ctx, "Holders")
}

func (f *credFake) Kinds(ctx context.Context) ([]credential.KindInfo, error) {
	return nil, f.unsupported(ctx, "Kinds")
}

// seed stores c in tenant t as if registered elsewhere, held when inUse.
func (f *credFake) seed(t tenant.ID, c credential.Credential, inUse bool) credential.Credential {
	f.mu.Lock()
	defer f.mu.Unlock()
	c = f.add(t, c)
	f.inUse[c.ID] = inUse
	return c
}

// lose removes tenant t's credentials named name without a call, as if the
// credential module no longer had them.
func (f *credFake) lose(t tenant.ID, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for id, c := range f.creds[t] {
		if c.Name == name {
			delete(f.creds[t], id)
			delete(f.fields, id)
		}
	}
}

// names returns the names of tenant t's credentials, sorted.
func (f *credFake) names(t tenant.ID) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.creds[t] {
		out = append(out, c.Name)
	}
	slices.Sort(out)
	return out
}

// externalFake answers ProjectDirs and PlatformSection from its maps.
type externalFake struct {
	recorder
	dirs     map[ids.ProjectID]port.ProjectDirs
	platform map[ids.ProjectID]string
}

var _ port.External = (*externalFake)(nil)

func newExternalFake() *externalFake {
	f := &externalFake{dirs: map[ids.ProjectID]port.ProjectDirs{}, platform: map[ids.ProjectID]string{}}
	f.init()
	return f
}

// addProject makes p known with the given directories and platform section.
func (f *externalFake) addProject(p ids.ProjectID, dirs port.ProjectDirs, platform string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.dirs[p], f.platform[p] = dirs, platform
}

func (f *externalFake) ProjectDirs(ctx context.Context, p ids.ProjectID) (port.ProjectDirs, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "ProjectDirs", p); err != nil {
		return port.ProjectDirs{}, err
	}
	d, ok := f.dirs[p]
	if !ok {
		return port.ProjectDirs{}, port.ErrUnknownProject
	}
	return d, nil
}

func (f *externalFake) PlatformSection(ctx context.Context, p ids.ProjectID) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(ctx, "PlatformSection", p); err != nil {
		return "", err
	}
	if _, ok := f.dirs[p]; !ok {
		return "", port.ErrUnknownProject
	}
	return f.platform[p], nil
}

// briefsFake renders a role brief and a message file from their inputs; the
// brief's version can change between calls.
type briefsFake struct {
	recorder
	version string
}

var _ port.Briefs = (*briefsFake)(nil)

func newBriefsFake() *briefsFake {
	f := &briefsFake{version: "brief-v1"}
	f.init()
	return f
}

// setVersion makes the next role briefs carry version.
func (f *briefsFake) setVersion(version string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.version = version
}

func (f *briefsFake) RoleBrief(kind agent.SessionKind, platform string) (port.RoleBrief, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(context.Background(), "RoleBrief", kind, platform); err != nil {
		return port.RoleBrief{}, err
	}
	return port.RoleBrief{Text: fmt.Sprintf("brief of %s %s\n%s", kind, f.version, platform), Version: f.version}, nil
}

func (f *briefsFake) MessageFile(in port.MessageFileInput) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	in.AllowedKinds = slices.Clone(in.AllowedKinds)
	if err := f.record(context.Background(), "MessageFile", in); err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "message for %s in %s (%s)\n%s", in.Kind, in.RunDir, strings.Join(in.AllowedKinds, ","), in.Message), nil
}

type validation struct {
	result   agent.Result
	problems []string
	err      error
}

// resultsFake answers Validate from its script, and without one reports the
// result unchecked; Expect lists the allowed kinds as JSON and refuses the
// kinds scripted with refuse.
type resultsFake struct {
	recorder
	script  []validation
	refused map[string]bool
}

var _ port.ResultCheck = (*resultsFake)(nil)

func newResultsFake() *resultsFake {
	f := &resultsFake{refused: map[string]bool{}}
	f.init()
	return f
}

func (f *resultsFake) Validate(allowed []string, data []byte) (agent.Result, []string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(context.Background(), "Validate", slices.Clone(allowed), string(data)); err != nil {
		return agent.Result{}, nil, err
	}
	if len(f.script) == 0 {
		return agent.Result{}, []string{"the results fake has no scripted validation"}, nil
	}
	v := f.script[0]
	f.script = f.script[1:]
	return v.result, v.problems, v.err
}

func (f *resultsFake) Expect(allowed []string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(context.Background(), "Expect", slices.Clone(allowed)); err != nil {
		return nil, err
	}
	for _, k := range allowed {
		if f.refused[k] {
			return nil, fmt.Errorf("%w: result kind %q is not known", agent.ErrInvalidRequest, k)
		}
	}
	return json.Marshal(map[string][]string{"kinds": allowed})
}

func (f *resultsFake) scriptValidations(vs ...validation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.script = append(f.script, vs...)
}

// refuse makes Expect refuse every list holding one of kinds.
func (f *resultsFake) refuse(kinds ...string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, k := range kinds {
		f.refused[k] = true
	}
}

// tokensFake issues numbered token values with matching digests.
type tokensFake struct {
	recorder
	issued []string
}

var _ Tokens = (*tokensFake)(nil)

func newTokensFake() *tokensFake {
	f := &tokensFake{}
	f.init()
	return f
}

func (f *tokensFake) Issue() (string, string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(context.Background(), "Issue"); err != nil {
		return "", "", err
	}
	n := len(f.issued) + 1
	value := fmt.Sprintf("fake-run-token-value-%d", n)
	f.issued = append(f.issued, value)
	return value, fmt.Sprintf("fake-digest-%d", n), nil
}

// values lists the token values issued so far.
func (f *tokensFake) values() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.issued)
}

// syncBuffer is a bytes.Buffer safe for the logger and the test at once.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// rig is a Runner over fresh fakes; ctx carries testTenant.
type rig struct {
	ctx      context.Context
	exec     *execFake
	store    *storeFake
	creds    *credFake
	external *externalFake
	briefs   *briefsFake
	results  *resultsFake
	tokens   *tokensFake
	// files is the session-record tree records reads; fill it before the
	// runner reads it.
	files   fstest.MapFS
	records *agenttest.SessionRecords
	clock   *clocktest.Manual
	logs    *syncBuffer
	r       *Runner
}

func testSettings() Settings {
	return Settings{
		MCPURL:            "http://deepflow.test:8080/mcp",
		TelemetryURL:      "http://deepflow.test:8080/telemetry",
		ClaudeConfigDir:   "/srv/deepflow/claude",
		ServiceDir:        "/srv/deepflow/service",
		ServiceMemoryDir:  "/srv/deepflow/memory",
		DefaultImage:      "deepflow/session:test",
		CleanupPeriodDays: 365,
	}
}

// newRig returns a rig whose Runner is closed when the test ends.
func newRig(t *testing.T) *rig {
	t.Helper()
	g := &rig{
		ctx:      tenanttest.Enter(t, context.Background(), testTenant),
		exec:     newExecFake(),
		store:    newStoreFake(),
		creds:    newCredFake(),
		external: newExternalFake(),
		briefs:   newBriefsFake(),
		results:  newResultsFake(),
		tokens:   newTokensFake(),
		files:    fstest.MapFS{},
		clock:    clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)),
		logs:     &syncBuffer{},
	}
	g.records = agenttest.NewSessionRecords(g.files)
	r, err := New(g.config())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	g.r = r
	t.Cleanup(func() {
		if err := r.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return g
}

func (g *rig) config() Config {
	return Config{
		Store: g.store, Exec: g.exec, External: g.external, Briefs: g.briefs, Results: g.results, Records: g.records,
		Credentials: g.creds, Tokens: g.tokens, Clock: g.clock,
		Logger:   slog.New(slog.NewTextHandler(g.logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		Settings: testSettings(),
	}
}

// beginRun registers, in the store fake, the first run of a new engineer
// session with a first-input message.
func (g *rig) beginRun(t *testing.T) port.BegunRun {
	t.Helper()
	b, err := g.store.BeginRun(g.ctx, port.BeginRun{
		Key: ids.IdempotencyKey("start-" + ids.New[ids.RunID]()), Session: ids.New[ids.SessionID](),
		New: &port.NewSession{
			Kind: agent.KindEngineer, Owner: agent.Owner{Project: ids.New[ids.ProjectID](), Item: ids.New[ids.ItemID]()},
		},
		Run: ids.New[ids.RunID](), AllowedKinds: []string{"work-item-report"}, Message: "implement the item",
		FirstInput: "first-input",
	})
	if err != nil {
		t.Fatalf("BeginRun: %v", err)
	}
	return b
}
