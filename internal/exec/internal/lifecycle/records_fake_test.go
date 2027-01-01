package lifecycle

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// recordsFake is an in-memory Records with the semantics of the store functions RecordTx names.
// A transaction works on a copy and replaces the tenant's data only when it commits.
type recordsFake struct {
	mu      sync.Mutex
	tenants map[tenant.ID]*recordsData
	fail    map[string]error
	// trace, when set, receives the writes.
	trace *trace
}

type fakeCommand struct {
	id       ids.CommandID
	sandbox  ids.SandboxID
	finished bool
	reason   exec.EndReason
	endedAt  time.Time
}

type recordsData struct {
	sandboxes map[ids.SandboxID]SandboxRecord
	backends  map[ids.SandboxID][]BackendRecord
	commands  []fakeCommand
}

func newRecordsFake() *recordsFake {
	return &recordsFake{tenants: map[tenant.ID]*recordsData{}, fail: map[string]error{}}
}

func (d *recordsData) clone() *recordsData {
	c := &recordsData{
		sandboxes: make(map[ids.SandboxID]SandboxRecord, len(d.sandboxes)),
		backends:  make(map[ids.SandboxID][]BackendRecord, len(d.backends)),
		commands:  slices.Clone(d.commands),
	}
	for k, v := range d.sandboxes {
		c.sandboxes[k] = cloneRecord(v)
	}
	for k, v := range d.backends {
		c.backends[k] = slices.Clone(v)
	}
	return c
}

func cloneRecord(r SandboxRecord) SandboxRecord {
	r.Labels = maps.Clone(r.Labels)
	r.Declaration.Mounts = slices.Clone(r.Declaration.Mounts)
	r.Declaration.Env = maps.Clone(r.Declaration.Env)
	return r
}

// FailNext makes the next call of the named method ("Update" and "View" name the transactions) return err.
func (f *recordsFake) FailNext(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[method] = err
}

func (f *recordsFake) take(method string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	err := f.fail[method]
	delete(f.fail, method)
	return err
}

// AddCommand seeds a command of the sandbox, finished or not, in ctx's tenant.
func (f *recordsFake) AddCommand(ctx context.Context, id ids.CommandID, sandbox ids.SandboxID, finished bool) {
	tid, _ := tenant.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.data(tid)
	d.commands = append(d.commands, fakeCommand{id: id, sandbox: sandbox, finished: finished})
}

// InsertCommand registers an unfinished command of the sandbox as the store's InsertCommand does
// for a new key: only in a running sandbox, else *StateError with the sandbox's state.
func (f *recordsFake) InsertCommand(ctx context.Context, id ids.CommandID, sandbox ids.SandboxID) error {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return tenant.ErrNoTenantInContext
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.data(tid)
	s, ok := d.sandboxes[sandbox]
	switch {
	case !ok:
		return exec.ErrNoSuchSandbox
	case s.State != StateRunning:
		return &StateError{Record: "sandbox", State: string(s.State)}
	}
	d.commands = append(d.commands, fakeCommand{id: id, sandbox: sandbox})
	return nil
}

// Commands returns the seeded commands of the sandbox.
func (f *recordsFake) Commands(ctx context.Context, sandbox ids.SandboxID) []fakeCommand {
	tid, _ := tenant.FromContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []fakeCommand
	for _, c := range f.data(tid).commands {
		if c.sandbox == sandbox {
			out = append(out, c)
		}
	}
	return out
}

func (f *recordsFake) data(tid tenant.ID) *recordsData {
	d := f.tenants[tid]
	if d == nil {
		d = &recordsData{
			sandboxes: map[ids.SandboxID]SandboxRecord{},
			backends:  map[ids.SandboxID][]BackendRecord{},
		}
		f.tenants[tid] = d
	}
	return d
}

func (f *recordsFake) Update(ctx context.Context, fn func(context.Context, RecordTx) error) error {
	return f.run(ctx, "Update", true, fn)
}

func (f *recordsFake) View(ctx context.Context, fn func(context.Context, RecordTx) error) error {
	return f.run(ctx, "View", false, fn)
}

func (f *recordsFake) run(ctx context.Context, name string, write bool, fn func(context.Context, RecordTx) error) error {
	tid, ok := tenant.FromContext(ctx)
	if !ok {
		return tenant.ErrNoTenantInContext
	}
	if err := f.take(name); err != nil {
		return err
	}
	// The lock is held for the whole transaction: write transactions are serial.
	f.mu.Lock()
	defer f.mu.Unlock()
	work := f.data(tid).clone()
	tx := &fakeTx{f: f, d: work, write: write}
	if err := fn(ctx, tx); err != nil {
		return err
	}
	if write {
		f.tenants[tid] = work
	}
	return nil
}

type fakeTx struct {
	f     *recordsFake
	d     *recordsData
	write bool
}

// enter is called by every method: it applies an injected failure and refuses writes in a view.
// The fake's lock is held by the transaction, so the failure table is read directly.
func (t *fakeTx) enter(method string, write bool) error {
	if err := t.f.fail[method]; err != nil {
		delete(t.f.fail, method)
		return err
	}
	if write && !t.write {
		return errors.New("recordsFake: write in a read-only transaction")
	}
	return nil
}

func sameContent(a, b SandboxRecord) bool {
	return a.Project == b.Project && a.Kind == b.Kind &&
		maps.Equal(a.Labels, b.Labels) &&
		a.Declaration.Image == b.Declaration.Image &&
		slices.Equal(a.Declaration.Mounts, b.Declaration.Mounts) &&
		maps.Equal(a.Declaration.Env, b.Declaration.Env)
}

func (t *fakeTx) CreateSandbox(s SandboxRecord) (SandboxRecord, bool, error) {
	if err := t.enter("CreateSandbox", true); err != nil {
		return SandboxRecord{}, false, err
	}
	for _, e := range t.d.sandboxes {
		if e.Key != s.Key {
			continue
		}
		switch {
		case !sameContent(e, s):
			return SandboxRecord{}, false, exec.ErrIdempotencyConflict
		case e.State == StateDestroyed:
			return SandboxRecord{}, false, exec.ErrSandboxDestroyed
		}
		return cloneRecord(e), false, nil
	}
	if s.Kind == exec.KindDedicated && s.Project != "" {
		for _, e := range t.d.sandboxes {
			if e.Kind == exec.KindDedicated && e.Project == s.Project && e.State != StateDestroyed {
				return SandboxRecord{}, false, exec.ErrDedicatedExists
			}
		}
	}
	s = cloneRecord(s)
	s.State = StateCreating
	s.BackendID = ""
	s.SignerCommandID = ""
	s.RunningSince, s.SuspendedAt, s.DestroyedAt = nil, nil, nil
	t.d.sandboxes[s.ID] = s
	t.f.trace.note("records.CreateSandbox")
	return cloneRecord(s), true, nil
}

func (t *fakeTx) GetSandbox(id ids.SandboxID) (SandboxRecord, error) {
	if err := t.enter("GetSandbox", false); err != nil {
		return SandboxRecord{}, err
	}
	s, ok := t.d.sandboxes[id]
	if !ok {
		return SandboxRecord{}, exec.ErrNoSuchSandbox
	}
	return cloneRecord(s), nil
}

func (t *fakeTx) DedicatedSandbox(project ids.ProjectID) (SandboxRecord, error) {
	if err := t.enter("DedicatedSandbox", false); err != nil {
		return SandboxRecord{}, err
	}
	for _, s := range t.d.sandboxes {
		if s.Kind == exec.KindDedicated && s.Project == project && s.State != StateDestroyed {
			return cloneRecord(s), nil
		}
	}
	return SandboxRecord{}, exec.ErrNoSuchSandbox
}

func (t *fakeTx) SandboxByBackend(backendID string) (SandboxRecord, error) {
	if err := t.enter("SandboxByBackend", false); err != nil {
		return SandboxRecord{}, err
	}
	for id, bs := range t.d.backends {
		for _, b := range bs {
			if b.BackendID == backendID {
				return cloneRecord(t.d.sandboxes[id]), nil
			}
		}
	}
	return SandboxRecord{}, exec.ErrNoSuchSandbox
}

func (t *fakeTx) Backends(id ids.SandboxID) ([]BackendRecord, error) {
	if err := t.enter("Backends", false); err != nil {
		return nil, err
	}
	if _, ok := t.d.sandboxes[id]; !ok {
		return nil, exec.ErrNoSuchSandbox
	}
	return slices.Clone(t.d.backends[id]), nil
}

// live returns the sandbox for a change; a destroyed one gives *StateError.
func (t *fakeTx) live(id ids.SandboxID) (SandboxRecord, error) {
	s, ok := t.d.sandboxes[id]
	if !ok {
		return SandboxRecord{}, exec.ErrNoSuchSandbox
	}
	if s.State == StateDestroyed {
		return SandboxRecord{}, &StateError{Record: "sandbox", State: string(s.State)}
	}
	return s, nil
}

func (t *fakeTx) SetBackend(id ids.SandboxID, backendID string, at time.Time) error {
	if err := t.enter("SetBackend", true); err != nil {
		return err
	}
	if backendID == "" {
		return exec.ErrInvalidRequest
	}
	s, err := t.live(id)
	if err != nil {
		return err
	}
	if s.BackendID == backendID {
		return nil
	}
	bs := t.d.backends[id]
	if n := len(bs); n > 0 {
		retired := at
		bs[n-1].RetiredAt = &retired
	}
	t.d.backends[id] = append(bs, BackendRecord{Seq: len(bs) + 1, BackendID: backendID, CreatedAt: at})
	s.BackendID = backendID
	t.d.sandboxes[id] = s
	t.f.trace.note("records.SetBackend " + backendID)
	return nil
}

func (t *fakeTx) SetSigner(id ids.SandboxID, commandID string) error {
	if err := t.enter("SetSigner", true); err != nil {
		return err
	}
	s, err := t.live(id)
	if err != nil {
		return err
	}
	s.SignerCommandID = commandID
	t.d.sandboxes[id] = s
	t.f.trace.note("records.SetSigner")
	return nil
}

func (t *fakeTx) TransitionSandbox(id ids.SandboxID, from []RecordState, to RecordState, at time.Time) error {
	if err := t.enter("TransitionSandbox", true); err != nil {
		return err
	}
	switch to {
	case StateRunning, StateSuspending, StateSuspended, StateDestroyed:
	default:
		return exec.ErrInvalidRequest
	}
	s, err := t.live(id)
	if err != nil {
		return err
	}
	if !slices.Contains(from, s.State) {
		return &StateError{Record: "sandbox", State: string(s.State)}
	}
	switch {
	case to == StateRunning && s.State != StateSuspending:
		s.RunningSince = &at
	case to == StateSuspended:
		s.SuspendedAt = &at
	case to == StateDestroyed:
		s.DestroyedAt = &at
	}
	s.State = to
	t.d.sandboxes[id] = s
	t.f.trace.note("records.Transition " + string(to))
	return nil
}

func (t *fakeTx) unfinished(id ids.SandboxID) int {
	n := 0
	for _, c := range t.d.commands {
		if c.sandbox == id && !c.finished {
			n++
		}
	}
	return n
}

func (t *fakeTx) BeginSuspend(id ids.SandboxID) error {
	if err := t.enter("BeginSuspend", true); err != nil {
		return err
	}
	s, err := t.live(id)
	if err != nil {
		return err
	}
	if s.State != StateRunning {
		return &StateError{Record: "sandbox", State: string(s.State)}
	}
	if t.unfinished(id) > 0 {
		return exec.ErrCommandsRunning
	}
	s.State = StateSuspending
	t.d.sandboxes[id] = s
	t.f.trace.note("records.BeginSuspend")
	return nil
}

func (t *fakeTx) EndUnfinishedCommands(sandbox ids.SandboxID, at time.Time) (int, error) {
	if err := t.enter("EndUnfinishedCommands", true); err != nil {
		return 0, err
	}
	if _, ok := t.d.sandboxes[sandbox]; !ok {
		return 0, exec.ErrNoSuchSandbox
	}
	n := 0
	for i, c := range t.d.commands {
		if c.sandbox == sandbox && !c.finished {
			t.d.commands[i].finished = true
			t.d.commands[i].reason = exec.EndSandboxDestroyed
			t.d.commands[i].endedAt = at
			n++
		}
	}
	t.f.trace.note("records.EndUnfinishedCommands")
	return n, nil
}
