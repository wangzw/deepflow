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

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

// recordsFake is an in-memory Records that follows exec's store as specified: per tenant, creation
// order, conditional updates, the delete rule. The control methods seed and change records and make a
// method's next call fail.
type recordsFake struct {
	mu      sync.Mutex
	tenants map[tenant.ID]*fakeTenant
	failing map[string][]error
}

type fakeTenant struct {
	sandboxes map[ids.SandboxID]*Sandbox
	commands  []*Record
	fetches   map[ids.CommandID][]Fetch
}

var _ Records = (*recordsFake)(nil)

func newRecordsFake() *recordsFake {
	return &recordsFake{tenants: map[tenant.ID]*fakeTenant{}, failing: map[string][]error{}}
}

// enter returns the tenant's data, and the error of a call that is made to fail. The caller holds mu.
func (f *recordsFake) enter(ctx context.Context, method string) (*fakeTenant, error) {
	if errs := f.failing[method]; len(errs) > 0 {
		f.failing[method] = errs[1:]
		return nil, errs[0]
	}
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, fmt.Errorf("records %s: %w", method, tenant.ErrNoTenantInContext)
	}
	t := f.tenants[id]
	if t == nil {
		t = &fakeTenant{sandboxes: map[ids.SandboxID]*Sandbox{}, fetches: map[ids.CommandID][]Fetch{}}
		f.tenants[id] = t
	}
	return t, nil
}

// FailNext makes the next call of the method fail with err, before anything else is looked at.
func (f *recordsFake) FailNext(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failing[method] = append(f.failing[method], err)
}

// SeedSandbox adds or replaces a sandbox record of the context's tenant.
func (f *recordsFake) SeedSandbox(ctx context.Context, s Sandbox) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "")
	if err != nil {
		panic(err)
	}
	t.sandboxes[s.ID] = &s
}

// ChangeSandbox changes a sandbox record of the context's tenant.
func (f *recordsFake) ChangeSandbox(ctx context.Context, id ids.SandboxID, change func(*Sandbox)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "")
	if err != nil {
		panic(err)
	}
	s := t.sandboxes[id]
	if s == nil {
		panic("records fake: no sandbox " + string(id))
	}
	change(s)
}

// SeedFetch appends a fetch record of a command, which need not exist.
func (f *recordsFake) SeedFetch(ctx context.Context, id ids.CommandID, fe Fetch) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "")
	if err != nil {
		panic(err)
	}
	t.fetches[id] = append(t.fetches[id], cloneFetch(fe))
}

func (f *recordsFake) Sandbox(ctx context.Context, id ids.SandboxID) (Sandbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "Sandbox")
	if err != nil {
		return Sandbox{}, err
	}
	s := t.sandboxes[id]
	if s == nil {
		return Sandbox{}, exec.ErrNoSuchSandbox
	}
	return *s, nil
}

func (f *recordsFake) DedicatedSandbox(ctx context.Context, project ids.ProjectID) (Sandbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "DedicatedSandbox")
	if err != nil {
		return Sandbox{}, err
	}
	for _, s := range t.sandboxes {
		if s.Kind == exec.KindDedicated && s.Project == project && s.State != SandboxDestroyed {
			return *s, nil
		}
	}
	return Sandbox{}, exec.ErrNoSuchSandbox
}

func sameRequest(a, b *Record) bool {
	return a.Sandbox == b.Sandbox && a.Origin == b.Origin && a.Dir == b.Dir &&
		a.KeepStdin == b.KeepStdin && a.Timeout == b.Timeout && a.MainClone == b.MainClone &&
		slices.Equal(a.Argv, b.Argv) && slices.Equal(a.Credentials, b.Credentials) &&
		maps.Equal(a.Env, b.Env)
}

func (f *recordsFake) find(t *fakeTenant, id ids.CommandID) int {
	return slices.IndexFunc(t.commands, func(c *Record) bool { return c.ID == id })
}

func (f *recordsFake) InsertCommand(ctx context.Context, r Record) (Record, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "InsertCommand")
	if err != nil {
		return Record{}, false, err
	}
	for _, c := range t.commands {
		if c.Key != r.Key {
			continue
		}
		if !sameRequest(c, &r) {
			return Record{}, false, exec.ErrIdempotencyConflict
		}
		return cloneRecord(*c), false, nil
	}
	if r.State != exec.CommandQueued && r.State != exec.CommandStarting {
		return Record{}, false, fmt.Errorf("%w: a new command is queued or starting, not %q", exec.ErrInvalidRequest, r.State)
	}
	if r.ID == "" || f.find(t, r.ID) >= 0 {
		return Record{}, false, fmt.Errorf("%w: command id %q is empty or in use", exec.ErrInvalidRequest, r.ID)
	}
	s := t.sandboxes[r.Sandbox]
	if s == nil {
		return Record{}, false, exec.ErrNoSuchSandbox
	}
	if s.State != SandboxRunning {
		return Record{}, false, &StateError{Record: "sandbox", State: string(s.State)}
	}
	n := cloneRecord(r)
	n.Project = s.Project
	n.Queued = r.State == exec.CommandQueued
	n.StartedAt, n.FinishedAt, n.ExitCode, n.LastOutputAt = nil, nil, nil, nil
	n.Reason, n.ConfirmedStarted, n.BackendCommandID = "", false, ""
	t.commands = append(t.commands, &n)
	return cloneRecord(n), true, nil
}

func (f *recordsFake) Command(ctx context.Context, id ids.CommandID) (Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "Command")
	if err != nil {
		return Record{}, err
	}
	i := f.find(t, id)
	if i < 0 {
		return Record{}, exec.ErrNoSuchCommand
	}
	return cloneRecord(*t.commands[i]), nil
}

func (f *recordsFake) ListCommands(ctx context.Context, sandbox ids.SandboxID, q exec.CommandQuery) ([]Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "ListCommands")
	if err != nil {
		return nil, err
	}
	var own []*Record
	for _, c := range t.commands {
		if c.Sandbox == sandbox {
			own = append(own, c)
		}
	}
	if q.After != "" {
		i := slices.IndexFunc(own, func(c *Record) bool { return c.ID == q.After })
		if i < 0 {
			return nil, exec.ErrNoSuchCommand
		}
		own = own[i+1:]
	}
	var out []Record
	for _, c := range own {
		if q.State != "" && c.State != q.State {
			continue
		}
		if q.Limit > 0 && len(out) == q.Limit {
			break
		}
		out = append(out, cloneRecord(*c))
	}
	return out, nil
}

func (f *recordsFake) UpdateCommand(ctx context.Context, id ids.CommandID, from []exec.CommandState, u Update) (Record, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "UpdateCommand")
	if err != nil {
		return Record{}, err
	}
	i := f.find(t, id)
	if i < 0 {
		return Record{}, exec.ErrNoSuchCommand
	}
	c := t.commands[i]
	if u.State != nil && *u.State == exec.CommandFinished && (u.Reason == nil || *u.Reason == "") {
		return Record{}, fmt.Errorf("%w: a finished command needs a reason", exec.ErrInvalidRequest)
	}
	if !slices.Contains(from, c.State) {
		return Record{}, &StateError{Record: "command", State: string(c.State)}
	}
	if c.State == exec.CommandFinished {
		return Record{}, fmt.Errorf("%w: a finished command does not change", exec.ErrInvalidRequest)
	}
	if u.State != nil {
		c.State = *u.State
	}
	if u.StartedAt != nil {
		c.StartedAt = cloneTime(u.StartedAt)
	}
	if u.FinishedAt != nil {
		c.FinishedAt = cloneTime(u.FinishedAt)
	}
	if u.Reason != nil {
		c.Reason = *u.Reason
	}
	if u.ExitCode != nil {
		code := *u.ExitCode
		c.ExitCode = &code
	}
	if u.ConfirmedStarted != nil {
		c.ConfirmedStarted = *u.ConfirmedStarted
	}
	if u.BackendSandboxID != nil {
		c.BackendSandboxID = *u.BackendSandboxID
	}
	if u.BackendCommandID != nil {
		c.BackendCommandID = *u.BackendCommandID
	}
	return cloneRecord(*c), nil
}

func (f *recordsFake) DeleteCommand(ctx context.Context, id ids.CommandID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "DeleteCommand")
	if err != nil {
		return err
	}
	i := f.find(t, id)
	if i < 0 {
		return exec.ErrNoSuchCommand
	}
	c := t.commands[i]
	if c.State != exec.CommandStarting || c.Queued || c.BackendCommandID != "" {
		return &StateError{Record: "command", State: string(c.State)}
	}
	t.commands = slices.Delete(t.commands, i, i+1)
	return nil
}

func (f *recordsFake) TouchOutput(ctx context.Context, id ids.CommandID, at time.Time) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "TouchOutput")
	if err != nil {
		return err
	}
	i := f.find(t, id)
	if i < 0 {
		return exec.ErrNoSuchCommand
	}
	if c := t.commands[i]; c.LastOutputAt == nil || at.After(*c.LastOutputAt) {
		c.LastOutputAt = &at
	}
	return nil
}

func (f *recordsFake) Fetches(ctx context.Context, commands []ids.CommandID) (map[ids.CommandID][]Fetch, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	t, err := f.enter(ctx, "Fetches")
	if err != nil {
		return nil, err
	}
	out := map[ids.CommandID][]Fetch{}
	for _, id := range commands {
		for _, fe := range t.fetches[id] {
			out[id] = append(out[id], cloneFetch(fe))
		}
	}
	return out, nil
}

func cloneTime(p *time.Time) *time.Time {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func cloneRecord(r Record) Record {
	r.Argv = slices.Clone(r.Argv)
	r.Credentials = slices.Clone(r.Credentials)
	r.Env = maps.Clone(r.Env)
	r.StartedAt = cloneTime(r.StartedAt)
	r.FinishedAt = cloneTime(r.FinishedAt)
	r.LastOutputAt = cloneTime(r.LastOutputAt)
	if r.ExitCode != nil {
		code := *r.ExitCode
		r.ExitCode = &code
	}
	return r
}

func cloneFetch(f Fetch) Fetch {
	f.Names = slices.Clone(f.Names)
	f.Missing = slices.Clone(f.Missing)
	return f
}

func tenantCtx(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

func newStartingRecord(key, sandbox string) Record {
	return Record{
		ID:               ids.New[ids.CommandID](),
		Key:              ids.IdempotencyKey(key),
		Sandbox:          ids.SandboxID(sandbox),
		Origin:           "origin",
		Argv:             []string{"true"},
		Dir:              "/w",
		Env:              map[string]string{"A": "1"},
		State:            exec.CommandStarting,
		CreatedAt:        time.Unix(100, 0),
		BackendSandboxID: "b1",
	}
}

func TestRecordsFakeFollowsStore(t *testing.T) {
	const sb = "sb-1"
	ctxA := tenantCtx(t, "tenant-a")
	ctxB := tenantCtx(t, "tenant-b")

	setup := func() *recordsFake {
		f := newRecordsFake()
		for _, ctx := range []context.Context{ctxA, ctxB} {
			f.SeedSandbox(ctx, Sandbox{ID: sb, Project: "p1", Kind: exec.KindSession, State: SandboxRunning, BackendID: "b1"})
		}
		return f
	}
	insert := func(t *testing.T, f *recordsFake, ctx context.Context, r Record) Record {
		t.Helper()
		got, created, err := f.InsertCommand(ctx, r)
		if err != nil || !created {
			t.Fatalf("InsertCommand: created %v, err %v", created, err)
		}
		return got
	}

	t.Run("no tenant fails every method", func(t *testing.T) {
		f := setup()
		ctx := context.Background()
		r := newStartingRecord("k", sb)
		calls := map[string]func() error{
			"Sandbox":          func() error { _, err := f.Sandbox(ctx, sb); return err },
			"DedicatedSandbox": func() error { _, err := f.DedicatedSandbox(ctx, "p1"); return err },
			"InsertCommand":    func() error { _, _, err := f.InsertCommand(ctx, r); return err },
			"Command":          func() error { _, err := f.Command(ctx, r.ID); return err },
			"ListCommands":     func() error { _, err := f.ListCommands(ctx, sb, exec.CommandQuery{}); return err },
			"UpdateCommand":    func() error { _, err := f.UpdateCommand(ctx, r.ID, nil, Update{}); return err },
			"DeleteCommand":    func() error { return f.DeleteCommand(ctx, r.ID) },
			"TouchOutput":      func() error { return f.TouchOutput(ctx, r.ID, time.Now()) },
			"Fetches":          func() error { _, err := f.Fetches(ctx, nil); return err },
		}
		for name, call := range calls {
			if err := call(); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s: err %v, want tenant.ErrNoTenantInContext", name, err)
			}
		}
	})

	t.Run("tenants are separate", func(t *testing.T) {
		f := setup()
		r := insert(t, f, ctxA, newStartingRecord("k", sb))
		if _, err := f.Command(ctxB, r.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("other tenant's Command: %v", err)
		}
		other := newStartingRecord("k", sb)
		other.Argv = []string{"false"}
		insert(t, f, ctxB, other)
	})

	t.Run("sandbox reads", func(t *testing.T) {
		f := setup()
		f.SeedSandbox(ctxA, Sandbox{ID: "ded", Project: "p2", Kind: exec.KindDedicated, State: SandboxRunning})
		if s, err := f.Sandbox(ctxA, sb); err != nil || s.BackendID != "b1" {
			t.Fatalf("Sandbox: %+v, %v", s, err)
		}
		if _, err := f.Sandbox(ctxA, "nope"); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Fatalf("unknown sandbox: %v", err)
		}
		if s, err := f.DedicatedSandbox(ctxA, "p2"); err != nil || s.ID != "ded" {
			t.Fatalf("DedicatedSandbox: %+v, %v", s, err)
		}
		if _, err := f.DedicatedSandbox(ctxA, "p1"); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Fatalf("session sandbox is not dedicated: %v", err)
		}
		f.ChangeSandbox(ctxA, "ded", func(s *Sandbox) { s.State = SandboxDestroyed })
		if _, err := f.DedicatedSandbox(ctxA, "p2"); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Fatalf("destroyed dedicated sandbox: %v", err)
		}
	})

	t.Run("insert or get by key", func(t *testing.T) {
		f := setup()
		first := newStartingRecord("k", sb)
		got := insert(t, f, ctxA, first)
		if got.Project != "p1" || got.Queued || got.BackendSandboxID != "b1" {
			t.Fatalf("new record %+v", got)
		}
		again := first
		again.ID = ids.New[ids.CommandID]()
		again.Env = map[string]string{"A": "1"}
		again.Credentials = []string{}
		got2, created, err := f.InsertCommand(ctxA, again)
		if err != nil || created || got2.ID != first.ID {
			t.Fatalf("same request: %+v created %v err %v", got2, created, err)
		}
		for name, change := range map[string]func(*Record){
			"argv":       func(r *Record) { r.Argv = []string{"x"} },
			"dir":        func(r *Record) { r.Dir = "/x" },
			"env":        func(r *Record) { r.Env = map[string]string{"A": "2"} },
			"creds":      func(r *Record) { r.Credentials = []string{"c"} },
			"stdin":      func(r *Record) { r.KeepStdin = true },
			"timeout":    func(r *Record) { r.Timeout = time.Second },
			"main clone": func(r *Record) { r.MainClone = "/m" },
			"origin":     func(r *Record) { r.Origin = "o2" },
		} {
			c := again
			change(&c)
			if _, _, err := f.InsertCommand(ctxA, c); !errors.Is(err, exec.ErrIdempotencyConflict) {
				t.Errorf("%s changed: err %v, want conflict", name, err)
			}
		}
		// A record in any state is returned for the same request, a finished one included.
		fin, reason := exec.CommandFinished, exec.EndExited
		if _, err := f.UpdateCommand(ctxA, first.ID, []exec.CommandState{exec.CommandStarting}, Update{State: &fin, Reason: &reason}); err != nil {
			t.Fatal(err)
		}
		if got, created, err := f.InsertCommand(ctxA, again); err != nil || created || got.State != exec.CommandFinished {
			t.Fatalf("finished record: %+v created %v err %v", got, created, err)
		}
	})

	t.Run("new record needs a running sandbox", func(t *testing.T) {
		f := setup()
		for _, st := range []SandboxState{SandboxCreating, SandboxSuspending, SandboxSuspended, SandboxDestroyed} {
			f.ChangeSandbox(ctxA, sb, func(s *Sandbox) { s.State = st })
			var se *StateError
			_, _, err := f.InsertCommand(ctxA, newStartingRecord("k-"+string(st), sb))
			if !errors.As(err, &se) || !errors.Is(err, ErrStateConflict) || se.Record != "sandbox" || se.State != string(st) {
				t.Errorf("sandbox %s: err %v", st, err)
			}
		}
		if _, _, err := f.InsertCommand(ctxA, newStartingRecord("k", "nope")); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("unknown sandbox: %v", err)
		}
		f.ChangeSandbox(ctxA, sb, func(s *Sandbox) { s.State = SandboxRunning })
		for _, st := range []exec.CommandState{exec.CommandRunning, exec.CommandFinished, ""} {
			r := newStartingRecord("k-bad", sb)
			r.State = st
			if _, _, err := f.InsertCommand(ctxA, r); !errors.Is(err, exec.ErrInvalidRequest) {
				t.Errorf("state %q: err %v, want invalid request", st, err)
			}
		}
		q := newStartingRecord("k-q", sb)
		q.State = exec.CommandQueued
		if got := insert(t, f, ctxA, q); !got.Queued {
			t.Errorf("queued record has Queued false")
		}
	})

	t.Run("creation order is not id order", func(t *testing.T) {
		f := setup()
		var created []ids.CommandID
		for i, id := range []ids.CommandID{"zz", "mm", "aa", "kk"} {
			r := newStartingRecord(fmt.Sprintf("k%d", i), sb)
			r.ID = id
			if i == 3 {
				r.State = exec.CommandQueued
			}
			insert(t, f, ctxA, r)
			created = append(created, id)
		}
		other := newStartingRecord("other", "sb-2")
		f.SeedSandbox(ctxA, Sandbox{ID: "sb-2", State: SandboxRunning})
		insert(t, f, ctxA, other)

		ids2 := func(rs []Record) []ids.CommandID {
			var out []ids.CommandID
			for _, r := range rs {
				out = append(out, r.ID)
			}
			return out
		}
		all, err := f.ListCommands(ctxA, sb, exec.CommandQuery{})
		if err != nil || !slices.Equal(ids2(all), created) {
			t.Fatalf("list %v, err %v, want %v", ids2(all), err, created)
		}
		page, err := f.ListCommands(ctxA, sb, exec.CommandQuery{After: "mm", Limit: 1})
		if err != nil || !slices.Equal(ids2(page), []ids.CommandID{"aa"}) {
			t.Fatalf("page %v, err %v", ids2(page), err)
		}
		queued, err := f.ListCommands(ctxA, sb, exec.CommandQuery{State: exec.CommandQueued})
		if err != nil || !slices.Equal(ids2(queued), []ids.CommandID{"kk"}) {
			t.Fatalf("queued %v, err %v", ids2(queued), err)
		}
		if _, err := f.ListCommands(ctxA, sb, exec.CommandQuery{After: other.ID}); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("After in another sandbox: %v", err)
		}
		if _, err := f.ListCommands(ctxA, sb, exec.CommandQuery{After: "nope"}); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("unknown After: %v", err)
		}
	})

	t.Run("conditional updates", func(t *testing.T) {
		f := setup()
		r := insert(t, f, ctxA, newStartingRecord("k", sb))
		running, fin := exec.CommandRunning, exec.CommandFinished
		at, code, bid, confirmed := time.Unix(200, 0), 3, "bc1", true
		reason := exec.EndExited

		var se *StateError
		_, err := f.UpdateCommand(ctxA, r.ID, []exec.CommandState{exec.CommandQueued}, Update{State: &running})
		if !errors.As(err, &se) || se.Record != "command" || se.State != "starting" {
			t.Fatalf("wrong from: %v", err)
		}
		got, err := f.UpdateCommand(ctxA, r.ID, []exec.CommandState{exec.CommandStarting, exec.CommandQueued},
			Update{State: &running, StartedAt: &at, BackendCommandID: &bid, ConfirmedStarted: &confirmed})
		if err != nil || got.State != exec.CommandRunning || got.BackendCommandID != "bc1" || !got.ConfirmedStarted ||
			got.StartedAt == nil || !got.StartedAt.Equal(at) || got.Argv[0] != "true" {
			t.Fatalf("update: %+v, %v", got, err)
		}
		if _, err = f.UpdateCommand(ctxA, r.ID, []exec.CommandState{exec.CommandRunning}, Update{State: &fin}); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Fatalf("finish without reason: %v", err)
		}
		got, err = f.UpdateCommand(ctxA, r.ID, []exec.CommandState{exec.CommandRunning},
			Update{State: &fin, Reason: &reason, ExitCode: &code, FinishedAt: &at})
		if err != nil || got.State != exec.CommandFinished || got.ExitCode == nil || *got.ExitCode != 3 {
			t.Fatalf("finish: %+v, %v", got, err)
		}
		if _, err = f.UpdateCommand(ctxA, r.ID, []exec.CommandState{exec.CommandFinished}, Update{ConfirmedStarted: new(bool)}); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Fatalf("change of a finished record: %v", err)
		}
		if _, err = f.UpdateCommand(ctxA, r.ID, []exec.CommandState{exec.CommandRunning}, Update{ConfirmedStarted: new(bool)}); !errors.Is(err, ErrStateConflict) {
			t.Fatalf("finished record outside from: %v", err)
		}
		if again, _ := f.Command(ctxA, r.ID); !again.ConfirmedStarted {
			t.Fatal("a finished record changed")
		}
		if _, err = f.UpdateCommand(ctxA, "nope", nil, Update{}); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("unknown command: %v", err)
		}
	})

	t.Run("delete rule", func(t *testing.T) {
		f := setup()
		plain := insert(t, f, ctxA, newStartingRecord("k1", sb))
		q := newStartingRecord("k2", sb)
		q.State = exec.CommandQueued
		queued := insert(t, f, ctxA, q)
		withID := insert(t, f, ctxA, newStartingRecord("k3", sb))
		bid := "bc"
		if _, err := f.UpdateCommand(ctxA, withID.ID, []exec.CommandState{exec.CommandStarting}, Update{BackendCommandID: &bid}); err != nil {
			t.Fatal(err)
		}
		// A queued record moved to starting keeps Queued and cannot be deleted.
		start := exec.CommandStarting
		if _, err := f.UpdateCommand(ctxA, queued.ID, []exec.CommandState{exec.CommandQueued}, Update{State: &start}); err != nil {
			t.Fatal(err)
		}
		for _, id := range []ids.CommandID{queued.ID, withID.ID} {
			if err := f.DeleteCommand(ctxA, id); !errors.Is(err, ErrStateConflict) {
				t.Errorf("delete %s: %v, want state conflict", id, err)
			}
		}
		if err := f.DeleteCommand(ctxA, "nope"); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Errorf("unknown: %v", err)
		}
		f.SeedFetch(ctxA, plain.ID, Fetch{At: time.Unix(1, 0), Names: []string{"n"}})
		if err := f.DeleteCommand(ctxA, plain.ID); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if _, err := f.Command(ctxA, plain.ID); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("after delete: %v", err)
		}
		if _, created, err := f.InsertCommand(ctxA, newStartingRecord("k1", sb)); err != nil || !created {
			t.Fatalf("key is not free: created %v, err %v", created, err)
		}
		fx, err := f.Fetches(ctxA, []ids.CommandID{plain.ID, withID.ID})
		if err != nil || len(fx) != 1 || len(fx[plain.ID]) != 1 || fx[plain.ID][0].Names[0] != "n" {
			t.Fatalf("fetch records of a deleted command: %+v, %v", fx, err)
		}
	})

	t.Run("touch output only moves forward", func(t *testing.T) {
		f := setup()
		r := insert(t, f, ctxA, newStartingRecord("k", sb))
		for _, at := range []int64{50, 40, 60, 60} {
			if err := f.TouchOutput(ctxA, r.ID, time.Unix(at, 0)); err != nil {
				t.Fatal(err)
			}
		}
		if got, _ := f.Command(ctxA, r.ID); got.LastOutputAt == nil || !got.LastOutputAt.Equal(time.Unix(60, 0)) {
			t.Fatalf("LastOutputAt %v, want 60", got.LastOutputAt)
		}
		if err := f.TouchOutput(ctxA, r.ID, time.Unix(55, 0)); err != nil {
			t.Fatal(err)
		}
		if got, _ := f.Command(ctxA, r.ID); !got.LastOutputAt.Equal(time.Unix(60, 0)) {
			t.Fatalf("LastOutputAt moved back to %v", got.LastOutputAt)
		}
		if err := f.TouchOutput(ctxA, "nope", time.Now()); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("unknown command: %v", err)
		}
	})

	t.Run("fetch records in order, absent when none", func(t *testing.T) {
		f := setup()
		f.SeedFetch(ctxA, "c1", Fetch{At: time.Unix(1, 0), OK: false, Missing: []exec.MissingCredential{{Name: "n", Reason: exec.MissingAbsent}}})
		f.SeedFetch(ctxA, "c1", Fetch{At: time.Unix(2, 0), OK: true})
		got, err := f.Fetches(ctxA, []ids.CommandID{"c1", "c2"})
		if err != nil || len(got) != 1 || len(got["c1"]) != 2 || got["c1"][0].OK || !got["c1"][1].OK {
			t.Fatalf("Fetches %+v, %v", got, err)
		}
		if other, _ := f.Fetches(ctxB, []ids.CommandID{"c1"}); len(other) != 0 {
			t.Fatalf("other tenant sees %+v", other)
		}
	})

	t.Run("returned records are copies", func(t *testing.T) {
		f := setup()
		r := insert(t, f, ctxA, newStartingRecord("k", sb))
		r.Argv[0] = "changed"
		r.Env["A"] = "changed"
		got, _ := f.Command(ctxA, r.ID)
		if got.Argv[0] != "true" || got.Env["A"] != "1" {
			t.Fatalf("record changed through a returned copy: %+v", got)
		}
	})

	t.Run("a method fails on request", func(t *testing.T) {
		f := setup()
		boom := errors.New("boom")
		f.FailNext("InsertCommand", boom)
		if _, _, err := f.InsertCommand(ctxA, newStartingRecord("k", sb)); !errors.Is(err, boom) {
			t.Fatalf("first call: %v", err)
		}
		if _, created, err := f.InsertCommand(ctxA, newStartingRecord("k", sb)); err != nil || !created {
			t.Fatalf("second call: created %v, err %v", created, err)
		}
	})
}
