// Package sandboxfake is an in-memory double of speed's sandbox.Sandboxes for
// exec's own tests. It follows the behaviour speed's sandbox design states,
// is driven by explicit test controls with no timers of its own, and does not
// check the tenant in the context.
package sandboxfake

import (
	"context"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
)

var (
	_ sandbox.Sandboxes = (*Fake)(nil)
	_ sandbox.Pinger    = (*Fake)(nil)
)

// Method names a method of sandbox.Sandboxes for FailNext and Calls.
type Method string

// The methods of sandbox.Sandboxes, and Ping of sandbox.Pinger.
const (
	MethodCreate        Method = "Create"
	MethodGet           Method = "Get"
	MethodList          Method = "List"
	MethodSuspend       Method = "Suspend"
	MethodResume        Method = "Resume"
	MethodDestroy       Method = "Destroy"
	MethodRun           Method = "Run"
	MethodCommand       Method = "Command"
	MethodOutput        Method = "Output"
	MethodDiscardOutput Method = "DiscardOutput"
	MethodCancel        Method = "Cancel"
	MethodCommands      Method = "Commands"
	MethodWriteInput    Method = "WriteInput"
	MethodResize        Method = "Resize"
	MethodWriteFile     Method = "WriteFile"
	MethodReadFile      Method = "ReadFile"
	MethodRemoveFile    Method = "RemoveFile"
	MethodPing          Method = "Ping"
)

// Option configures a Fake.
type Option func(*Fake)

// WithClock sets the clock that stamps creation, suspension, start and finish
// times. The default is time.Now.
func WithClock(now func() time.Time) Option {
	return func(f *Fake) { f.now = now }
}

// Fake implements sandbox.Sandboxes in memory. It is safe for concurrent use.
type Fake struct {
	now func() time.Time

	mu          sync.Mutex
	changed     chan struct{}
	unreachable bool
	nextID      int
	sandboxes   map[string]*box
	order       []string
	commands    map[string]*command
	failNext    map[Method][]error
	breaks      []writeBreak
	calls       map[Method]int
}

type box struct {
	sb        sandbox.Sandbox
	destroyed bool
	cmdIDs    []string
}

// New returns an empty Fake with a reachable backend.
func New(opts ...Option) *Fake {
	f := &Fake{
		now:       time.Now,
		changed:   make(chan struct{}),
		sandboxes: map[string]*box{},
		commands:  map[string]*command{},
		failNext:  map[Method][]error{},
		calls:     map[Method]int{},
	}
	for _, o := range opts {
		o(f)
	}
	return f
}

// broadcast wakes every blocked reader. The caller holds f.mu.
func (f *Fake) broadcast() {
	close(f.changed)
	f.changed = make(chan struct{})
}

// enter counts a call and returns the error injected for it, if any. The
// caller holds f.mu.
func (f *Fake) enter(m Method) error {
	f.calls[m]++
	q := f.failNext[m]
	if len(q) == 0 {
		return nil
	}
	f.failNext[m] = q[1:]
	return q[0]
}

func (f *Fake) backendErr() error {
	if f.unreachable {
		return fmt.Errorf("sandboxfake: backend unreachable: %w", sandbox.ErrRuntimeUnavailable)
	}
	return nil
}

func notModelled(name string) error {
	return fmt.Errorf("sandboxfake: %s is not modelled by the fake: %w", name, sandbox.ErrInvalidRequest)
}

// FailNext makes the next call of m return err before it does anything else.
// Several calls queue up in order.
func (f *Fake) FailNext(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext[m] = append(f.failNext[m], err)
}

// Calls returns how many times m has been called, injected failures included.
func (f *Fake) Calls(m Method) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[m]
}

// SetUnreachable switches the backend off or on. While it is off, Command,
// Commands, Get and List return stored rows, Run records the command and
// returns it with an error wrapping ErrRuntimeUnavailable, and Output and the
// lifecycle calls fail with that error. A Read of a reader that is already
// open, a blocked one included, fails with it too.
func (f *Fake) SetUnreachable(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unreachable = v
	f.broadcast()
}

// Ping answers nil while the backend is reachable, and an error wrapping
// ErrRuntimeUnavailable while it is not (sandbox.Pinger).
func (f *Fake) Ping(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodPing); err != nil {
		return err
	}
	return f.backendErr()
}

// LoseInstance makes a running sandbox's compute instance disappear: the
// sandbox becomes suspended with SuspendInstanceLost and its running commands
// end lost. Other sandboxes are left alone.
func (f *Fake) LoseInstance(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	b := f.live(id)
	if b == nil {
		return sandbox.ErrSandboxNotFound
	}
	if b.sb.State != sandbox.StateRunning {
		return nil
	}
	f.suspend(b, sandbox.SuspendInstanceLost)
	return nil
}

// SuspendLeavingCommands marks a running sandbox suspended without ending its
// commands: speed's records stand so while a forced Suspend releases the
// compute instance, and after a release that failed. Resume makes the sandbox
// run again.
func (f *Fake) SuspendLeavingCommands(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	b := f.live(id)
	if b == nil {
		return sandbox.ErrSandboxNotFound
	}
	if b.sb.State == sandbox.StateRunning {
		f.markSuspended(b, sandbox.SuspendForced)
	}
	return nil
}

// live returns the undestroyed sandbox id or nil. The caller holds f.mu.
func (f *Fake) live(id string) *box {
	b, ok := f.sandboxes[id]
	if !ok || b.destroyed {
		return nil
	}
	return b
}

// suspend suspends b and ends its running commands lost. The caller holds
// f.mu.
func (f *Fake) suspend(b *box, reason sandbox.SuspendReason) {
	f.markSuspended(b, reason)
	for _, cid := range b.cmdIDs {
		if c := f.commands[cid]; c.cmd.State == sandbox.CommandRunning {
			f.finish(c, sandbox.ReasonLost, 0)
		}
	}
}

// markSuspended records b as suspended for reason. The caller holds f.mu.
func (f *Fake) markSuspended(b *box, reason sandbox.SuspendReason) {
	now := f.now()
	b.sb.State = sandbox.StateSuspended
	b.sb.SuspendReason = reason
	b.sb.SuspendedAt = &now
	b.sb.Published = nil
	b.sb.UpdatedAt = now
}

// Create creates a sandbox, or returns the one under the same key: a
// suspended one is resumed, and a different declaration (Env aside) is an
// ErrIdempotencyConflict.
func (f *Fake) Create(_ context.Context, d sandbox.Declaration) (sandbox.Sandbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCreate); err != nil {
		return sandbox.Sandbox{}, err
	}
	if err := f.backendErr(); err != nil {
		return sandbox.Sandbox{}, err
	}
	if d.IdempotencyKey != "" {
		for _, id := range f.order {
			b := f.sandboxes[id]
			if b.destroyed || b.sb.IdempotencyKey != d.IdempotencyKey {
				continue
			}
			if !sameDeclaration(b.sb, d) {
				return sandbox.Sandbox{}, fmt.Errorf("sandboxfake: key %q: %w", d.IdempotencyKey, sandbox.ErrIdempotencyConflict)
			}
			if b.sb.State == sandbox.StateSuspended {
				f.resume(b)
			}
			return cloneSandbox(b.sb), nil
		}
	}
	if d.Image == "" {
		return sandbox.Sandbox{}, fmt.Errorf("sandboxfake: image is empty: %w", sandbox.ErrInvalidRequest)
	}
	for _, m := range d.Mounts {
		if !strings.HasPrefix(m.Target, "/") {
			return sandbox.Sandbox{}, fmt.Errorf("sandboxfake: mount target %q is not absolute: %w", m.Target, sandbox.ErrInvalidRequest)
		}
	}
	f.nextID++
	now := f.now()
	b := &box{sb: sandbox.Sandbox{
		ID:             "sbx-" + strconv.Itoa(f.nextID),
		State:          sandbox.StateRunning,
		IdempotencyKey: d.IdempotencyKey,
		Image:          d.Image,
		User:           d.User,
		Mounts:         slices.Clone(d.Mounts),
		Ports:          slices.Clone(d.Ports),
		Limits:         d.Limits,
		Isolated:       d.Isolated,
		Calls:          d.Calls,
		Preparation:    clonePreparation(d.Preparation),
		Labels:         maps.Clone(d.Labels),
		CreatedAt:      now,
		UpdatedAt:      now,
	}}
	f.sandboxes[b.sb.ID] = b
	f.order = append(f.order, b.sb.ID)
	return cloneSandbox(b.sb), nil
}

func sameDeclaration(s sandbox.Sandbox, d sandbox.Declaration) bool {
	return s.Image == d.Image && s.User == d.User && s.Limits == d.Limits &&
		s.Isolated == d.Isolated && s.Calls == d.Calls &&
		slices.Equal(s.Mounts, d.Mounts) && slices.Equal(s.Ports, d.Ports) &&
		samePreparation(s.Preparation, d.Preparation) &&
		maps.Equal(s.Labels, d.Labels)
}

func clonePreparation(p sandbox.Preparation) sandbox.Preparation {
	if p.Passwd != nil {
		e := *p.Passwd
		p.Passwd = &e
	}
	p.Links = slices.Clone(p.Links)
	return p
}

func samePreparation(a, b sandbox.Preparation) bool {
	if (a.Passwd == nil) != (b.Passwd == nil) || (a.Passwd != nil && *a.Passwd != *b.Passwd) {
		return false
	}
	return slices.Equal(a.Links, b.Links)
}

func cloneSandbox(s sandbox.Sandbox) sandbox.Sandbox {
	s.Mounts = slices.Clone(s.Mounts)
	s.Ports = slices.Clone(s.Ports)
	s.Published = slices.Clone(s.Published)
	s.Labels = maps.Clone(s.Labels)
	s.Preparation = clonePreparation(s.Preparation)
	if s.SuspendedAt != nil {
		t := *s.SuspendedAt
		s.SuspendedAt = &t
	}
	return s
}

// Get returns the sandbox; an unknown or destroyed one is ErrSandboxNotFound.
func (f *Fake) Get(_ context.Context, id string) (sandbox.Sandbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodGet); err != nil {
		return sandbox.Sandbox{}, err
	}
	b := f.live(id)
	if b == nil {
		return sandbox.Sandbox{}, sandbox.ErrSandboxNotFound
	}
	return cloneSandbox(b.sb), nil
}

// List returns the undestroyed sandboxes whose labels contain every label of
// the query, oldest first.
func (f *Fake) List(_ context.Context, q sandbox.ListQuery) ([]sandbox.Sandbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodList); err != nil {
		return nil, err
	}
	var out []sandbox.Sandbox
	after := q.After == ""
	for _, id := range f.order {
		if !after {
			after = id == q.After
			continue
		}
		b := f.sandboxes[id]
		if b.destroyed || !hasLabels(b.sb.Labels, q.Labels) {
			continue
		}
		if q.Limit > 0 && len(out) >= q.Limit {
			break
		}
		out = append(out, cloneSandbox(b.sb))
	}
	return out, nil
}

func hasLabels(have, want map[string]string) bool {
	for k, v := range want {
		if got, ok := have[k]; !ok || got != v {
			return false
		}
	}
	return true
}

// Suspend suspends a running sandbox. Running commands refuse it with
// ErrCommandsRunning unless Force is set, which ends them lost. A suspended
// sandbox stays suspended.
func (f *Fake) Suspend(_ context.Context, id string, opts sandbox.SuspendOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodSuspend); err != nil {
		return err
	}
	b := f.live(id)
	if b == nil {
		return sandbox.ErrSandboxNotFound
	}
	if err := f.backendErr(); err != nil {
		return err
	}
	if b.sb.State == sandbox.StateSuspended {
		return nil
	}
	reason := sandbox.SuspendRequested
	if f.hasRunning(b) {
		if !opts.Force {
			return sandbox.ErrCommandsRunning
		}
		reason = sandbox.SuspendForced
	}
	f.suspend(b, reason)
	return nil
}

func (f *Fake) hasRunning(b *box) bool {
	for _, cid := range b.cmdIDs {
		if f.commands[cid].cmd.State == sandbox.CommandRunning {
			return true
		}
	}
	return false
}

// Resume makes a suspended sandbox run again; a running one stays running.
func (f *Fake) Resume(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodResume); err != nil {
		return err
	}
	b := f.live(id)
	if b == nil {
		return sandbox.ErrSandboxNotFound
	}
	if err := f.backendErr(); err != nil {
		return err
	}
	if b.sb.State == sandbox.StateSuspended {
		f.resume(b)
	}
	return nil
}

func (f *Fake) resume(b *box) {
	b.sb.State = sandbox.StateRunning
	b.sb.SuspendReason = ""
	b.sb.SuspendedAt = nil
	b.sb.UpdatedAt = f.now()
}

// Destroy ends the sandbox's commands as destroyed, after which the sandbox
// and its commands are not found. An unknown or destroyed sandbox succeeds.
func (f *Fake) Destroy(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodDestroy); err != nil {
		return err
	}
	b := f.live(id)
	if b == nil {
		return nil
	}
	if err := f.backendErr(); err != nil {
		return err
	}
	for _, cid := range b.cmdIDs {
		if c := f.commands[cid]; c.cmd.State == sandbox.CommandRunning {
			f.finish(c, sandbox.ReasonDestroyed, 0)
		}
	}
	b.destroyed = true
	b.sb.UpdatedAt = f.now()
	return nil
}

// Resize is not modelled.
func (f *Fake) Resize(context.Context, string, sandbox.TerminalSize) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodResize); err != nil {
		return err
	}
	return notModelled("Resize")
}

// WriteFile is not modelled.
func (f *Fake) WriteFile(_ context.Context, _, _ string, _ io.Reader, _ int64, _ sandbox.WriteOptions) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodWriteFile); err != nil {
		return err
	}
	return notModelled("WriteFile")
}

// ReadFile is not modelled.
func (f *Fake) ReadFile(_ context.Context, _, _ string) (io.ReadCloser, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodReadFile); err != nil {
		return nil, err
	}
	return nil, notModelled("ReadFile")
}

// RemoveFile is not modelled.
func (f *Fake) RemoveFile(_ context.Context, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodRemoveFile); err != nil {
		return err
	}
	return notModelled("RemoveFile")
}
