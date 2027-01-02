// Package exectest is an in-memory double of the exec interfaces for the tests of the modules that call
// exec through an adapter. It follows the contract of package exec with no backend: a command that is
// not queued starts at once and is confirmed, and output, gaps and ends come from the test. It does not
// check the tenant in the context.
//
// The five interfaces of package exec cannot all be methods of one type (Sandboxes, Commands and
// CredentialUses each have a List with a different signature), so Fake hands them out through
// Sandboxes, Commands, Files, Credentials and CredentialUses, each returning the interface of the
// same name. An adapter takes its exec interface from the matching accessor. The other methods of
// Fake are the controls and the inspection of the test.
package exectest

import (
	"errors"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var (
	_ exec.Sandboxes      = sandboxesView{}
	_ exec.Commands       = commandsView{}
	_ exec.Files          = filesView{}
	_ exec.Credentials    = credentialsView{}
	_ exec.CredentialUses = usesView{}
)

// Method names a method of the exec interfaces for FailNext and Calls.
type Method string

// The methods of the exec interfaces.
const (
	MethodCreate             Method = "Sandboxes.Create"
	MethodResume             Method = "Sandboxes.Resume"
	MethodSuspend            Method = "Sandboxes.Suspend"
	MethodDestroy            Method = "Sandboxes.Destroy"
	MethodDestroyDedicated   Method = "Sandboxes.DestroyDedicated"
	MethodListSandboxes      Method = "Sandboxes.List"
	MethodStart              Method = "Commands.Start"
	MethodGet                Method = "Commands.Get"
	MethodListCommands       Method = "Commands.List"
	MethodReadOutput         Method = "Commands.ReadOutput"
	MethodWriteStdin         Method = "Commands.WriteStdin"
	MethodCloseStdin         Method = "Commands.CloseStdin"
	MethodCancel             Method = "Commands.Cancel"
	MethodWriteFile          Method = "Files.WriteFile"
	MethodReadFile           Method = "Files.ReadFile"
	MethodListDir            Method = "Files.ListDir"
	MethodReadSessionRecord  Method = "Files.ReadSessionRecord"
	MethodListSessionRecords Method = "Files.ListSessionRecords"
	MethodCheckDirectory     Method = "Files.CheckDirectory"
	MethodCheck              Method = "Credentials.Check"
	MethodDeclareVariables   Method = "Credentials.DeclareVariables"
	MethodCheckName          Method = "Credentials.CheckName"
	MethodListCredentialUses Method = "CredentialUses.List" //nolint:gosec // G101: a method name, not a credential
)

// Option configures a Fake.
type Option func(*Fake)

// WithClock sets the clock; the default is time.Now.
func WithClock(now func() time.Time) Option {
	return func(f *Fake) { f.now = now }
}

// Fake is the in-memory double. It is safe for concurrent use.
type Fake struct {
	mu  sync.Mutex
	now func() time.Time
	// changed is closed and replaced on every change, to wake blocked readers.
	changed chan struct{}

	unreachable    bool
	nextStartUnkn  int
	failures       map[Method][]error
	calls          []Method
	projects       map[ids.ProjectID]bool
	backendCounter int

	sandboxes []*sandboxRec
	foreign   []exec.ListedSandbox
	commands  []*commandRec

	files             map[string]*fileRec
	rootsMissing      map[ids.ProjectID]bool
	sessionRecords    map[string]*fileRec
	sessionDirMissing bool
	symlinks          map[string]bool
	notAllowed        map[string]bool
	dirVerdicts       map[string]error

	credentialReasons map[string]exec.MissingReason
	declared          map[string]declaration
	uses              map[ids.SandboxID][]exec.CredentialUse
}

type declaration struct {
	names, prefixes []string
}

// New returns an empty Fake.
func New(opts ...Option) *Fake {
	f := &Fake{
		now:               time.Now,
		changed:           make(chan struct{}),
		failures:          map[Method][]error{},
		projects:          map[ids.ProjectID]bool{},
		files:             map[string]*fileRec{},
		rootsMissing:      map[ids.ProjectID]bool{},
		sessionRecords:    map[string]*fileRec{},
		symlinks:          map[string]bool{},
		notAllowed:        map[string]bool{},
		dirVerdicts:       map[string]error{},
		credentialReasons: map[string]exec.MissingReason{},
		declared:          map[string]declaration{},
		uses:              map[ids.SandboxID][]exec.CredentialUse{},
	}
	for _, o := range opts {
		o(f)
	}
	return f
}

// Sandboxes returns the exec.Sandboxes view of the Fake.
func (f *Fake) Sandboxes() exec.Sandboxes { return sandboxesView{f} }

// Commands returns the exec.Commands view of the Fake.
func (f *Fake) Commands() exec.Commands { return commandsView{f} }

// Files returns the exec.Files view of the Fake. As in the host implementation, where the first write
// creates the service-level fixed directory, that directory exists from the first file WriteFile or
// SeedFile stores in it, and listing its root before then reports exec.ErrFileNotFound. A project's
// root exists unless SetProjectRootMissing says otherwise.
func (f *Fake) Files() exec.Files { return filesView{f} }

// Credentials returns the exec.Credentials view of the Fake.
func (f *Fake) Credentials() exec.Credentials { return credentialsView{f} }

// CredentialUses returns the exec.CredentialUses view of the Fake.
func (f *Fake) CredentialUses() exec.CredentialUses { return usesView{f} }

// notify wakes every blocked reader; the caller holds f.mu.
func (f *Fake) notify() {
	close(f.changed)
	f.changed = make(chan struct{})
}

// enter logs a call and returns the injected error for it, if any; the caller holds f.mu.
func (f *Fake) enter(m Method) error {
	f.calls = append(f.calls, m)
	q := f.failures[m]
	if len(q) == 0 {
		return nil
	}
	f.failures[m] = q[1:]
	return q[0]
}

// FailNext makes the next call of m, after its request is validated, return err. Calls queue up.
func (f *Fake) FailNext(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failures[m] = append(f.failures[m], err)
}

// SetBackendUnreachable sets whether the sandbox backend can be reached. While it cannot, Sandboxes.List,
// the lifecycle calls, standard input and cancel report exec.ErrBackendUnavailable, and
// CommandInfo.BackendReachable is false.
func (f *Fake) SetBackendUnreachable(v bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.unreachable = v
}

// NextStartUnknown makes the next accepted Start leave its outcome unknown; ResolveUnknown settles it.
func (f *Fake) NextStartUnknown() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.nextStartUnkn++
}

// AddProject registers a project.
func (f *Fake) AddProject(id ids.ProjectID) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.projects[id] = true
}

// Calls returns the methods called so far, in order.
func (f *Fake) Calls() []Method {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

var errUnknownID = errors.New("exectest: unknown id")

func cloneMap(m map[string]string) map[string]string {
	if m == nil {
		return nil
	}
	return maps.Clone(m)
}

func cloneTime(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	c := *t
	return &c
}

func cloneInt(i *int) *int {
	if i == nil {
		return nil
	}
	c := *i
	return &c
}
