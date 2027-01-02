package sessions

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun"
	"github.com/wangzw/deepflow/internal/flow/internal/steprun/stepruntest"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

const (
	retryMin = 10 * time.Second
	retryMax = 80 * time.Second

	testRoot    = "/srv/project"
	testRemote  = "https://git.example/project.git"
	testTarget  = "main"
	testDefault = "trunk"
	testImage   = "registry.example/sandbox:1"
	testTimeout = 7 * time.Minute
	testCommit  = "0123456789abcdef0123456789abcdef01234567"
)

var (
	t0          = time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)
	testProject = ids.New[ids.ProjectID]()
	testUnit    = ids.New[ids.ItemID]()
	testTask    = ids.New[ids.ItemID]()
	testReport  = ids.New[ids.ReportID]()
	newSession  = ids.New[ids.SessionID]()
	newRun      = ids.New[ids.RunID]()
)

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, t.Context(), "tenant-a")
}

// newAgent returns an agent double whose Start and Resume begin newSession
// and newRun, and whose session has no runs.
func newAgent() *porttest.Agent {
	return &porttest.Agent{
		StartFunc: func(context.Context, port.StartSession) (port.SessionStarted, error) {
			return port.SessionStarted{Session: newSession, Run: newRun}, nil
		},
		ResumeFunc: func(_ context.Context, req port.ResumeSession) (port.SessionStarted, error) {
			return port.SessionStarted{Session: req.Session, Run: newRun}, nil
		},
		RunsFunc: func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return nil, nil },
	}
}

// keyedAgent is an agent double that, as agent does, starts one session or
// run per key and answers a repeated key with what it started under it; the
// session's runs are what runs returns.
type keyedAgent struct {
	*porttest.Agent

	mu   sync.Mutex
	held map[ids.IdempotencyKey]port.SessionStarted
}

func newKeyedAgent(runs func() []port.RunInfo) *keyedAgent {
	k := &keyedAgent{held: map[ids.IdempotencyKey]port.SessionStarted{}}
	k.Agent = &porttest.Agent{
		StartFunc: func(_ context.Context, req port.StartSession) (port.SessionStarted, error) {
			return k.hold(req.Key, ids.New[ids.SessionID]()), nil
		},
		ResumeFunc: func(_ context.Context, req port.ResumeSession) (port.SessionStarted, error) {
			return k.hold(req.Key, req.Session), nil
		},
		RunsFunc: func(context.Context, *gorm.DB, port.RunQuery) ([]port.RunInfo, error) { return runs(), nil },
	}
	return k
}

func (k *keyedAgent) hold(key ids.IdempotencyKey, session ids.SessionID) port.SessionStarted {
	k.mu.Lock()
	defer k.mu.Unlock()
	if got, ok := k.held[key]; ok {
		return got
	}
	got := port.SessionStarted{Session: session, Run: ids.New[ids.RunID]()}
	k.held[key] = got
	return got
}

// started returns how many runs the agent started.
func (k *keyedAgent) started() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return len(k.held)
}

// planCopy returns the path and content of the copy of plan version v that
// the default ledger names.
func planCopy(v int) (path, content string) {
	content = fmt.Sprintf("plan version %d", v)
	sum := sha256.Sum256([]byte(content))
	return ".workflow/versions/" + hex.EncodeToString(sum[:]) + "/plan.md", content
}

// env is a Starter's world: every double a Config takes, with defaults a
// start of any purpose passes through.
type env struct {
	agent    *porttest.Agent
	clock    *clocktest.Manual
	files    *porttest.Exec
	ledger   *porttest.Ledger
	external *porttest.External
	records  *fakeRecords
	steps    *stepruntest.Fake
	creds    *fakeCredentials
	hooks    map[core.RunPurpose]StartHook
	sources  map[core.RunPurpose][]MaterialSource
	// targets maps each task to its target branch.
	targets map[ids.ItemID]string

	mu      sync.Mutex
	written map[string]string
}

// newEnv returns the default world: plan versions 1 to 3 of testUnit with
// matching copies, testTask on testTarget, a policy with testImage and
// testTimeout, no grant or directive, checkouts that succeed and no
// credential.
func newEnv(t *testing.T) *env {
	t.Helper()
	doc, err := json.Marshal(flow.Policy{Image: testImage, StepTimeout: testTimeout})
	if err != nil {
		t.Fatal(err)
	}
	e := &env{
		agent: newAgent(), clock: clocktest.New(t0),
		records: &fakeRecords{policies: []store.Policy{{Project: testProject, Document: doc}}},
		steps:   &stepruntest.Fake{RunFunc: checkoutDone(true)},
		creds:   &fakeCredentials{},
		targets: map[ids.ItemID]string{testTask: testTarget},
		written: map[string]string{},
	}
	var versions []port.PlanVersion
	copies := map[string]string{}
	for v := 1; v <= 3; v++ {
		p, c := planCopy(v)
		sum := sha256.Sum256([]byte(c))
		versions = append(versions, port.PlanVersion{Version: v, CopyPath: p, Digest: hex.EncodeToString(sum[:])})
		copies[p] = c
	}
	e.files = &porttest.Exec{
		ReadFileFunc: func(_ context.Context, ref port.FileRef) ([]byte, error) {
			if c, ok := copies[ref.Path]; ok {
				return []byte(c), nil
			}
			return nil, port.ErrFileNotFound
		},
		WriteFileFunc: func(_ context.Context, ref port.FileRef, data []byte) error {
			e.mu.Lock()
			defer e.mu.Unlock()
			e.written[ref.Path] = string(data)
			return nil
		},
	}
	e.ledger = &porttest.Ledger{
		UnitsFunc: func(_ context.Context, _ *gorm.DB, units []ids.ItemID) ([]port.UnitValues, error) {
			var out []port.UnitValues
			for _, u := range units {
				out = append(out, port.UnitValues{ID: u, Project: testProject, Task: testTask, Versions: versions, Current: 3})
			}
			return out, nil
		},
		TasksFunc: func(_ context.Context, _ *gorm.DB, tasks []ids.ItemID) ([]port.TaskValues, error) {
			var out []port.TaskValues
			for _, id := range tasks {
				out = append(out, port.TaskValues{ID: id, Project: testProject, TargetBranch: e.targets[id]})
			}
			return out, nil
		},
	}
	e.external = &porttest.External{
		ProjectFunc: func(context.Context, *gorm.DB, ids.ProjectID) (port.ProjectInfo, error) {
			return port.ProjectInfo{ID: testProject, Root: testRoot, DefaultBranch: testDefault}, nil
		},
		RemoteURLFunc: func(context.Context, *gorm.DB, ids.ProjectID) (string, error) { return testRemote, nil },
	}
	return e
}

func (e *env) config() Config {
	return Config{
		Agent: e.agent, Clock: e.clock, RetryMin: retryMin, RetryMax: retryMax,
		Recheck: func(*core.Snapshot, core.Action) (bool, error) { return true, nil },
		Files:   e.files, Ledger: e.ledger, External: e.external, Records: e.records, Steps: e.steps,
		Hooks: e.hooks, Materials: e.sources, Credentials: e.creds,
	}
}

func (e *env) starter(t *testing.T) *Starter {
	t.Helper()
	s, err := New(e.config())
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// start runs Start for b on the action of its purpose's kind, as its first
// execution.
func (e *env) start(t *testing.T, b core.SessionBrief) (core.SessionStarted, *core.ActionOutcome, error) {
	t.Helper()
	return e.starter(t).Start(tenantCtx(t), action(t, b.Purpose.StartKind(), b), core.Execution{Key: execKey, Attempt: 1}, b)
}

// message returns the message of the only start or resume agent got.
func (e *env) message(t *testing.T) string {
	t.Helper()
	var msgs []string
	for _, r := range calls[port.StartSession](e.agent, "Start") {
		msgs = append(msgs, r.Message)
	}
	for _, r := range calls[port.ResumeSession](e.agent, "Resume") {
		msgs = append(msgs, r.Message)
	}
	if len(msgs) != 1 {
		t.Fatalf("%d starts and resumes, want 1", len(msgs))
	}
	return msgs[0]
}

func (e *env) writtenFiles() map[string]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return maps.Clone(e.written)
}

func newStarter(t *testing.T, a *porttest.Agent, clk *clocktest.Manual) *Starter {
	t.Helper()
	e := newEnv(t)
	e.agent, e.clock = a, clk
	return e.starter(t)
}

// checkoutDone returns a step runner that moves every checkout to testCommit,
// fetched or not.
func checkoutDone(fetched bool) func(context.Context, steprun.Request) (steprun.Result, error) {
	return func(_ context.Context, req steprun.Request) (steprun.Result, error) {
		q := req.Step.(steps.CheckoutRequest)
		return steprun.Result{
			Project: req.Project, Step: steps.Checkout, Ending: steprun.EndResult,
			Document: &steps.Document{
				Schema: 1, Step: steps.Checkout, Outcome: steps.OutcomeOK,
				Checkout: &steps.CheckoutResult{Target: q.Target, Path: q.Checkout, Commit: testCommit, Fetched: fetched},
			},
		}, nil
	}
}

// recordsCall is one call of fakeRecords: the method, its transaction and its
// filter.
type recordsCall struct {
	method string
	tx     *gorm.DB
	filter any
}

// fakeRecords is a double of Records over fixed rows of testProject. Grants
// keeps the grants in force at ValidAt as the store does; err, when set, is
// returned by the method it names.
type fakeRecords struct {
	grants     []store.Grant
	directives []store.Directive
	policies   []store.Policy
	worktrees  []store.Worktree
	batches    []store.PlanBatch
	entries    []store.DispatchEntry
	err        map[string]error

	mu    sync.Mutex
	calls []recordsCall
}

func (r *fakeRecords) enter(method string, tx *gorm.DB, filter any) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, recordsCall{method, tx, filter})
	return r.err[method]
}

func (r *fakeRecords) called(method string) []recordsCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(r.calls), func(c recordsCall) bool { return c.method != method })
}

func (r *fakeRecords) Grants(_ context.Context, tx *gorm.DB, f store.GrantFilter) ([]store.Grant, error) {
	if err := r.enter("Grants", tx, f); err != nil {
		return nil, err
	}
	return slices.DeleteFunc(slices.Clone(r.grants), func(g store.Grant) bool {
		at := f.ValidAt
		return at != nil && ((g.RevokedAt != nil && !g.RevokedAt.After(*at)) || (g.ExpiresAt != nil && !g.ExpiresAt.After(*at)))
	}), nil
}

func (r *fakeRecords) Directives(_ context.Context, tx *gorm.DB, f store.DirectiveFilter) ([]store.Directive, error) {
	return r.directives, r.enter("Directives", tx, f)
}

func (r *fakeRecords) Policies(_ context.Context, tx *gorm.DB, projects []ids.ProjectID) ([]store.Policy, error) {
	return r.policies, r.enter("Policies", tx, projects)
}

func (r *fakeRecords) Worktrees(_ context.Context, tx *gorm.DB, f store.UnitFilter) ([]store.Worktree, error) {
	return r.worktrees, r.enter("Worktrees", tx, f)
}

func (r *fakeRecords) PlanBatches(_ context.Context, tx *gorm.DB, f store.BatchFilter) ([]store.PlanBatch, error) {
	return r.batches, r.enter("PlanBatches", tx, f)
}

func (r *fakeRecords) DispatchEntries(_ context.Context, tx *gorm.DB, f store.DispatchFilter) ([]store.DispatchEntry, error) {
	return r.entries, r.enter("DispatchEntries", tx, f)
}

// credentialsCall is one call of fakeCredentials.
type credentialsCall struct {
	project ids.ProjectID
	unit    ids.ItemID
	at      time.Time
}

// fakeCredentials is a double of CredentialSource answering hand, withheld
// and err.
type fakeCredentials struct {
	hand, withheld []string
	err            error

	mu    sync.Mutex
	calls []credentialsCall
}

func (c *fakeCredentials) Credentials(_ context.Context, project ids.ProjectID, unit ids.ItemID, at time.Time) ([]string, []string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, credentialsCall{project, unit, at})
	return c.hand, c.withheld, c.err
}

func (c *fakeCredentials) called() []credentialsCall {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.calls)
}

// action returns the action of kind on its object carrying b.
func action(t *testing.T, kind core.ActionKind, b core.SessionBrief) core.Action {
	t.Helper()
	raw, err := json.Marshal(b)
	if err != nil {
		t.Fatal(err)
	}
	a := core.Action{Kind: kind, Project: testProject, Key: "start/1", Payload: raw}
	switch kind.Props().Object {
	case core.ObjectUnit:
		a.Object = core.ObjectRef{Kind: core.ObjectUnit, ID: string(testUnit)}
	case core.ObjectTask:
		a.Object = core.ObjectRef{Kind: core.ObjectTask, ID: string(testTask)}
	case core.ObjectReport:
		a.Object = core.ObjectRef{Kind: core.ObjectReport, ID: string(testReport)}
	default:
		a.Object = core.ObjectRef{Kind: core.ObjectProject}
	}
	return a
}

// calls returns the arguments of agent's calls of method, in order.
func calls[T any](a *porttest.Agent, method string) []T {
	var out []T
	for _, c := range a.Calls() {
		if c.Method == method {
			out = append(out, c.Args[0].(T))
		}
	}
	return out
}

// ended is a run of session that ended at at with an outcome of kind.
func ended(session ids.SessionID, at time.Time, kind port.OutcomeKind) port.RunInfo {
	return port.RunInfo{
		ID: ids.New[ids.RunID](), Session: session, StartedAt: at.Add(-time.Minute), EndedAt: at,
		Outcome: &port.Outcome{Kind: kind},
	}
}
