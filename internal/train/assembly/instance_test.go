package assembly_test

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/assembly"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/executor"
	"github.com/wangzw/deepflow/internal/train/internal/line"
	"github.com/wangzw/deepflow/internal/train/internal/service"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/port/porttest"
	"github.com/wangzw/deepflow/internal/train/steps"
)

const (
	tenantOne tenant.ID = "tenant-one"
	// tipT0 is the tip of main the tests start from.
	tipT0     = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	waitLimit = time.Minute
)

var epoch = time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)

// roster is a tenant roster of one active tenant; any other method panics on the nil Catalog.
type roster struct {
	tenant.Catalog
	t *testing.T
}

func (r *roster) List(context.Context) ([]tenant.Tenant, error) {
	return []tenant.Tenant{{ID: tenantOne, Status: tenant.StatusActive}}, nil
}

func (r *roster) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// logSink keeps, as JSON lines, the records of the loggers it gives; as a log.Logger it names each logger's module.
type logSink struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *logSink) logger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(s, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

func (s *logSink) Named(name string) *slog.Logger { return s.logger().With(log.ModuleAttrKey, name) }

func (*logSink) Redaction() log.Redaction { return noRules{} }

// records returns the records written so far.
func (s *logSink) records(t *testing.T) []map[string]any {
	t.Helper()
	s.mu.Lock()
	data := slices.Clone(s.buf.Bytes())
	s.mu.Unlock()
	var out []map[string]any
	for l := range bytes.Lines(data) {
		var r map[string]any
		if err := json.Unmarshal(l, &r); err != nil {
			t.Fatalf("a log line is not JSON: %v: %q", err, l)
		}
		out = append(out, r)
	}
	return out
}

// noWarnings fails t for each record written at level WARN or above.
func (s *logSink) noWarnings(t *testing.T) {
	t.Helper()
	for _, r := range s.records(t) {
		if r["level"] == slog.LevelWarn.String() || r["level"] == slog.LevelError.String() {
			t.Errorf("log record %v, want none at WARN or above", r)
		}
	}
}

type noRules struct{}

func (noRules) AddKeys(...string)              {}
func (noRules) AddPattern(string, log.Matcher) {}

// waitFor waits on w's change sequence until cond holds, failing t after waitLimit.
func waitFor(t *testing.T, ctx context.Context, w changeseq.Waiter, what string, cond func() bool) {
	t.Helper()
	wctx, cancel := context.WithTimeout(ctx, waitLimit)
	defer cancel()
	for {
		seen := w.ChangeSeq()
		if cond() {
			return
		}
		if _, err := w.WaitChange(wctx, seen); err != nil {
			t.Fatalf("waiting for %s: %v", what, err)
		}
	}
}

func newStore(t *testing.T, handle *gorm.DB) *store.Store {
	t.Helper()
	st, err := store.New(store.Config{DB: handle, Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	return st
}

// seedMain records main of project with the tip tipT0.
func seedMain(t *testing.T, ctx context.Context, st *store.Store, project ids.ProjectID) {
	t.Helper()
	err := st.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		return st.PutTarget(ctx, tx, store.TargetRecord{Project: project, Target: "main", Tip: tipT0, TargetExists: true})
	})
	if err != nil {
		t.Fatalf("seed main: %v", err)
	}
}

func actionsOf(t *testing.T, ctx context.Context, st *store.Store, project ids.ProjectID, kind train.ActionKind) []store.ActionRecord {
	t.Helper()
	rs, err := st.Actions(ctx, nil, store.ActionFilter{Projects: []ids.ProjectID{project}, Kinds: []train.ActionKind{kind}})
	if err != nil {
		t.Fatalf("read the %s records: %v", kind, err)
	}
	return rs
}

// running reports whether project has an unfinished record of kind and every unfinished record of kind or of a
// sweep of refs holds its command, so that a stop interrupts no write of one.
func running(t *testing.T, ctx context.Context, st *store.Store, project ids.ProjectID, kind train.ActionKind) bool {
	t.Helper()
	rs, err := st.Actions(ctx, nil, store.ActionFilter{
		Projects: []ids.ProjectID{project}, Kinds: []train.ActionKind{kind, train.ActionSweepRefs}, Unfinished: true,
	})
	if err != nil {
		t.Fatalf("read the unfinished %s records: %v", kind, err)
	}
	seen := false
	for _, r := range rs {
		if r.CommandID == "" {
			return false
		}
		seen = seen || r.Kind == kind
	}
	return seen
}

// observed reports whether the result of main's first observation was delivered: the round after it renewed the
// record for the next observation, due a poll interval later.
func observed(t *testing.T, ctx context.Context, st *store.Store, project ids.ProjectID) bool {
	t.Helper()
	rs := actionsOf(t, ctx, st, project, train.ActionReadTip)
	return len(rs) == 1 && rs[0].NextTryAt.After(epoch)
}

func entryOf(t *testing.T, ctx context.Context, st *store.Store, project ids.ProjectID, unit ids.ItemID) store.EntryRecord {
	t.Helper()
	es, err := st.Entries(ctx, nil, store.EntryFilter{
		Projects: []ids.ProjectID{project}, Units: []ids.ItemID{unit}, NewestFirst: true, Limit: 1,
	})
	if err != nil || len(es) != 1 {
		t.Fatalf("entries of %s = %+v, %v; want one", unit, es, err)
	}
	return es[0]
}

func submitRequest(project ids.ProjectID, unit ids.ItemID) train.SubmitRequest {
	return train.SubmitRequest{
		Project: project, Unit: unit, Approval: ids.New[ids.ApprovalID](), Target: "main", Priority: train.PriorityNormal,
		Range: train.CommitRange{
			From: "1111111111111111111111111111111111111111", To: "2222222222222222222222222222222222222222",
		},
		BuildLocation: "/srv/worktrees/" + string(unit),
	}
}

// fetchOutput is the standard output of a fetch of main that finds tipT0.
func fetchOutput(t *testing.T) []byte {
	t.Helper()
	out, err := json.Marshal(map[string]any{
		"schema": 1, "step": steps.Fetch, "outcome": steps.OutcomeOK, "build": "",
		"ref": "refs/remotes/origin/main", "commit": tipT0, "previous": "", "changed": true,
	})
	if err != nil {
		t.Fatalf("encode the fetch document: %v", err)
	}
	return out
}

// pairExec is a port.Exec in which a fetch ends at once with fetchOutput and every other step runs until the
// context of the read of its output ends.
func pairExec(t *testing.T) *porttest.Exec {
	out := fetchOutput(t)
	isFetch := func(id ids.CommandID) bool { return strings.HasPrefix(string(id), string(steps.Fetch)+"/") }
	return &porttest.Exec{
		ResumeProjectSandboxFunc: func(context.Context, ids.ProjectID) error { return nil },
		StartStepFunc: func(_ context.Context, q port.StepRequest) (port.StepStart, error) {
			return port.StepStart{Command: ids.CommandID(q.Args[0] + "/" + string(q.Key))}, nil
		},
		CommandFunc: func(context.Context, ids.CommandID) (port.CommandStatus, error) {
			return port.CommandStatus{State: port.CommandEnded, EndReason: port.EndExited, ConfirmedStarted: true, BackendReachable: true}, nil
		},
		ReadOutputFunc: func(ctx context.Context, q port.OutputRequest) (port.OutputChunk, error) {
			if !isFetch(q.Command) {
				<-ctx.Done()
				return port.OutputChunk{}, ctx.Err()
			}
			var data []byte
			if q.Stream == port.Stdout {
				data = out[min(q.Offset, int64(len(out))):]
			}
			return port.OutputChunk{Data: data, Next: q.Offset + int64(len(data)), Ended: true}, nil
		},
	}
}

// pairExternal is a port.External on which every project is registered and main is at tipT0 with its checks
// pending.
func pairExternal() *porttest.External {
	return &porttest.External{
		ProjectFunc: func(context.Context, *gorm.DB, ids.ProjectID) (port.ProjectInfo, error) {
			return port.ProjectInfo{MainClone: "/srv/main", Remote: "https://git.example.invalid/o/r.git"}, nil
		},
		BranchLinkFunc: func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, branch string) (string, error) {
			return "https://git.example.invalid/o/r/tree/" + branch, nil
		},
		BranchTipFunc: func(context.Context, ids.ProjectID, string) (port.Tip, error) {
			return port.Tip{Commit: tipT0, Exists: true}, nil
		},
		TipConclusionFunc: func(context.Context, ids.ProjectID, string, train.Commit) (port.Conclusion, error) {
			return port.Conclusion{State: port.ConclusionPending}, nil
		},
	}
}

// TestLinesAndExecutorAgree checks over the real lines and executor that a submit reaches a recorded fetch, that
// the executor runs it and hands its result to the line, and that the round that follows commits with it.
func TestLinesAndExecutorAgree(t *testing.T) {
	st := newStore(t, storetest.Open(t))
	x, ext, clk, rost := pairExec(t), pairExternal(), clocktest.New(epoch), &roster{t: t}
	actions, err := executor.New(executor.Config{Repo: st, Exec: x, External: ext, Clock: clk, Tenants: rost})
	if err != nil {
		t.Fatalf("executor.New: %v", err)
	}
	lines, err := line.New(line.Config{Store: st, Projects: ext, Roster: rost, Clock: clk, Actions: actions})
	if err != nil {
		t.Fatalf("line.New: %v", err)
	}
	svc, err := service.New(service.Config{Store: st, Lines: lines})
	if err != nil {
		t.Fatalf("service.New: %v", err)
	}
	logs := &logSink{}
	ctx := log.WithLogger(context.WithoutCancel(t.Context()), logs.logger())
	if err = lines.Start(ctx); err != nil {
		t.Fatalf("lines.Start: %v", err)
	}
	if err = actions.Start(ctx, lines); err != nil {
		t.Fatalf("executor.Start: %v", err)
	}
	t.Cleanup(func() {
		if stopErr := actions.Stop(ctx); stopErr != nil {
			t.Errorf("executor.Stop: %v", stopErr)
		}
		if stopErr := lines.Stop(ctx); stopErr != nil {
			t.Errorf("lines.Stop: %v", stopErr)
		}
		logs.noWarnings(t)
	})

	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	tctx := tenanttest.Enter(t, ctx, tenantOne)
	seedMain(t, tctx, st, project)
	if _, err = svc.Submit(tctx, submitRequest(project, unit)); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	fetches := actionsOf(t, tctx, st, project, train.ActionFetch)
	if len(fetches) != 1 {
		t.Fatalf("fetch records after Submit = %+v, want one", fetches)
	}
	waitFor(t, tctx, st, "the round after the fetch and its replay's command", func() bool {
		return running(t, tctx, st, project, train.ActionReplay)
	})
	fetches = actionsOf(t, tctx, st, project, train.ActionFetch)
	if len(fetches) != 1 || fetches[0].FinishedAt.IsZero() {
		t.Fatalf("fetch records once the replay runs = %+v, want the one fetch finished", fetches)
	}
	fetch := fetches[0]
	var started []port.StepRequest
	for _, c := range x.Calls() {
		if c.Method == "StartStep" {
			if q := c.Args[0].(port.StepRequest); q.Args[0] == string(steps.Fetch) {
				started = append(started, q)
			}
		}
	}
	if len(started) != 1 || started[0].Project != project ||
		fetch.CommandID != ids.CommandID(string(steps.Fetch)+"/"+string(started[0].Key)) {
		t.Errorf("fetches started = %+v, want the one whose command the record %s holds, %s", started, fetch.Key, fetch.CommandID)
	}
	replays := actionsOf(t, tctx, st, project, train.ActionReplay)
	e := entryOf(t, tctx, st, project, unit)
	if len(replays) != 1 || replays[0].Entry != fetch.Entry || e.Build == nil ||
		e.Build.Base != tipT0 || e.Build.Step != train.ActionReplay || e.Build.StepKey != replays[0].Key {
		t.Errorf("after the fetch: replays %+v, entry build %+v; want the entry's replay on base %s", replays, e.Build, tipT0)
	}
}

// instanceRig is an instance assembled over a test database, externaltest and exectest, with a project whose main
// is at tipT0 and whose dedicated sandbox runs.
type instanceRig struct {
	inst     *assembly.Instance
	store    *store.Store
	external *externaltest.Fake
	exec     *exectest.Fake
	logs     *logSink
	project  ids.ProjectID
	ctx      context.Context
}

func newInstanceRig(t *testing.T) *instanceRig {
	t.Helper()
	handle := storetest.Open(t)
	r := &instanceRig{
		store: newStore(t, handle), external: externaltest.New(), exec: exectest.New(), logs: &logSink{},
		project: ids.New[ids.ProjectID](),
	}
	r.ctx = tenanttest.Enter(t, log.WithLogger(context.WithoutCancel(t.Context()), r.logs.logger()), tenantOne)
	r.external.AddProject(external.Project{ID: r.project, Name: "repo", Root: "/projects/repo", DefaultBranch: "main"},
		"https://forge.example/o/repo.git")
	r.external.SetHead(r.project, "main", external.BranchHead{Head: tipT0, Exists: true})
	r.exec.AddProject(r.project)
	if _, err := r.exec.Sandboxes().Create(r.ctx, exec.CreateRequest{
		Key: "sandbox-key", Project: r.project, Kind: exec.KindDedicated, Declaration: exec.Declaration{Image: "img"},
	}); err != nil {
		t.Fatalf("create the dedicated sandbox: %v", err)
	}
	seedMain(t, r.ctx, r.store, r.project)
	inst, err := assembly.Assemble(assembly.Config{
		DB: handle, Roster: &roster{t: t}, Clock: clocktest.New(epoch),
		Projects: r.external, Materials: r.external, Checks: r.external, Branches: r.external,
		Sandboxes: r.exec.Sandboxes(), Commands: r.exec.Commands(), Credentials: r.exec.Credentials(),
	})
	if err != nil {
		t.Fatalf("Assemble: %v", err)
	}
	r.inst = inst
	t.Cleanup(func() {
		if stopErr := inst.Stop(r.ctx); stopErr != nil {
			t.Errorf("Stop: %v", stopErr)
		}
		r.logs.noWarnings(t)
	})
	return r
}

// TestAssembleNeedsEveryPart checks that Assemble refuses a configuration without any of its parts, naming each
// part missing and no other, and builds an instance from a whole one.
func TestAssembleNeedsEveryPart(t *testing.T) {
	names := []string{
		"DB", "Roster", "Clock", "Projects", "Materials", "Checks", "Branches", "Sandboxes", "Commands", "Credentials",
	}
	x, f := exectest.New(), externaltest.New()
	whole := assembly.Config{
		DB: storetest.Open(t), Roster: &roster{t: t}, Clock: clocktest.New(epoch),
		Projects: f, Materials: f, Checks: f, Branches: f,
		Sandboxes: x.Sandboxes(), Commands: x.Commands(), Credentials: x.Credentials(),
	}
	if inst, err := assembly.Assemble(whole); err != nil || inst == nil {
		t.Fatalf("Assemble(whole) = %v, %v; want an instance", inst, err)
	}
	named := func(err error, name string) bool {
		return err != nil && strings.Contains(err.Error(), "Config."+name)
	}
	if _, err := assembly.Assemble(assembly.Config{}); err == nil {
		t.Fatal("Assemble(Config{}) succeeded")
	} else {
		for _, n := range names {
			if !named(err, n) {
				t.Errorf("Assemble(Config{}) = %v, want it to name Config.%s", err, n)
			}
		}
	}
	for _, n := range names {
		c := whole
		switch n {
		case "DB":
			c.DB = nil
		case "Roster":
			c.Roster = nil
		case "Clock":
			c.Clock = nil
		case "Projects":
			c.Projects = nil
		case "Materials":
			c.Materials = nil
		case "Checks":
			c.Checks = nil
		case "Branches":
			c.Branches = nil
		case "Sandboxes":
			c.Sandboxes = nil
		case "Commands":
			c.Commands = nil
		case "Credentials":
			c.Credentials = nil
		}
		inst, err := assembly.Assemble(c)
		if inst != nil || !named(err, n) {
			t.Errorf("Assemble without %s = %v, %v; want an error naming it", n, inst, err)
			continue
		}
		for _, other := range names {
			if other != n && named(err, other) {
				t.Errorf("Assemble without %s = %v, which names Config.%s too", n, err, other)
			}
		}
	}
}

// TestViewsOverRealLoader checks that, once a submitted unit's fetch has run in exec and its result is delivered,
// the instance's train view and entry say what core.Explain says of the states the line's loader reads.
func TestViewsOverRealLoader(t *testing.T) {
	r := newInstanceRig(t)
	if err := r.inst.Start(r.ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	unit := ids.New[ids.ItemID]()
	if _, err := r.inst.Submit(r.ctx, submitRequest(r.project, unit)); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	var fetch store.ActionRecord
	waitFor(t, r.ctx, r.inst, "the fetch's command", func() bool {
		fs := actionsOf(t, r.ctx, r.store, r.project, train.ActionFetch)
		if len(fs) == 1 && fs[0].CommandID != "" {
			fetch = fs[0]
			return true
		}
		return false
	})
	if err := r.exec.AppendOutput(fetch.CommandID, exec.Stdout, fetchOutput(t)); err != nil {
		t.Fatalf("AppendOutput: %v", err)
	}
	if err := r.exec.Finish(fetch.CommandID, 0); err != nil {
		t.Fatalf("Finish: %v", err)
	}
	waitFor(t, r.ctx, r.inst, "the replay's command and main's first observation", func() bool {
		return running(t, r.ctx, r.store, r.project, train.ActionReplay) && observed(t, r.ctx, r.store, r.project)
	})

	loader, err := line.NewLoader(r.store)
	if err != nil {
		t.Fatalf("line.NewLoader: %v", err)
	}
	var states []core.State
	var view train.TrainView
	var detail train.EntryDetail
	err = r.store.ReadOnly(r.ctx, func(tx *gorm.DB) error {
		var readErr error
		if states, readErr = loader.Branches(r.ctx, tx, r.project); readErr != nil {
			return readErr
		}
		if view, readErr = r.inst.TrainView(r.ctx, tx, r.project); readErr != nil {
			return readErr
		}
		detail, readErr = r.inst.Entry(r.ctx, tx, r.project, unit)
		return readErr
	})
	if err != nil || len(states) != 1 || len(view.Branches) != 1 {
		t.Fatalf("states %+v, view %+v, %v; want main alone", states, view, err)
	}
	x := core.Explain(states[0])
	if b := view.Branches[0]; b.Target != string(states[0].Branch.Name) || b.NextBase != train.Commit(x.NextBase) {
		t.Errorf("branch %s with next base %s, want %s with %s", b.Target, b.NextBase, states[0].Branch.Name, x.NextBase)
	}
	ex, ok := x.Entries[core.SequenceNumber(detail.Seq)]
	if !ok || len(detail.Waits) != len(ex.Waits) || len(ex.Waits) == 0 {
		t.Fatalf("entry %d waits %+v, explanation %+v; want the same waits, at least one", detail.Seq, detail.Waits, ex)
	}
	for i, w := range ex.Waits {
		got := detail.Waits[i]
		if string(got.On) != strings.ReplaceAll(string(w.On), "_", "-") || got.Action != string(w.Action) {
			t.Errorf("wait %d = %+v, want one on %s %s", i, got, w.On, w.Action)
		}
	}
	queued := slices.Index(x.Queue, core.SequenceNumber(detail.Seq)) + 1
	if detail.QueuePosition != queued || (detail.Waiting == nil) != (ex.Reason == "") {
		t.Errorf("entry at %d waiting %+v, want at %d with reason %q", detail.QueuePosition, detail.Waiting, queued, ex.Reason)
	}
}

// TestInstanceKinds checks that the instance delivers the nine query kinds of train and that they read what the
// instance wrote.
func TestInstanceKinds(t *testing.T) {
	r := newInstanceRig(t)
	unit := ids.New[ids.ItemID]()
	if _, err := r.inst.Submit(r.ctx, submitRequest(r.project, unit)); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	var source querykind.Source = r.inst
	kinds := source.Kinds()
	var names []string
	byName := map[string]querykind.Kind{}
	for _, k := range kinds {
		names = append(names, k.Descriptor().Name)
		byName[k.Descriptor().Name] = k
	}
	want := []string{
		"train.action", "train.base_check", "train.entry", "train.event", "train.period", "train.project",
		"train.report", "train.segment", "train.view",
	}
	if !slices.Equal(names, want) {
		t.Fatalf("kinds = %v, want %v", names, want)
	}
	for _, n := range want {
		if _, err := byName[n].List(r.ctx, nil, querykind.ListRequest{Limit: 10}); err != nil {
			t.Errorf("%s List: %v", n, err)
		}
	}
	for _, n := range []string{"train.project", "train.entry", "train.view"} {
		page, err := byName[n].List(r.ctx, nil, querykind.ListRequest{Limit: 10})
		if err != nil || page.Total != 1 {
			t.Errorf("%s List = %+v, %v; want the one record the submit wrote", n, page, err)
		}
	}
	rec, err := byName["train.view"].Get(r.ctx, nil, string(r.project))
	if err != nil {
		t.Fatalf("train.view Get: %v", err)
	}
	data, err := json.Marshal(rec)
	if err != nil || !strings.Contains(string(data), string(unit)) {
		t.Errorf("train.view record %s, %v; want it to show the unit %s", data, err, unit)
	}
}
