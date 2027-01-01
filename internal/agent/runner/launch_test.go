package runner

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/fstest"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
	"github.com/wangzw/deepflow/internal/agent/transcript"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Directories of the launch tests' project.
const (
	launchRoot   = "/srv/p/root"
	launchMemory = "/srv/p/memory"
)

// seqStore also logs the launch's store writes in the exec fake's call log
// and runs the rig's beforeSetSandbox, when set, before SetSandbox.
type seqStore struct {
	*storeFake
	g *launchRig
}

func (s seqStore) BeginRun(ctx context.Context, in port.BeginRun) (port.BegunRun, error) {
	mark(ctx, s.g.exec, "BeginRun")
	return s.storeFake.BeginRun(ctx, in)
}

func (s seqStore) SetSandbox(ctx context.Context, session ids.SessionID, sandbox ids.SandboxID) error {
	mark(ctx, s.g.exec, "SetSandbox")
	if s.g.beforeSetSandbox != nil {
		s.g.beforeSetSandbox(session)
	}
	return s.storeFake.SetSandbox(ctx, session, sandbox)
}

func (s seqStore) RecordCommand(ctx context.Context, run ids.RunID, cmd ids.CommandID, reason string) error {
	mark(ctx, s.g.exec, "RecordCommand")
	return s.storeFake.RecordCommand(ctx, run, cmd, reason)
}

// seqCreds also logs credential creations in the exec fake's call log.
type seqCreds struct {
	*credFake
	log *execFake
}

func (c seqCreds) Create(ctx context.Context, s credential.Spec) (credential.Credential, error) {
	mark(ctx, c.log, "CreateCredential")
	return c.credFake.Create(ctx, s)
}

// loseToken has creds, when not nil, lose the token credential of spec's run.
func loseToken(ctx context.Context, creds *credFake, spec port.CommandSpec) {
	if creds != nil {
		t, _ := tenant.FromContext(ctx)
		creds.lose(t, tokenCredentialName(spec.Run))
	}
}

// tokenMissingExec reports the run token's own name missing at the first
// StartCommand, after lose, when not nil, has lost the token credential.
type tokenMissingExec struct {
	*execFake
	once *sync.Once
	lose *credFake
}

func (e tokenMissingExec) StartCommand(ctx context.Context, spec port.CommandSpec) (port.CommandStart, error) {
	refuse := false
	e.once.Do(func() { refuse = true })
	if !refuse {
		return e.execFake.StartCommand(ctx, spec)
	}
	loseToken(ctx, e.lose, spec)
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.record(ctx, "StartCommand", spec)
	return port.CommandStart{}, &port.StartRefusedError{
		Reason: agent.NotStartedCredentialsMissing, Missing: []string{tokenVariable(spec.Run)},
	}
}

// tokenNeverDeliveredExec reports the run token's own name and extra missing
// at every StartCommand, each time after lose, when not nil, has lost the
// token credential.
type tokenNeverDeliveredExec struct {
	*execFake
	extra []string
	lose  *credFake
}

func (e tokenNeverDeliveredExec) StartCommand(ctx context.Context, spec port.CommandSpec) (port.CommandStart, error) {
	loseToken(ctx, e.lose, spec)
	e.mu.Lock()
	defer e.mu.Unlock()
	_ = e.record(ctx, "StartCommand", spec)
	return port.CommandStart{}, &port.StartRefusedError{
		Reason: agent.NotStartedCredentialsMissing, Missing: append([]string{tokenVariable(spec.Run)}, e.extra...),
	}
}

// startHookExec runs hook after each StartCommand, before the launch gets
// exec's answer.
type startHookExec struct {
	*execFake
	hook func(run ids.RunID)
}

func (e startHookExec) StartCommand(ctx context.Context, spec port.CommandSpec) (port.CommandStart, error) {
	cs, err := e.execFake.StartCommand(ctx, spec)
	e.hook(spec.Run)
	return cs, err
}

// launchRig is a rig with a known project whose Runner logs the launch's
// steps in the exec fake's call log.
type launchRig struct {
	*rig
	project ids.ProjectID
	item    ids.ItemID
	// beforeSetSandbox runs on the launching goroutine.
	beforeSetSandbox func(session ids.SessionID)
}

func newLaunchRig(t *testing.T, adjust ...func(*Config)) *launchRig {
	t.Helper()
	g := &launchRig{rig: newRig(t), project: ids.New[ids.ProjectID](), item: ids.New[ids.ItemID]()}
	g.external.addProject(g.project, port.ProjectDirs{Root: launchRoot, Memory: launchMemory}, "platform of the project")
	g.external.addProject("", port.ProjectDirs{}, "platform of the host")
	cfg := g.config()
	cfg.Store, cfg.Credentials = seqStore{g.store, g}, seqCreds{g.creds, g.exec}
	for _, f := range adjust {
		f(&cfg)
	}
	r, err := New(cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	g.r = r
	t.Cleanup(func() { _ = r.Close() })
	return g
}

// request is a start request of kind; an assistant is the global one.
func (g *launchRig) request(key string, kind agent.SessionKind, creds ...string) agent.StartRequest {
	owner := agent.Owner{Project: g.project, Item: g.item}
	if kind == agent.KindAssistant {
		owner = agent.Owner{Conversation: ids.New[ids.ConversationID]()}
	}
	return agent.StartRequest{
		Key: ids.IdempotencyKey(key), Kind: kind, Owner: owner, Message: "do the work",
		AllowedKinds: []string{"work-item-report"}, Credentials: creds,
	}
}

func resumeRequest(key string, session ids.SessionID, creds ...string) agent.ResumeRequest {
	return agent.ResumeRequest{
		Key: ids.IdempotencyKey(key), Session: session, Message: "go on",
		AllowedKinds: []string{"work-item-report"}, Credentials: creds,
	}
}

func (g *launchRig) start(t *testing.T, req agent.StartRequest) agent.Started {
	t.Helper()
	st, err := g.r.Start(g.ctx, req)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	return st
}

// finish ends the command of st's run and waits until the end procedure has
// suspended or destroyed the session's sandbox, its last step.
func (g *launchRig) finish(t *testing.T, st agent.Started) {
	t.Helper()
	rec, _ := g.store.runOf(st.Run)
	g.exec.endCommand(t, rec.rec.CommandID, port.EndExited, exitCode(0))
	sandbox := sessionOf(t, g.rig, st.Session).SandboxID
	g.exec.await(t, "the end procedure's sandbox step", func() bool {
		s := g.exec.sandboxState[sandbox]
		return s == sandboxSuspended || s == sandboxDestroyed
	})
}

// order returns the launch's steps in call order.
func (g *launchRig) order() []string {
	var out []string
	for _, m := range g.exec.methods() {
		switch m {
		case "BeginRun", "CreateCredential", "CheckCredentials", "CreateSandbox", "ResumeSandbox", "SetSandbox",
			"WriteFile", "StartCommand", "RecordCommand":
			out = append(out, m)
		}
	}
	return out
}

func (g *launchRig) commandSpecs() []port.CommandSpec {
	var out []port.CommandSpec
	for _, c := range g.exec.callsOf("StartCommand") {
		out = append(out, c.Args[0].(port.CommandSpec))
	}
	return out
}

func (g *launchRig) sandboxSpecs() []port.SandboxSpec {
	var out []port.SandboxSpec
	for _, c := range g.exec.callsOf("CreateSandbox") {
		out = append(out, c.Args[0].(port.SandboxSpec))
	}
	return out
}

// hasArgs reports whether want appears in args as consecutive arguments.
func hasArgs(args []string, want ...string) bool {
	return strings.Contains("\x00"+strings.Join(args, "\x00")+"\x00", "\x00"+strings.Join(want, "\x00")+"\x00")
}

func notStartedOf(t *testing.T, err error) *agent.NotStartedError {
	t.Helper()
	var ns *agent.NotStartedError
	if !errors.As(err, &ns) {
		t.Fatalf("error %v; want a *agent.NotStartedError", err)
	}
	return ns
}

// TestStartNewSession checks the order of a new engineer session's launch and
// what each step is given.
func TestStartNewSession(t *testing.T) {
	g := newLaunchRig(t)
	st := g.start(t, g.request("key-1", agent.KindEngineer, "BUILD_TOKEN"))
	if want := sessionIDFromKey(testTenant, "key-1"); st.Session != want || st.Run == "" || st.Unknown {
		t.Fatalf("Start = %+v; want session %s, a run and a known start", st, want)
	}
	want := []string{
		"BeginRun", "CreateCredential", "CheckCredentials", "CreateSandbox", "SetSandbox",
		"WriteFile", "WriteFile", "StartCommand", "RecordCommand",
	}
	if got := g.order(); !slices.Equal(got, want) {
		t.Errorf("steps %v, want %v", got, want)
	}
	rs, err := g.store.RunState(g.ctx, st.Run)
	if err != nil {
		t.Fatal(err)
	}
	spec := g.commandSpecs()[0]
	if spec.Key != ids.IdempotencyKey(st.Run) || spec.Run != st.Run || spec.Sandbox != rs.Session.SandboxID ||
		spec.WorkDir != launchRoot || !spec.KeepStdinOpen || !hasArgs(spec.Args, "--session-id", string(st.Session)) {
		t.Errorf("command spec %+v", spec)
	}
	if want := []string{"BUILD_TOKEN", tokenVariable(st.Run)}; !slices.Equal(spec.Credentials, want) {
		t.Errorf("credentials %v, want %v", spec.Credentials, want)
	}
	box := g.sandboxSpecs()[0]
	if box.Key != ids.IdempotencyKey(string(st.Run)+"/sandbox") || box.Session != st.Session || box.Project != g.project ||
		box.Image != testSettings().DefaultImage || len(box.Mounts) != 3 || box.Env["GOMODCACHE"] == "" {
		t.Errorf("sandbox spec %+v", box)
	}
	if rs.BriefVersion != "brief-v1" {
		t.Errorf("brief version %q, want brief-v1", rs.BriefVersion)
	}
	if d, n := g.store.digestOf(st.Run), len(g.store.callsOf("SetRunToken")); d != "fake-digest-1" || n != 0 {
		t.Errorf("digest %q after %d SetRunToken calls; want fake-digest-1 from BeginRun", d, n)
	}
	if data, ok := g.exec.file(runFile(g.project, st.Session, st.Run, results.ExpectFile)); !ok || !strings.Contains(string(data), "work-item-report") {
		t.Errorf("expect.json %q", data)
	}
	if _, ok := g.exec.file(runFile(g.project, st.Session, st.Run, messageFileName)); !ok {
		t.Error("no message file")
	}
	cmd := rs.Run.CommandID
	g.exec.await(t, "the first input", func() bool { return len(g.exec.commands[cmd].stdin) > 0 })
	if first, path := g.exec.stdinOf(t, cmd)[0], messageFilePath(launchRoot, st.Session, st.Run); !strings.Contains(string(first.Data), path) {
		t.Errorf("first input %q does not name %s", first.Data, path)
	}
}

// TestStartGlobalAssistant checks that the global assistant is launched in
// the service directories without a project.
func TestStartGlobalAssistant(t *testing.T) {
	g := newLaunchRig(t)
	st := g.start(t, g.request("key-1", agent.KindAssistant))
	s := testSettings()
	if boxes := g.sandboxSpecs(); len(boxes) != 1 || boxes[0].Project != "" || len(boxes[0].Env) != 0 || boxes[0].Mounts[0].Host != s.ServiceDir {
		t.Fatalf("sandbox specs %+v; want the service directories, no project and no variables", boxes)
	}
	spec := g.commandSpecs()[0]
	if spec.WorkDir != s.ServiceDir || !hasArgs(spec.Args, "--include-partial-messages") ||
		!slices.Equal(spec.Credentials, []string{tokenVariable(st.Run)}) {
		t.Errorf("command spec %+v", spec)
	}
	if _, ok := g.exec.file(runFile("", st.Session, st.Run, messageFileName)); !ok {
		t.Error("no message file under the service directory")
	}
	if c := g.briefs.callsOf("RoleBrief"); len(c) != 1 || c[0].Args[1] != "platform of the host" {
		t.Errorf("role brief calls %+v; want the host's platform section", c)
	}
}

// TestTokenValueInNoRecord checks that the issued token value reaches only
// its credential.
func TestTokenValueInNoRecord(t *testing.T) {
	g := newLaunchRig(t)
	st := g.start(t, g.request("key-1", agent.KindEngineer, "BUILD_TOKEN"))
	values := g.tokens.values()
	if len(values) != 1 {
		t.Fatalf("%d tokens issued, want 1", len(values))
	}
	value := values[0]
	creates := g.creds.callsOf("Create")
	if len(creates) != 1 || string(creates[0].Args[0].(credential.Spec).Fields[valueField]) != value {
		t.Errorf("credential creations %+v; want one holding the token", creates)
	}
	if d := g.store.digestOf(st.Run); d != "fake-digest-1" {
		t.Errorf("stored digest %q, want the token's", d)
	}
	for name, f := range map[string]*recorder{"store": &g.store.recorder, "exec": &g.exec.recorder} {
		f.mu.Lock()
		for _, c := range f.calls {
			if strings.Contains(fmt.Sprintf("%+v", c.Args), value) {
				t.Errorf("%s call %s holds the token", name, c.Method)
			}
		}
		f.mu.Unlock()
	}
	g.exec.mu.Lock()
	for ref, data := range g.exec.files {
		if strings.Contains(string(data), value) {
			t.Errorf("file %+v holds the token", ref)
		}
	}
	g.exec.mu.Unlock()
	if strings.Contains(g.logs.String(), value) {
		t.Error("the log holds the token")
	}
}

// TestStartSameKeyReturnsSameRun checks that a repeated start returns the
// first answer, unknown start included, without a second command.
func TestStartSameKeyReturnsSameRun(t *testing.T) {
	for _, tc := range []struct {
		name  string
		start port.CommandStart
	}{
		{"started", port.CommandStart{ID: "cmd-1"}},
		{"unknown", port.CommandStart{ID: "cmd-1", Unknown: true, Reason: "the backend is unreachable"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			g.exec.scriptStart(startResult{start: tc.start})
			req := g.request("key-1", agent.KindEngineer)
			first := g.start(t, req)
			again := g.start(t, req)
			if again != first || first.Run == "" || first.Unknown != tc.start.Unknown || first.UnknownReason != tc.start.Reason {
				t.Errorf("Start = %+v, then %+v; want one run, unknown %v with %q", first, again, tc.start.Unknown, tc.start.Reason)
			}
			if n := len(g.exec.callsOf("StartCommand")); n != 1 {
				t.Errorf("%d StartCommand calls, want 1", n)
			}
		})
	}
}

// TestStartConcurrentDuplicates checks that concurrent starts with one key
// share one run and one command.
func TestStartConcurrentDuplicates(t *testing.T) {
	g := newLaunchRig(t)
	req := g.request("key-1", agent.KindEngineer)
	const n = 4
	got, errs := make([]agent.Started, n), make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { got[i], errs[i] = g.r.Start(g.ctx, req) })
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil || got[i] != got[0] || got[i].Run == "" {
			t.Errorf("call %d: %+v, %v; want %+v", i, got[i], errs[i], got[0])
		}
	}
	if s, c := len(g.exec.callsOf("StartCommand")), len(g.creds.callsOf("Create")); s != 1 || c != 1 {
		t.Errorf("%d StartCommand calls and %d credentials; want one each", s, c)
	}
}

// TestStartRedoWithoutCommand checks that a repeat of a launch that failed
// before its command reuses the stored command and message and keeps or
// replaces the token.
func TestStartRedoWithoutCommand(t *testing.T) {
	for _, tc := range []struct {
		name    string
		drop    bool
		creates int
	}{
		{"credential present", false, 1},
		{"credential absent", true, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			g.exec.fail("StartCommand", errBoom)
			req := g.request("key-1", agent.KindEngineer, "BUILD_TOKEN")
			if _, err := g.r.Start(g.ctx, req); !errors.Is(err, errBoom) {
				t.Fatalf("Start = %v; want the exec failure", err)
			}
			if tc.drop {
				cs, _ := g.creds.List(g.ctx, credential.ListQuery{})
				for _, c := range cs {
					_ = g.creds.Delete(g.ctx, c.ID, credential.DeleteOptions{Force: true})
				}
			}
			req.Message = "another message"
			st := g.start(t, req)
			specs := g.commandSpecs()
			if len(specs) != 2 || specs[1].Run != st.Run {
				t.Fatalf("command specs %+v; want two for run %s", specs, st.Run)
			}
			if !slices.Equal(specs[1].Args, specs[0].Args) || !maps.Equal(specs[1].Env, specs[0].Env) ||
				!slices.Equal(specs[1].Credentials, specs[0].Credentials) {
				t.Errorf("the redo's command %+v differs from the first %+v", specs[1], specs[0])
			}
			msgs := g.briefs.callsOf("MessageFile")
			if in := msgs[len(msgs)-1].Args[0].(port.MessageFileInput); in.Message != "do the work" {
				t.Errorf("message file from %q; want the stored message", in.Message)
			}
			creates := g.creds.callsOf("Create")
			value := string(creates[len(creates)-1].Args[0].(credential.Spec).Fields[valueField])
			want := "fake-digest-" + strings.TrimPrefix(value, "fake-run-token-value-")
			if d := g.store.digestOf(st.Run); d != want || len(creates) != tc.creates || (d == "fake-digest-1") == tc.drop {
				t.Errorf("digest %q after %d credentials; want %q, the registered token's, after %d", d, len(creates), want, tc.creates)
			}
		})
	}
}

// TestStartAfterNotStartedSameSession checks that a start repeated after a
// not-started run registers a new run on the same session.
func TestStartAfterNotStartedSameSession(t *testing.T) {
	g := newLaunchRig(t)
	g.exec.scriptCreate(sandboxResult{err: &port.StartRefusedError{Reason: agent.NotStartedNoCapacity}})
	req := g.request("key-1", agent.KindEngineer)
	_, err := g.r.Start(g.ctx, req)
	ns := notStartedOf(t, err)
	st := g.start(t, req)
	rec, _ := g.store.runOf(st.Run)
	if st.Session != ns.Session || st.Run == ns.Run || !hasArgs(rec.cmdLine, "--session-id", string(st.Session)) {
		t.Errorf("repeat %+v with command line %q after %+v; want a new run of the same session", st, rec.cmdLine, ns)
	}
	g.store.mu.Lock()
	n := len(g.store.sessions)
	g.store.mu.Unlock()
	if n != 1 {
		t.Errorf("%d sessions in the store, want 1", n)
	}
}

// TestStartKeyConflictNamesHolder checks that a key held by another operation
// is refused with the session and run that hold it.
func TestStartKeyConflictNamesHolder(t *testing.T) {
	g := newLaunchRig(t)
	first := g.start(t, g.request("key-start", agent.KindEngineer))
	g.finish(t, first)
	resumed, err := g.r.Resume(g.ctx, resumeRequest("key-resume", first.Session))
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	for _, tc := range []struct {
		name   string
		call   func() (agent.Started, error)
		holder agent.Started
	}{
		{"resume with a start's key", func() (agent.Started, error) {
			return g.r.Resume(g.ctx, resumeRequest("key-start", first.Session))
		}, first},
		{"start with a resume's key", func() (agent.Started, error) {
			return g.r.Start(g.ctx, g.request("key-resume", agent.KindEngineer))
		}, resumed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := tc.call()
			var kc *agent.KeyConflictError
			if !errors.As(err, &kc) || !errors.Is(err, agent.ErrKeyConflict) || kc.Session != tc.holder.Session || kc.Run != tc.holder.Run {
				t.Errorf("error %v; want a key conflict naming %+v", err, tc.holder)
			}
		})
	}
}

// TestRegistrationRaceOnOneKey checks that a launch whose registration lost a
// race on its key, the store's plain key conflict, gets the winner's run when
// it repeats the winner's operation and a key conflict naming that run when it
// is another operation.
func TestRegistrationRaceOnOneKey(t *testing.T) {
	for _, tc := range []struct{ name, winner, loser string }{
		{"resume loses to a start", "start", "resume"},
		{"start loses to a resume", "resume", "start"},
		{"start loses to the same start", "start", "start"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			idle := g.start(t, g.request("key-idle", agent.KindEngineer))
			g.finish(t, idle)
			call := map[string]func() (agent.Started, error){
				"start":  func() (agent.Started, error) { return g.r.Start(g.ctx, g.request("key-race", agent.KindEngineer)) },
				"resume": func() (agent.Started, error) { return g.r.Resume(g.ctx, resumeRequest("key-race", idle.Session)) },
			}
			won, err := call[tc.winner]()
			if err != nil {
				t.Fatalf("the winner's %s: %v", tc.winner, err)
			}
			g.store.fail("BeginRun", fmt.Errorf("%w: duplicated key", agent.ErrKeyConflict))
			got, err := call[tc.loser]()
			var kc *agent.KeyConflictError
			switch {
			case tc.loser == tc.winner && (err != nil || got != won):
				t.Errorf("the repeated %s = %+v, %v; want the winner's %+v", tc.loser, got, err, won)
			case tc.loser != tc.winner && (!errors.As(err, &kc) || kc.Key != "key-race" || kc.Session != won.Session || kc.Run != won.Run):
				t.Errorf("the losing %s = %v; want a key conflict naming %+v", tc.loser, err, won)
			}
		})
	}
}

// TestRegistrationPlainConflictTwice checks that a registration refused twice
// with the store's plain key conflict, which names no holder, fails with the
// error's class under a fixed text and matches no key conflict.
func TestRegistrationPlainConflictTwice(t *testing.T) {
	g := newLaunchRig(t)
	plain := fmt.Errorf("%w: session s-taken exists", agent.ErrKeyConflict)
	g.store.fail("BeginRun", plain, plain)
	_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer))
	if err == nil || errors.Is(err, agent.ErrKeyConflict) || !strings.HasSuffix(err.Error(), errorClass(plain)) ||
		strings.Contains(err.Error(), "s-taken") {
		t.Errorf("Start = %v; want a failure with the class %q matching no key conflict", err, errorClass(plain))
	}
	if n := len(g.store.callsOf("BeginRun")); n != 2 {
		t.Errorf("%d BeginRun calls, want 2", n)
	}
}

// TestStartNotStartedMissingCredentials checks that a missing credential ends
// the run as not started before any sandbox step.
func TestStartNotStartedMissingCredentials(t *testing.T) {
	g := newLaunchRig(t)
	g.exec.setMissing("BUILD_TOKEN")
	_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer, "BUILD_TOKEN", "DEPLOY_KEY"))
	ns := notStartedOf(t, err)
	if ns.Reason != agent.NotStartedCredentialsMissing || !slices.Equal(ns.MissingCredentials, []string{"BUILD_TOKEN"}) {
		t.Errorf("not started %+v; want credentials_missing naming BUILD_TOKEN", ns)
	}
	if s := sessionOf(t, g.rig, ns.Session); s.State != agent.SessionIdle {
		t.Errorf("session %s, want idle", s.State)
	}
	if names := g.creds.names(testTenant); len(names) != 0 {
		t.Errorf("credentials %v left", names)
	}
	for _, m := range []string{"CreateSandbox", "ResumeSandbox", "StartCommand"} {
		if n := len(g.exec.callsOf(m)); n != 0 {
			t.Errorf("%d %s calls, want none", n, m)
		}
	}
	g.store.mu.Lock()
	_, held := g.store.keys["key-1"]
	g.store.mu.Unlock()
	if held {
		t.Error("the key is still held")
	}
}

// TestStartNotStartedSandbox checks that a sandbox that cannot be made
// available ends the run as not started with exec's reason.
func TestStartNotStartedSandbox(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		reason agent.NotStartedReason
		detail string
	}{
		{"no capacity", &port.StartRefusedError{Reason: agent.NotStartedNoCapacity}, agent.NotStartedNoCapacity, ""},
		{
			"image unusable", &port.StartRefusedError{Reason: agent.NotStartedImageUnusable, Detail: "a file is in the way"},
			agent.NotStartedImageUnusable, "a file is in the way",
		},
		{"backend unreachable", fmt.Errorf("dial: %w", port.ErrBackendUnreachable), agent.NotStartedBackendUnreachable, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			g.exec.scriptCreate(sandboxResult{err: tc.err})
			_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer))
			if ns := notStartedOf(t, err); ns.Reason != tc.reason || ns.Detail != tc.detail {
				t.Errorf("not started %+v; want %s with %q", ns, tc.reason, tc.detail)
			}
			if n := len(g.exec.callsOf("StartCommand")); n != 0 {
				t.Errorf("%d StartCommand calls, want none", n)
			}
		})
	}
}

// TestStartMountRejectedRecreates checks that refused mounts get the sandbox
// recreated once, and a second refusal ends the run as not started.
func TestStartMountRejectedRecreates(t *testing.T) {
	rejected := &port.MountRejectedError{Dir: "/srv/p/root"}
	t.Run("recreated", func(t *testing.T) {
		g := newLaunchRig(t)
		first := g.start(t, g.request("key-1", agent.KindEngineer))
		g.finish(t, first)
		old := sessionOf(t, g.rig, first.Session).SandboxID
		g.exec.fail("ResumeSandbox", rejected)
		st, err := g.r.Resume(g.ctx, resumeRequest("key-2", first.Session))
		if err != nil {
			t.Fatalf("Resume: %v", err)
		}
		boxes, now := g.sandboxSpecs(), sessionOf(t, g.rig, st.Session).SandboxID
		if g.exec.sandboxStateOf(old) != sandboxDestroyed || len(boxes) != 2 || now == old || g.exec.sandboxStateOf(now) != sandboxRunning {
			t.Fatalf("old sandbox %s, new %s after %d creations; want the old destroyed and a new one", g.exec.sandboxStateOf(old), now, len(boxes))
		}
		a, b := boxes[0], boxes[1]
		if b.Key != ids.IdempotencyKey(string(st.Run)+"/sandbox-2") || a.Image != b.Image || !slices.Equal(a.Mounts, b.Mounts) || !maps.Equal(a.Env, b.Env) {
			t.Errorf("new sandbox %+v; want the declaration of %+v under the run's second key", b, a)
		}
	})
	t.Run("refused again", func(t *testing.T) {
		g := newLaunchRig(t)
		g.exec.scriptCreate(sandboxResult{id: "sandbox-1", err: rejected}, sandboxResult{id: "sandbox-2", err: rejected})
		_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer))
		if ns := notStartedOf(t, err); ns.Reason != agent.NotStartedSandboxUnavailable || ns.Detail == "" {
			t.Errorf("not started %+v; want sandbox_unavailable with a detail", ns)
		}
		for _, id := range []ids.SandboxID{"sandbox-1", "sandbox-2"} {
			if s := g.exec.sandboxStateOf(id); s != sandboxDestroyed {
				t.Errorf("refused sandbox %s is %s, want destroyed", id, s)
			}
		}
	})
	t.Run("replacement refused", func(t *testing.T) {
		g := newLaunchRig(t)
		first := g.start(t, g.request("key-1", agent.KindEngineer))
		g.finish(t, first)
		old := sessionOf(t, g.rig, first.Session).SandboxID
		g.exec.fail("ResumeSandbox", rejected)
		g.exec.scriptCreate(sandboxResult{err: &port.StartRefusedError{Reason: agent.NotStartedNoCapacity}})
		_, err := g.r.Resume(g.ctx, resumeRequest("key-2", first.Session))
		ns := notStartedOf(t, err)
		if boxes := g.sandboxSpecs(); ns.Reason != agent.NotStartedNoCapacity || len(boxes) != 2 ||
			boxes[1].Key != ids.IdempotencyKey(string(ns.Run)+"/sandbox-2") {
			t.Fatalf("not started %+v after sandbox creations %+v; want no_capacity for the run's second key", ns, boxes)
		}
		st, err := g.r.Resume(g.ctx, resumeRequest("key-3", first.Session))
		if err != nil {
			t.Fatalf("Resume: %v", err)
		}
		var resumed int
		for _, c := range g.exec.callsOf("ResumeSandbox") {
			if c.Args[0] == old {
				resumed++
			}
		}
		boxes := g.sandboxSpecs()
		if last := boxes[len(boxes)-1]; resumed != 1 || last.Key != ids.IdempotencyKey(string(st.Run)+"/sandbox") {
			t.Errorf("destroyed sandbox %s resumed %d times, last creation under %s; want one resume, then a creation under %s/sandbox",
				old, resumed, last.Key, st.Run)
		}
	})
}

// TestStartResultUnknown checks that a start exec cannot tell is returned and
// recorded as unknown and followed.
func TestStartResultUnknown(t *testing.T) {
	for _, tc := range []struct{ name, reason, want string }{
		{"with a reason", "the backend is unreachable", "the backend is unreachable"},
		{"without one", "", reasonUnknownStart},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			cmd := ids.New[ids.CommandID]()
			g.exec.scriptStart(startResult{start: port.CommandStart{ID: cmd, Unknown: true, Reason: tc.reason}})
			st := g.start(t, g.request("key-1", agent.KindEngineer))
			rec, _ := g.store.runOf(st.Run)
			if !st.Unknown || st.UnknownReason != tc.want || rec.rec.CommandID != cmd || rec.unknown != tc.want {
				t.Fatalf("Start = %+v with command %q, reason %q; want unknown %q", st, rec.rec.CommandID, rec.unknown, tc.want)
			}
			g.exec.await(t, "the line to write the first input", func() bool { return len(g.exec.commands[cmd].stdin) > 0 })
		})
	}
}

// TestStartTokenNameMissingReissues checks that exec missing a run token the
// credential module no longer has gets the run a new token and one more
// start.
func TestStartTokenNameMissingReissues(t *testing.T) {
	g := newLaunchRig(t, func(c *Config) {
		c.Exec = tokenMissingExec{c.Exec.(*execFake), &sync.Once{}, c.Credentials.(seqCreds).credFake}
	})
	st := g.start(t, g.request("key-1", agent.KindEngineer))
	specs := g.commandSpecs()
	if st.Run == "" || len(specs) != 2 || specs[1].Key != specs[0].Key || !maps.Equal(specs[1].Env, specs[0].Env) {
		t.Fatalf("Start = %+v after %d StartCommand calls; want one more with the same key", st, len(specs))
	}
	if d := g.store.digestOf(st.Run); d != "fake-digest-2" {
		t.Errorf("digest %q, want the new token's", d)
	}
	if c, d := len(g.creds.callsOf("Create")), len(g.creds.callsOf("Delete")); c != 2 || d != 0 {
		t.Errorf("%d credentials created and %d deleted; want 2 and none", c, d)
	}
	if names := g.creds.names(testTenant); !slices.Equal(names, []string{tokenCredentialName(st.Run)}) {
		t.Errorf("credentials %v, want the run's token only", names)
	}
}

// TestStartTokenNeverDelivered checks that a run token exec cannot deliver
// even after a new one is left out of the missing credentials, and that a run
// with no other missing one gets a fixed detail instead of
// credentials_missing. The credential module loses every token credential
// before exec reports it missing.
func TestStartTokenNeverDelivered(t *testing.T) {
	for _, tc := range []struct {
		name    string
		extra   []string
		reason  agent.NotStartedReason
		missing []string
		detail  string
	}{
		{"token only", nil, agent.NotStartedSandboxUnavailable, nil, detailRunCredential},
		{"token and a named credential", []string{"BUILD_TOKEN"}, agent.NotStartedCredentialsMissing, []string{"BUILD_TOKEN"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t, func(c *Config) {
				c.Exec = tokenNeverDeliveredExec{c.Exec.(*execFake), tc.extra, c.Credentials.(seqCreds).credFake}
			})
			_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer, "BUILD_TOKEN"))
			ns := notStartedOf(t, err)
			if ns.Reason != tc.reason || !slices.Equal(ns.MissingCredentials, tc.missing) || ns.Detail != tc.detail {
				t.Errorf("not started %+v; want %s, missing %v, detail %q", ns, tc.reason, tc.missing, tc.detail)
			}
			if n := len(g.exec.callsOf("StartCommand")); n != 2 {
				t.Errorf("%d StartCommand calls, want 2", n)
			}
			rec, _ := g.store.runOf(ns.Run)
			if o := rec.rec.Outcome; o == nil || o.NotStartedReason != tc.reason || !slices.Equal(o.MissingCredentials, tc.missing) {
				t.Errorf("outcome %+v; want not started with %s, missing %v", o, tc.reason, tc.missing)
			}
			if names := g.creds.names(testTenant); len(names) != 0 {
				t.Errorf("credentials %v left", names)
			}
		})
	}
}

// TestStartTokenStillRegisteredKept checks that exec missing a run token
// whose credential is still registered keeps that credential, gives the run
// no new token and ends it as not started, with the fixed detail when no
// other credential is missing.
func TestStartTokenStillRegisteredKept(t *testing.T) {
	for _, tc := range []struct {
		name    string
		extra   []string
		reason  agent.NotStartedReason
		missing []string
		detail  string
	}{
		{"token only", nil, agent.NotStartedSandboxUnavailable, nil, detailRunCredential},
		{"token and a named credential", []string{"BUILD_TOKEN"}, agent.NotStartedCredentialsMissing, []string{"BUILD_TOKEN"}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t, func(c *Config) { c.Exec = tokenNeverDeliveredExec{c.Exec.(*execFake), tc.extra, nil} })
			_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer, "BUILD_TOKEN"))
			s, c, n := len(g.exec.callsOf("StartCommand")), len(g.creds.callsOf("Create")), len(g.tokens.values())
			if s != 1 || c != 1 || n != 1 {
				t.Errorf("%d StartCommand calls, %d credentials created, %d tokens issued; want one each, the registered token kept", s, c, n)
			}
			ns := notStartedOf(t, err)
			if ns.Reason != tc.reason || !slices.Equal(ns.MissingCredentials, tc.missing) || ns.Detail != tc.detail {
				t.Errorf("not started %+v; want %s, missing %v, detail %q", ns, tc.reason, tc.missing, tc.detail)
			}
			if names := g.creds.names(testTenant); len(names) != 0 {
				t.Errorf("credentials %v left", names)
			}
		})
	}
}

// TestStopBeforeCommand checks that a stop recorded before the command ends
// the run as stopped without a command.
func TestStopBeforeCommand(t *testing.T) {
	for _, tc := range []struct {
		name string
		stop func(g *launchRig, run ids.RunID) error
	}{
		{"stop", func(g *launchRig, run ids.RunID) error { return g.r.RequestStop(g.ctx, run) }},
		{"terminate", func(g *launchRig, run ids.RunID) error { _, err := g.r.Terminate(g.ctx, run); return err }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			g.beforeSetSandbox = func(session ids.SessionID) {
				s := sessionOf(t, g.rig, session)
				if err := tc.stop(g, s.Runs[len(s.Runs)-1]); err != nil {
					t.Errorf("stop: %v", err)
				}
			}
			st := g.start(t, g.request("key-1", agent.KindEngineer))
			g.creds.await(t, "the token's deletion", func() bool { return countLocked(&g.creds.recorder, "Delete") > 0 })
			rec, _ := g.store.runOf(st.Run)
			sandbox := sessionOf(t, g.rig, st.Session).SandboxID
			if rec.rec.Outcome == nil || rec.rec.Outcome.Kind != agent.OutcomeStopped || rec.rec.CommandID != "" {
				t.Errorf("run %+v; want stopped without a command", rec.rec)
			}
			if s, n := g.exec.sandboxStateOf(sandbox), len(g.exec.callsOf("StartCommand")); s != sandboxSuspended || n != 0 {
				t.Errorf("sandbox %s after %d StartCommand calls; want suspended after none", s, n)
			}
		})
	}
}

// lateStop is a stop, interrupt or termination a test requests while a
// launch is under way, with the check that it reached the run.
type lateStop struct {
	name  string
	stop  func(g *launchRig, run ids.RunID) error
	check func(t *testing.T, g *launchRig, cmd ids.CommandID, stdin []inputCall)
}

// lateStops expect the stop message and the interrupt request written once
// each after the first input, and the termination as one cancel of the
// command.
var lateStops = []lateStop{
	{
		name: "stop",
		stop: func(g *launchRig, run ids.RunID) error { return g.r.RequestStop(g.ctx, run) },
		check: func(t *testing.T, _ *launchRig, _ ids.CommandID, stdin []inputCall) {
			var at []int
			for i, c := range stdin {
				if strings.Contains(string(c.Data), stopMessage) {
					at = append(at, i)
				}
			}
			if len(at) != 1 || at[0] == 0 {
				t.Errorf("stop message written at stdin calls %v of %d; want once, after the first input", at, len(stdin))
			}
		},
	},
	{
		name: "interrupt",
		stop: func(g *launchRig, run ids.RunID) error { _, err := g.r.Interrupt(g.ctx, run); return err },
		check: func(t *testing.T, _ *launchRig, _ ids.CommandID, stdin []inputCall) {
			if len(stdin) != 2 {
				t.Fatalf("%d stdin calls; want the first input, then the interrupt request", len(stdin))
			}
			checkInterrupt(t, stdin[1].Data)
		},
	},
	{
		name: "terminate",
		stop: func(g *launchRig, run ids.RunID) error { _, err := g.r.Terminate(g.ctx, run); return err },
		check: func(t *testing.T, g *launchRig, cmd ids.CommandID, _ []inputCall) {
			if c := g.exec.callsOf("Cancel"); len(c) != 1 || c[0].Args[0] != cmd {
				t.Errorf("Cancel calls %+v; want one of command %s", c, cmd)
			}
		},
	},
}

// checkDelivered ends st's run, then checks that the first input was written
// first and that tc reached the run.
func checkDelivered(t *testing.T, g *launchRig, st agent.Started, tc lateStop) {
	t.Helper()
	rec, _ := g.store.runOf(st.Run)
	cmd := rec.rec.CommandID
	g.finish(t, st)
	stdin := g.exec.stdinOf(t, cmd)
	if len(stdin) == 0 || !strings.Contains(string(stdin[0].Data), messageFilePath(launchRoot, st.Session, st.Run)) {
		t.Fatalf("stdin %q; want the first input first", stdin)
	}
	tc.check(t, g, cmd, stdin)
}

// TestStopDuringCommandStart checks that a stop, interrupt or termination
// requested while exec starts the command is delivered once the run's line
// runs.
func TestStopDuringCommandStart(t *testing.T) {
	for _, tc := range lateStops {
		t.Run(tc.name, func(t *testing.T) {
			var g *launchRig
			g = newLaunchRig(t, func(c *Config) {
				c.Exec = startHookExec{c.Exec.(*execFake), func(run ids.RunID) {
					if err := tc.stop(g, run); err != nil {
						t.Errorf("%s: %v", tc.name, err)
					}
				}}
			})
			checkDelivered(t, g, g.start(t, g.request("key-1", agent.KindEngineer)), tc)
		})
	}
}

// lateRecordStore holds every RecordStop until the launch has read the run
// after recording its command.
type lateRecordStore struct {
	Store
	reread  chan struct{}
	once    sync.Once
	mu      sync.Mutex
	command bool
}

func (s *lateRecordStore) open() { s.once.Do(func() { close(s.reread) }) }

func (s *lateRecordStore) RecordCommand(ctx context.Context, run ids.RunID, cmd ids.CommandID, reason string) error {
	err := s.Store.RecordCommand(ctx, run, cmd, reason)
	s.mu.Lock()
	s.command = true
	s.mu.Unlock()
	return err
}

func (s *lateRecordStore) Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (agent.RunRecord, error) {
	rec, err := s.Store.Run(ctx, tx, id)
	s.mu.Lock()
	after := s.command
	s.mu.Unlock()
	if after {
		s.open()
	}
	return rec, err
}

func (s *lateRecordStore) RecordStop(ctx context.Context, run ids.RunID, level port.StopLevel, at time.Time) (bool, error) {
	select {
	case <-s.reread:
	case <-ctx.Done():
		return false, ctx.Err()
	}
	return s.Store.RecordStop(ctx, run, level, at)
}

// TestStopRecordedAfterLaunchReread checks that a stop, interrupt or
// termination whose request read the run before the launch recorded the
// command, and recorded itself only after the launch's last read of the run,
// is still delivered.
func TestStopRecordedAfterLaunchReread(t *testing.T) {
	for _, tc := range lateStops {
		t.Run(tc.name, func(t *testing.T) {
			var g *launchRig
			store := &lateRecordStore{reread: make(chan struct{})}
			t.Cleanup(store.open)
			done := make(chan error, 1)
			g = newLaunchRig(t, func(c *Config) {
				store.Store, c.Store = c.Store, store
				c.Exec = startHookExec{c.Exec.(*execFake), func(run ids.RunID) {
					n := len(g.store.callsOf("Run"))
					go func() { done <- tc.stop(g, run) }()
					g.store.await(t, "the request's read of the run", func() bool { return countLocked(&g.store.recorder, "Run") > n })
				}}
			})
			st := g.start(t, g.request("key-1", agent.KindEngineer))
			timer := time.NewTimer(testWait)
			defer timer.Stop()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("%s: %v", tc.name, err)
				}
			case <-timer.C:
				t.Fatalf("timed out waiting for the %s request", tc.name)
			}
			m := g.store.methods()
			c := slices.Index(m, "RecordCommand")
			if c < 0 {
				t.Fatalf("store calls %q; want RecordCommand", m)
			}
			if r, s := slices.Index(m[c:], "Run"), slices.Index(m, "RecordStop"); r < 0 || s < c+r {
				t.Fatalf("store calls %q; want the request's RecordStop after the launch's read following RecordCommand", m)
			}
			checkDelivered(t, g, st, tc)
		})
	}
}

// TestLaunchErrorsCarryNoRawText checks that failed launches return and log
// no raw text of the failing module.
func TestLaunchErrorsCarryNoRawText(t *testing.T) {
	rejected := &port.MountRejectedError{Dir: "/var/lib/deepflow/mount"}
	for _, tc := range []struct {
		name   string
		script func(g *launchRig)
	}{
		{"store failure", func(g *launchRig) { g.store.fail("BeginRun", errHostPath) }},
		{"credential check failure", func(g *launchRig) { g.exec.fail("CheckCredentials", errHostPath) }},
		{"sandbox failure", func(g *launchRig) { g.exec.scriptCreate(sandboxResult{err: errHostPath}) }},
		{"mounts refused twice", func(g *launchRig) { g.exec.scriptCreate(sandboxResult{err: rejected}, sandboxResult{err: rejected}) }},
		{"file failure", func(g *launchRig) { g.exec.fail("WriteFile", errHostPath) }},
		{"start failure", func(g *launchRig) { g.exec.fail("StartCommand", errHostPath) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			tc.script(g)
			_, err := g.r.Start(g.ctx, g.request("key-1", agent.KindEngineer, "BUILD_TOKEN"))
			if err == nil {
				t.Fatal("Start succeeded")
			}
			checkNoRawText(t, err)
			if ns := (*agent.NotStartedError)(nil); errors.As(err, &ns) && strings.Contains(ns.Detail, "/var/lib") {
				t.Errorf("detail %q holds raw text", ns.Detail)
			}
			if strings.Contains(g.logs.String(), "/var/lib") {
				t.Errorf("the log holds raw text:\n%s", g.logs)
			}
		})
	}
}

// TestResumeRejectsRunning checks that a running or unknown session is
// refused without a launch.
func TestResumeRejectsRunning(t *testing.T) {
	g := newLaunchRig(t)
	st := g.start(t, g.request("key-1", agent.KindEngineer))
	if _, err := g.r.Resume(g.ctx, resumeRequest("key-2", st.Session)); !errors.Is(err, agent.ErrSessionRunning) {
		t.Errorf("Resume of a running session = %v; want ErrSessionRunning", err)
	}
	if _, err := g.r.Resume(g.ctx, resumeRequest("key-3", ids.New[ids.SessionID]())); !errors.Is(err, agent.ErrUnknownSession) {
		t.Errorf("Resume of an unknown session = %v; want ErrUnknownSession", err)
	}
	if s, c := len(g.exec.callsOf("StartCommand")), len(g.creds.callsOf("Create")); s != 1 || c != 1 {
		t.Errorf("%d StartCommand calls and %d credentials; want those of the start only", s, c)
	}
}

// TestResumeEnded checks that an ended session is refused, an architect
// without a mode as an invalid request.
func TestResumeEnded(t *testing.T) {
	for _, tc := range []struct {
		name string
		kind agent.SessionKind
		want error
	}{
		{"engineer", agent.KindEngineer, agent.ErrSessionEnded},
		{"architect without a mode", agent.KindArchitect, agent.ErrInvalidRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			st := g.start(t, g.request("key-1", tc.kind))
			g.finish(t, st)
			if err := g.r.End(g.ctx, st.Session); err != nil {
				t.Fatal(err)
			}
			if _, err := g.r.Resume(g.ctx, resumeRequest("key-2", st.Session)); !errors.Is(err, tc.want) {
				t.Errorf("Resume = %v; want %v", err, tc.want)
			}
			if n := len(g.exec.callsOf("StartCommand")); n != 1 {
				t.Errorf("%d StartCommand calls, want 1", n)
			}
		})
	}
}

// TestResumeCredentialsOnlyEngineer checks that only an engineer is resumed
// with credentials.
func TestResumeCredentialsOnlyEngineer(t *testing.T) {
	g := newLaunchRig(t)
	arch := g.start(t, g.request("key-a", agent.KindArchitect))
	eng := g.start(t, g.request("key-e", agent.KindEngineer))
	g.finish(t, arch)
	g.finish(t, eng)
	if _, err := g.r.Resume(g.ctx, resumeRequest("key-a2", arch.Session, "BUILD_TOKEN")); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("Resume of an architect with credentials = %v; want ErrInvalidRequest", err)
	}
	st, err := g.r.Resume(g.ctx, resumeRequest("key-e2", eng.Session, "BUILD_TOKEN"))
	if err != nil {
		t.Fatalf("Resume: %v", err)
	}
	specs := g.commandSpecs()
	if len(specs) != 3 || !slices.Equal(specs[2].Credentials, []string{"BUILD_TOKEN", tokenVariable(st.Run)}) {
		t.Errorf("command specs %+v; want the engineer's resume with its credential", specs)
	}
}

// TestResumeUsesTranscript checks how a resume uses the session's transcript
// and brief version.
func TestResumeUsesTranscript(t *testing.T) {
	for _, tc := range []struct {
		name       string
		transcript bool
		version    string
		flag       string
		off, fresh bool
		recorded   string
	}{
		{"found, brief changed", true, "brief-v2", "--resume", true, false, "brief-v1"},
		{"found, brief unchanged", true, "brief-v1", "--resume", false, false, "brief-v1"},
		{"not found", false, "brief-v2", "--session-id", false, true, "brief-v2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newLaunchRig(t)
			first := g.start(t, g.request("key-1", agent.KindEngineer))
			g.finish(t, first)
			if tc.transcript {
				g.files[transcript.Path(launchRoot, first.Session)] = &fstest.MapFile{Data: []byte("{}\n")}
			}
			g.briefs.setVersion(tc.version)
			st, err := g.r.Resume(g.ctx, resumeRequest("key-2", first.Session))
			if err != nil {
				t.Fatalf("Resume: %v", err)
			}
			args := g.commandSpecs()[1].Args
			rec, _ := g.store.runOf(st.Run)
			rs, _ := g.store.RunState(g.ctx, st.Run)
			if !hasArgs(args, tc.flag, string(st.Session)) || hasArgs(args, "--system-prompt-snapshot", "off") != tc.off || rec.fresh != tc.fresh {
				t.Errorf("command line %q, fresh %v; want %s, snapshot off %v, fresh %v", args, rec.fresh, tc.flag, tc.off, tc.fresh)
			}
			if rs.BriefVersion != tc.recorded {
				t.Errorf("recorded brief version %q, want %q", rs.BriefVersion, tc.recorded)
			}
		})
	}
}

// TestArchitectReplyOnlyCycle checks that an ended architect gets a new
// sandbox and ends again after a reply-only run, not after a reopening one.
func TestArchitectReplyOnlyCycle(t *testing.T) {
	g := newLaunchRig(t)
	first := g.start(t, g.request("key-1", agent.KindArchitect))
	g.finish(t, first)
	if err := g.r.End(g.ctx, first.Session); err != nil {
		t.Fatal(err)
	}
	for i, tc := range []struct {
		mode    agent.EndedArchitectMode
		after   agent.SessionState
		sandbox string
	}{
		{agent.EndedReplyOnly, agent.SessionEnded, sandboxDestroyed},
		{agent.EndedReopen, agent.SessionIdle, sandboxSuspended},
	} {
		req := resumeRequest(fmt.Sprintf("key-%d", i+2), first.Session)
		req.EndedArchitect = tc.mode
		old := sessionOf(t, g.rig, first.Session).SandboxID
		st, err := g.r.Resume(g.ctx, req)
		if err != nil {
			t.Fatalf("%s: Resume: %v", tc.mode, err)
		}
		box := sessionOf(t, g.rig, st.Session).SandboxID
		if specs := g.sandboxSpecs(); box == old || specs[len(specs)-1].Key != ids.IdempotencyKey(string(st.Run)+"/sandbox") {
			t.Errorf("%s: sandbox %s after %s; want a new one under the run's key", tc.mode, box, old)
		}
		g.finish(t, st)
		if s := sessionOf(t, g.rig, st.Session); s.State != tc.after || g.exec.sandboxStateOf(box) != tc.sandbox {
			t.Errorf("%s: session %s with sandbox %s; want %s with %s", tc.mode, s.State, g.exec.sandboxStateOf(box), tc.after, tc.sandbox)
		}
	}
}

// TestAssistantViewRefusesOtherKinds checks that the assistant view refuses
// every other session kind.
func TestAssistantViewRefusesOtherKinds(t *testing.T) {
	g := newLaunchRig(t)
	view := g.r.Assistant()
	if _, err := view.Start(g.ctx, g.request("key-x", agent.KindEngineer)); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Errorf("Start of an engineer = %v; want ErrKindNotAllowed", err)
	}
	eng := g.start(t, g.request("key-e", agent.KindEngineer))
	if _, err := view.Send(g.ctx, eng.Run, "msg-1", "hello"); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Errorf("Send to an engineer = %v; want ErrKindNotAllowed", err)
	}
	g.finish(t, eng)
	if _, err := view.Resume(g.ctx, resumeRequest("key-y", eng.Session)); !errors.Is(err, agent.ErrKindNotAllowed) {
		t.Errorf("Resume of an engineer = %v; want ErrKindNotAllowed", err)
	}
	st, err := view.Start(g.ctx, g.request("key-a", agent.KindAssistant))
	if err != nil || st.Run == "" {
		t.Fatalf("Start of an assistant = %+v, %v", st, err)
	}
	if d, err := view.Send(g.ctx, st.Run, "msg-1", "hello"); err != nil || d == "" {
		t.Errorf("Send to the assistant = %q, %v", d, err)
	}
	if n := len(g.exec.callsOf("StartCommand")); n != 2 {
		t.Errorf("%d StartCommand calls, want 2", n)
	}
}
