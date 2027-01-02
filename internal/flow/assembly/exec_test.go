package assembly

import (
	"bytes"
	"context"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/stepkit"
)

const (
	execImage = "registry.example/default:1"
	execRoot  = "/work/project-a"
)

var execPortErrors = []error{
	port.ErrInvalidRequest, port.ErrNoSuchSandbox, port.ErrSandboxDestroyed, port.ErrDedicatedExists,
	port.ErrNoSuchCommand, port.ErrNoSuchProject, port.ErrIdempotencyConflict, port.ErrBackendUnavailable,
	port.ErrNoQuota, port.ErrCommandsRunning, port.ErrImageUnusable, port.ErrFileNotFound,
	port.ErrPathNotAllowed, port.ErrSymlink, port.ErrStepNotStarted, port.ErrMountRejected,
	port.ErrPrepareFailed, port.ErrDirNotAllowed, port.ErrBadName,
}

type execRig struct {
	fake    *exectest.Fake
	adapter port.Exec
	project ids.ProjectID
}

func newExecRig(t *testing.T) *execRig {
	t.Helper()
	fake := exectest.New()
	project := ids.New[ids.ProjectID]()
	fake.AddProject(project)
	return &execRig{
		fake:    fake,
		adapter: NewExec(fake.Sandboxes(), fake.Commands(), fake.Files(), fake.Credentials(), execImage),
		project: project,
	}
}

func (r *execRig) sandbox(t *testing.T) ids.SandboxID {
	t.Helper()
	id, err := r.adapter.CreateProjectSandbox(context.Background(), port.ProjectSandboxRequest{
		Key: "sandbox-key", Project: r.project, Root: execRoot,
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (r *execRig) step(t *testing.T, key string) ids.CommandID {
	t.Helper()
	s, err := r.adapter.StartStep(context.Background(), port.StepRequest{
		Project: r.project, Key: ids.IdempotencyKey(key), Origin: "action-1", Args: []string{"x"},
		Dir: execRoot, Timeout: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s.Command
}

func checkExecEnum[P, E ~string](t *testing.T, e execEnum[P, E], ports []P, execs []E) {
	t.Helper()
	if len(ports) != len(execs) || len(e.toExec) != len(ports) || len(e.toPort) != len(execs) {
		t.Errorf("%s: %d port values, %d exec values, table %d and %d entries",
			e.name, len(ports), len(execs), len(e.toExec), len(e.toPort))
	}
	for _, p := range ports {
		if v, ok := e.toExec[p]; !ok || string(v) != string(p) {
			t.Errorf("%s: port %q maps to exec %q (%v), want the same text", e.name, p, v, ok)
		}
	}
	for _, v := range execs {
		if p, ok := e.toPort[v]; !ok || string(p) != string(v) {
			t.Errorf("%s: exec %q maps to port %q (%v), want the same text", e.name, v, p, ok)
		}
	}
}

func checkExecErr(t *testing.T, what string, err, want error) {
	t.Helper()
	for _, e := range execPortErrors {
		if errors.Is(err, e) != errors.Is(want, e) {
			t.Errorf("%s: error %v: errors.Is(%v) = %v", what, err, e, errors.Is(err, e))
		}
	}
}

// TestExecEnumsTotal checks that every enumeration of the exec port converts
// both ways and that the texts are equal.
func TestExecEnumsTotal(t *testing.T) {
	checkExecEnum(t, execCommandStates, port.CommandState("").Values(),
		[]exec.CommandState{exec.CommandQueued, exec.CommandStarting, exec.CommandRunning, exec.CommandFinished})
	checkExecEnum(t, execEndReasons, port.EndReason("").Values(),
		[]exec.EndReason{exec.EndExited, exec.EndTimeout, exec.EndCancelled, exec.EndSandboxDestroyed, exec.EndLost})
	checkExecEnum(t, execStreams, port.Stream("").Values(), []exec.Stream{exec.Stdout, exec.Stderr})
	checkExecEnum(t, execMissingReasons, port.MissingReason("").Values(),
		[]exec.MissingReason{exec.MissingAbsent, exec.MissingUnreadable, exec.MissingUnavailable})
	checkExecEnum(t, execNotStartedReasons, port.StepNotStartedReason("").Values(),
		[]exec.NotStartedReason{exec.NotStartedSuspended, exec.NotStartedDestroyed, exec.NotStartedCredentials})
	checkExecEnum(t, execDirReasons, port.DirReason("").Values(),
		[]exec.DirReason{exec.DirInvalid, exec.DirMissing, exec.DirSymlink, exec.DirOutside, exec.DirService})
	checkExecEnum(t, execBadNameReasons, port.BadNameReason("").Values(),
		[]exec.BadNameReason{exec.NameSyntax, exec.NameReserved})
	checkExecEnum(t, execPrepareSteps, port.PrepareStep("").Values(),
		[]exec.PrepareStep{exec.StepTools, exec.StepDelivery})
}

func TestExecChecks(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	if err := r.adapter.CheckDirectory(ctx, execRoot); err != nil {
		t.Errorf("CheckDirectory(valid) = %v", err)
	}
	r.fake.SetDirectoryVerdict("/work/link", &exec.DirNotAllowedError{Dir: "/work/link", Reason: exec.DirSymlink})
	err := r.adapter.CheckDirectory(ctx, "/work/link")
	var dir *port.DirNotAllowedError
	if !errors.As(err, &dir) || dir.Dir != "/work/link" || dir.Reason != port.DirReasonSymlink {
		t.Errorf("CheckDirectory(symlink) = %v, want a DirNotAllowedError with the symlink reason", err)
	}
	checkExecErr(t, "CheckDirectory", err, port.ErrDirNotAllowed)

	if err = r.adapter.CheckCredentialName(ctx, "GOOD_NAME"); err != nil {
		t.Errorf("CheckCredentialName(valid) = %v", err)
	}
	err = r.adapter.CheckCredentialName(ctx, "bad name")
	var bad *port.BadNameError
	if !errors.As(err, &bad) || bad.Name != "bad name" || bad.Reason != port.BadNameReasonSyntax {
		t.Errorf("CheckCredentialName(syntax) = %v, want a BadNameError with the syntax reason", err)
	}
	checkExecErr(t, "CheckCredentialName", err, port.ErrBadName)
	if err = r.fake.Credentials().DeclareVariables(ctx, "mod", []string{"TAKEN"}, nil); err != nil {
		t.Fatal(err)
	}
	err = r.adapter.CheckCredentialName(ctx, "TAKEN")
	if !errors.As(err, &bad) || bad.Reason != port.BadNameReasonReserved || bad.Module != "mod" {
		t.Errorf("CheckCredentialName(reserved) = %v, want reserved by mod", err)
	}

	r.fake.SetCredentialMissing("B", exec.MissingUnreadable)
	got, err := r.adapter.CheckCredentials(ctx, []string{"A", "B"})
	want := []port.MissingCredential{{Name: "B", Reason: port.MissingReasonUnreadable}}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("CheckCredentials = %+v, %v; want %+v", got, err, want)
	}
	if len(got) == 1 {
		checkAgentFieldsSet(t, got[0])
	}
	got, err = r.adapter.CheckCredentials(ctx, []string{"A"})
	if err != nil || len(got) != 0 {
		t.Errorf("CheckCredentials(none missing) = %+v, %v", got, err)
	}
}

type execIDAndError struct {
	exec.Sandboxes
	id  ids.SandboxID
	err error
}

func (s execIDAndError) Create(context.Context, exec.CreateRequest) (ids.SandboxID, error) {
	return s.id, s.err
}

func TestExecProjectSandbox(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	env := map[string]string{"A": "1"}
	req := port.ProjectSandboxRequest{Key: "key-1", Project: r.project, Image: "other:2", Root: execRoot, Env: env}
	checkAgentFieldsSet(t, req)
	id, err := r.adapter.CreateProjectSandbox(ctx, req)
	if err != nil || id == "" {
		t.Fatalf("CreateProjectSandbox = %q, %v", id, err)
	}
	env["A"] = "changed"
	rec, ok := r.fake.SandboxRecord(id)
	wantReq := exec.CreateRequest{
		Key: "key-1", Project: r.project, Kind: exec.KindDedicated,
		Declaration: exec.Declaration{
			Image: "other:2", Mounts: []exec.Mount{{HostPath: execRoot, ReadOnly: false}}, Env: map[string]string{"A": "1"},
		},
	}
	if !ok || !reflect.DeepEqual(rec.Request, wantReq) {
		t.Errorf("created request = %+v (%v), want %+v", rec.Request, ok, wantReq)
	}

	// The same key gives the same sandbox; the default image fills an empty one.
	r2 := newExecRig(t)
	id2, err := r2.adapter.CreateProjectSandbox(ctx, port.ProjectSandboxRequest{Key: "k", Project: r2.project, Root: execRoot})
	if err != nil {
		t.Fatal(err)
	}
	if rec, _ := r2.fake.SandboxRecord(id2); rec.Request.Declaration.Image != execImage || rec.Request.Declaration.Env != nil {
		t.Errorf("default request declaration = %+v, want the default image and no env", rec.Request.Declaration)
	}

	if err = r.adapter.SuspendProjectSandbox(ctx, r.project); err != nil {
		t.Errorf("Suspend = %v", err)
	}
	if rec, _ := r.fake.SandboxRecord(id); rec.State != exec.SandboxSuspended {
		t.Errorf("state after Suspend = %q", rec.State)
	}
	if err = r.adapter.ResumeProjectSandbox(ctx, r.project); err != nil {
		t.Errorf("Resume = %v", err)
	}
	if rec, _ := r.fake.SandboxRecord(id); rec.State != exec.SandboxRunning {
		t.Errorf("state after Resume = %q", rec.State)
	}
	r.step(t, "step-key")
	err = r.adapter.SuspendProjectSandbox(ctx, r.project)
	checkExecErr(t, "Suspend with a running step", err, port.ErrCommandsRunning)
	if err = r.adapter.DestroySandbox(ctx, id); err != nil {
		t.Errorf("Destroy = %v", err)
	}
	if rec, _ := r.fake.SandboxRecord(id); rec.State != exec.SandboxDestroyed {
		t.Errorf("state after Destroy = %q", rec.State)
	}
	err = r.adapter.ResumeProjectSandbox(ctx, r.project)
	checkExecErr(t, "Resume after Destroy", err, port.ErrNoSuchSandbox)

	// A failure after the record exists returns the id with the error.
	a := NewExec(execIDAndError{id: "sandbox-7", err: exec.ErrBackendUnavailable}, r.fake.Commands(), r.fake.Files(),
		r.fake.Credentials(), execImage)
	id, err = a.CreateProjectSandbox(ctx, req)
	if id != "sandbox-7" {
		t.Errorf("id with a Create error = %q, want sandbox-7", id)
	}
	checkExecErr(t, "Create", err, port.ErrBackendUnavailable)
}

// TestExecDestroyProjectSandbox checks that the project's dedicated sandbox is
// destroyed and no other sandbox, that a project without one gives nil, and
// that an error of the destroy comes back as the port's.
func TestExecDestroyProjectSandbox(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	id := r.sandbox(t)
	other := ids.New[ids.ProjectID]()
	r.fake.AddProject(other)
	decl := exec.Declaration{Image: execImage, Mounts: []exec.Mount{{HostPath: "/work/project-b"}}}
	otherID, err := r.fake.Sandboxes().Create(ctx, exec.CreateRequest{
		Key: "other-key", Project: other, Kind: exec.KindDedicated, Declaration: decl,
	})
	if err != nil {
		t.Fatal(err)
	}
	session, err := r.fake.Sandboxes().Create(ctx, exec.CreateRequest{
		Key: "session-key", Project: r.project, Kind: exec.KindSession, Declaration: decl,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err = r.adapter.DestroyProjectSandbox(ctx, r.project); err != nil {
		t.Fatalf("DestroyProjectSandbox = %v", err)
	}
	for sid, want := range map[ids.SandboxID]exec.SandboxState{
		id: exec.SandboxDestroyed, otherID: exec.SandboxRunning, session: exec.SandboxRunning,
	} {
		if rec, _ := r.fake.SandboxRecord(sid); rec.State != want {
			t.Errorf("state of %s = %q, want %q", sid, rec.State, want)
		}
	}
	if err = r.adapter.DestroyProjectSandbox(ctx, r.project); err != nil {
		t.Errorf("DestroyProjectSandbox with none left = %v", err)
	}

	r2 := newExecRig(t)
	r2.sandbox(t)
	r2.fake.FailNext(exectest.MethodDestroyDedicated, exec.ErrBackendUnavailable)
	checkExecErr(t, "DestroyProjectSandbox with a failed destroy",
		r2.adapter.DestroyProjectSandbox(ctx, r2.project), port.ErrBackendUnavailable)
}

// TestExecDestroyLostProjectSandbox checks that a dedicated sandbox the
// sandbox backend lost is destroyed too, so that the project's next dedicated
// sandbox can be created.
func TestExecDestroyLostProjectSandbox(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	id := r.sandbox(t)
	if err := r.fake.LoseSandbox(id); err != nil {
		t.Fatal(err)
	}
	if err := r.adapter.DestroyProjectSandbox(ctx, r.project); err != nil {
		t.Fatalf("DestroyProjectSandbox = %v", err)
	}
	if rec, _ := r.fake.SandboxRecord(id); rec.State != exec.SandboxDestroyed {
		t.Errorf("state of the lost sandbox = %q, want destroyed", rec.State)
	}
	next, err := r.adapter.CreateProjectSandbox(ctx, port.ProjectSandboxRequest{Key: "rebuild-key", Project: r.project, Root: execRoot})
	if err != nil || next == "" || next == id {
		t.Errorf("CreateProjectSandbox after the destroy = %q, %v; want a new sandbox", next, err)
	}
}

func TestExecStartStep(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	r.sandbox(t)
	req := port.StepRequest{
		Project: r.project, Key: "step-1", Origin: "action-9", Args: []string{"sub", "--flag"}, Dir: execRoot,
		Timeout: 3 * time.Minute, MainClone: "/work/main", Credentials: []string{"TOKEN_A"},
	}
	checkAgentFieldsSet(t, req)
	start, err := r.adapter.StartStep(ctx, req)
	if err != nil || start.State != port.CommandStateRunning || start.Unknown || start.Command == "" {
		t.Fatalf("StartStep = %+v, %v", start, err)
	}
	rec, _ := r.fake.CommandRecord(start.Command)
	want := exec.StartRequest{
		Sandbox: exec.DedicatedOf(r.project), Key: "step-1", Origin: "action-9",
		Argv: []string{exec.ProgramBinDir + "/" + stepkit.ProgramName, "sub", "--flag"}, Dir: execRoot,
		Credentials: []string{"TOKEN_A"}, Timeout: 3 * time.Minute, MainClone: "/work/main",
	}
	if !reflect.DeepEqual(rec.Request, want) {
		t.Errorf("start request = %+v, want %+v", rec.Request, want)
	}
	if !strings.HasSuffix(rec.Request.Argv[0], "/deepflow-step") {
		t.Errorf("program = %q", rec.Request.Argv[0])
	}
	if req.Args[0] != "sub" || len(req.Args) != 2 {
		t.Errorf("the caller's Args changed to %v", req.Args)
	}

	again, err := r.adapter.StartStep(ctx, req)
	if err != nil || again != start {
		t.Errorf("StartStep again = %+v, %v; want %+v", again, err, start)
	}

	queued := req
	queued.Key = "step-2"
	q, err := r.adapter.StartStep(ctx, queued)
	if err != nil || q.State != port.CommandStateQueued {
		t.Errorf("StartStep behind a running step = %+v, %v; want queued", q, err)
	}

	r.fake.NextStartUnknown()
	unknown := req
	unknown.Key = "step-3"
	unknown.MainClone = ""
	u, err := r.adapter.StartStep(ctx, unknown)
	if err != nil || !u.Unknown || u.UnknownReason != port.ErrBackendUnavailable.Error() {
		t.Errorf("StartStep unknown = %+v, %v; want Unknown with the backend reason", u, err)
	}
	checkAgentFieldsSet(t, start, u)
}

func TestExecStartStepNotStarted(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	req := port.StepRequest{Project: r.project, Key: "s", Origin: "o", Args: []string{"x"}, Dir: execRoot, Timeout: time.Minute}

	_, err := r.adapter.StartStep(ctx, req)
	checkExecErr(t, "no sandbox", err, port.ErrNoSuchSandbox)

	r.sandbox(t)
	r.fake.SetCredentialMissing("TOKEN_A", exec.MissingAbsent)
	req.Credentials = []string{"TOKEN_A"}
	_, err = r.adapter.StartStep(ctx, req)
	var ns *port.StepNotStartedError
	if !errors.As(err, &ns) || ns.Reason != port.StepNotStartedReasonCredentialsMissing ||
		!reflect.DeepEqual(ns.Missing, []port.MissingCredential{{Name: "TOKEN_A", Reason: port.MissingReasonAbsent}}) {
		t.Errorf("StartStep with a missing credential = %v, want credentials-missing naming TOKEN_A", err)
	}
	checkExecErr(t, "credentials missing", err, port.ErrStepNotStarted)

	req.Credentials = nil
	if err = r.adapter.SuspendProjectSandbox(ctx, r.project); err != nil {
		t.Fatal(err)
	}
	_, err = r.adapter.StartStep(ctx, req)
	if !errors.As(err, &ns) || ns.Reason != port.StepNotStartedReasonSandboxSuspended || len(ns.Missing) != 0 {
		t.Errorf("StartStep on a suspended sandbox = %v, want sandbox-suspended", err)
	}
}

func TestExecCommand(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	r.sandbox(t)
	id := r.step(t, "s1")
	st, err := r.adapter.Command(ctx, id)
	if err != nil || st.State != port.CommandStateRunning || !st.ConfirmedStarted || !st.BackendReachable ||
		st.StartedAt == nil || st.Reason != "" || st.ExitCode != nil || st.FinishedAt != nil {
		t.Errorf("Command(running) = %+v, %v", st, err)
	}
	if err = r.fake.Finish(id, 3); err != nil {
		t.Fatal(err)
	}
	st, err = r.adapter.Command(ctx, id)
	if err != nil || st.State != port.CommandStateFinished || st.Reason != port.EndReasonExited ||
		st.ExitCode == nil || *st.ExitCode != 3 || st.FinishedAt == nil {
		t.Errorf("Command(finished) = %+v, %v", st, err)
	}
	checkAgentFieldsSet(t, st)

	second := r.step(t, "s2")
	if err = r.fake.End(second, exec.EndTimeout); err != nil {
		t.Fatal(err)
	}
	if st, _ := r.adapter.Command(ctx, second); st.Reason != port.EndReasonTimeout || st.ExitCode != nil {
		t.Errorf("Command(timeout) = %+v", st)
	}
	r.fake.SetBackendUnreachable(true)
	if st, _ := r.adapter.Command(ctx, id); st.BackendReachable {
		t.Errorf("Command with the backend down: BackendReachable = true")
	}

	_, err = r.adapter.Command(ctx, ids.New[ids.CommandID]())
	checkExecErr(t, "Command", err, port.ErrNoSuchCommand)
}

func TestExecReadOutput(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	r.sandbox(t)
	id := r.step(t, "s1")
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(r.fake.AppendOutput(id, exec.Stdout, []byte("hello ")))
	must(r.fake.AppendOutput(id, exec.Stdout, []byte("world")))
	must(r.fake.AppendOutput(id, exec.Stderr, []byte("oops")))

	read := func(stream port.Stream, off int64, limit int) port.OutputChunk {
		t.Helper()
		c, err := r.adapter.ReadOutput(ctx, port.OutputRequest{Command: id, Stream: stream, Offset: off, Limit: limit})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	if c := read(port.StreamStdout, 0, 100); string(c.Data) != "hello world" || c.Next != 11 || c.Gaps || c.End {
		t.Errorf("read all of a running command = %+v, want the data, Next 11, no end", c)
	}
	if c := read(port.StreamStdout, 0, 4); string(c.Data) != "hell" || c.Next != 4 || c.End {
		t.Errorf("read with a limit = %+v", c)
	}
	if c := read(port.StreamStdout, 4, 4); string(c.Data) != "o wo" || c.Next != 8 {
		t.Errorf("read from an offset = %+v", c)
	}
	if c := read(port.StreamStderr, 0, 100); string(c.Data) != "oops" || c.Next != 4 {
		t.Errorf("read stderr = %+v", c)
	}
	if c := read(port.StreamStdout, 11, 100); len(c.Data) != 0 || c.Next != 11 || c.End {
		t.Errorf("read at the saved end of a running command = %+v, want nothing and no end", c)
	}

	must(r.fake.AddGap(id, exec.Stdout, 5))
	must(r.fake.AppendOutput(id, exec.Stdout, []byte("!")))
	must(r.fake.Finish(id, 0))
	c := read(port.StreamStdout, 8, 100)
	if string(c.Data) != "rld!" || c.Next != 17 || !c.Gaps || !c.End {
		t.Errorf("read across a gap of a finished command = %+v, want rld!, Next 17, gaps, end", c)
	}
	checkAgentFieldsSet(t, c)
	if c := read(port.StreamStdout, 17, 100); len(c.Data) != 0 || !c.End || c.Next != 17 {
		t.Errorf("read at the end of a finished command = %+v", c)
	}
}

func TestExecFiles(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	ref := port.FileRef{Project: r.project, Path: "docs/a.txt"}
	if err := r.adapter.WriteFile(ctx, ref, []byte("one")); err != nil {
		t.Fatal(err)
	}
	if got, ok := r.fake.FileContent(exec.FileRef{Project: r.project, Path: "docs/a.txt"}); !ok || !bytes.Equal(got, []byte("one")) {
		t.Errorf("stored file = %q (%v)", got, ok)
	}
	got, err := r.adapter.ReadFile(ctx, ref)
	if err != nil || string(got) != "one" {
		t.Errorf("ReadFile = %q, %v", got, err)
	}
	_, err = r.adapter.ReadFile(ctx, port.FileRef{Project: r.project, Path: "missing"})
	checkExecErr(t, "missing file", err, port.ErrFileNotFound)

	r.fake.SetNotAllowed(exec.FileRef{Project: r.project, Path: "secret"}, true)
	_, err = r.adapter.ReadFile(ctx, port.FileRef{Project: r.project, Path: "secret"})
	checkExecErr(t, "not allowed", err, port.ErrPathNotAllowed)
	r.fake.SetSymlink(exec.FileRef{Project: r.project, Path: "link"}, true)
	err = r.adapter.WriteFile(ctx, port.FileRef{Project: r.project, Path: "link/x"}, nil)
	checkExecErr(t, "symlink", err, port.ErrSymlink)
	_, err = r.adapter.ReadFile(ctx, port.FileRef{Project: ids.New[ids.ProjectID](), Path: "a"})
	checkExecErr(t, "unknown project", err, port.ErrNoSuchProject)
	_, err = r.adapter.ReadFile(ctx, port.FileRef{Project: r.project, Path: "../x"})
	checkExecErr(t, "bad path", err, port.ErrInvalidRequest)
}

// TestExecInvalidRequests checks that a request exec cannot take, or must not
// take, is refused without a call.
func TestExecInvalidRequests(t *testing.T) {
	ctx := context.Background()
	r := newExecRig(t)
	r.sandbox(t)
	step := port.StepRequest{Project: r.project, Key: "k", Origin: "o", Args: []string{"x"}, Dir: execRoot}
	_, e1 := r.adapter.StartStep(ctx, step)
	step.Timeout = -time.Second
	_, e2 := r.adapter.StartStep(ctx, step)
	id := r.step(t, "real")
	before := len(r.fake.Calls())
	_, e3 := r.adapter.ReadOutput(ctx, port.OutputRequest{Command: id, Stream: "other", Limit: 1})
	_, e4 := r.adapter.ReadOutput(ctx, port.OutputRequest{Command: id, Stream: port.StreamStdout})
	_, e5 := r.adapter.ReadFile(ctx, port.FileRef{Path: "a"})
	e6 := r.adapter.WriteFile(ctx, port.FileRef{Path: "a"}, nil)
	for i, err := range []error{e1, e2, e3, e4, e5, e6} {
		checkExecErr(t, "request "+string(rune('1'+i)), err, port.ErrInvalidRequest)
	}
	if got := len(r.fake.Calls()); got != before {
		t.Errorf("exec was called %d times for invalid requests", got-before)
	}
	if n := len(r.fake.CommandRecords()); n != 1 {
		t.Errorf("%d commands recorded, want the one real step", n)
	}
	_, err := r.adapter.CreateProjectSandbox(ctx, port.ProjectSandboxRequest{Key: "k2", Project: r.project, Root: "relative"})
	checkExecErr(t, "relative root", err, port.ErrInvalidRequest)
}

type execFailing struct {
	exec.Sandboxes
	err error
}

func (s execFailing) Create(context.Context, exec.CreateRequest) (ids.SandboxID, error) {
	return "", s.err
}

func TestExecErrorsMap(t *testing.T) {
	ctx := context.Background()
	hostErr := func(e error) error { return errors.Join(e, errors.New("dial unix /run/speed/daemon.sock: refused")) }
	sentinels := []struct{ exec, port error }{
		{exec.ErrInvalidRequest, port.ErrInvalidRequest},
		{exec.ErrNoSuchSandbox, port.ErrNoSuchSandbox},
		{exec.ErrSandboxDestroyed, port.ErrSandboxDestroyed},
		{exec.ErrDedicatedExists, port.ErrDedicatedExists},
		{exec.ErrNoSuchCommand, port.ErrNoSuchCommand},
		{exec.ErrNoSuchProject, port.ErrNoSuchProject},
		{exec.ErrIdempotencyConflict, port.ErrIdempotencyConflict},
		{exec.ErrBackendUnavailable, port.ErrBackendUnavailable},
		{exec.ErrNoQuota, port.ErrNoQuota},
		{exec.ErrCommandsRunning, port.ErrCommandsRunning},
		{exec.ErrImageUnusable, port.ErrImageUnusable},
		{exec.ErrFileNotFound, port.ErrFileNotFound},
		{exec.ErrPathNotAllowed, port.ErrPathNotAllowed},
		{exec.ErrSymlink, port.ErrSymlink},
	}
	if len(sentinels) != len(execErrors) {
		t.Errorf("%d sentinel errors tested, table has %d", len(sentinels), len(execErrors))
	}
	for _, m := range sentinels {
		a := NewExec(execFailing{err: hostErr(m.exec)}, nil, nil, nil, execImage)
		_, err := a.CreateProjectSandbox(ctx, port.ProjectSandboxRequest{})
		checkExecErr(t, m.exec.Error(), err, m.port)
		if !errors.Is(err, m.exec) {
			t.Errorf("%v: exec's error left the chain", m.exec)
		}
		if strings.Contains(err.Error(), "/run/speed") || strings.Contains(err.Error(), "exec:") {
			t.Errorf("%v: text %q carries exec's text", m.exec, err)
		}
	}

	// An error that is no sentinel is a failure of the operation, and a
	// context error stays visible.
	a := NewExec(execFailing{err: context.Canceled}, nil, nil, nil, execImage)
	_, err := a.CreateProjectSandbox(ctx, port.ProjectSandboxRequest{})
	if !errors.Is(err, context.Canceled) || err.Error() != "exec create project sandbox failed" {
		t.Errorf("other error = %v", err)
	}
	for _, e := range execPortErrors {
		if errors.Is(err, e) {
			t.Errorf("other error matches %v", e)
		}
	}
}

func TestExecTypedErrors(t *testing.T) {
	ctx := context.Background()
	create := func(err error, root string) error {
		a := NewExec(execFailing{err: err}, nil, nil, nil, execImage)
		_, got := a.CreateProjectSandbox(ctx, port.ProjectSandboxRequest{Root: root})
		return got
	}
	err := create(&exec.MountRejectedError{Dir: execRoot}, execRoot)
	var mr *port.MountRejectedError
	if !errors.As(err, &mr) || mr.Dir != execRoot {
		t.Errorf("mount rejected for the root = %v, want Dir %q", err, execRoot)
	}
	checkExecErr(t, "mount rejected", err, port.ErrMountRejected)
	err = create(&exec.MountRejectedError{Dir: "/srv/host/programs"}, execRoot)
	if !errors.As(err, &mr) || mr.Dir != "" || strings.Contains(err.Error(), "/srv/host") {
		t.Errorf("mount rejected for another directory = %v, want no directory", err)
	}

	cause := errors.New("raw backend text at /var/lib/speed")
	err = create(&exec.PrepareError{Step: exec.StepDelivery, Err: cause}, execRoot)
	var pe *port.PrepareError
	if !errors.As(err, &pe) || pe.Step != port.PrepareStepDelivery {
		t.Errorf("prepare error = %v, want the delivery step", err)
	}
	checkExecErr(t, "prepare", err, port.ErrPrepareFailed)
	if !errors.Is(err, cause) || strings.Contains(err.Error(), "/var/lib") {
		t.Errorf("prepare error %q: cause in chain = %v, want the cause kept and its text not", err, errors.Is(err, cause))
	}

	for _, unknown := range []error{
		&exec.PrepareError{Step: "other"}, &exec.MountRejectedError{},
	} {
		if err := create(unknown, ""); err == nil {
			t.Errorf("%v: no error", unknown)
		}
	}
	bad := create(&exec.DirNotAllowedError{Dir: "/x", Reason: "odd"}, "")
	checkExecErr(t, "unknown dir reason", bad, port.ErrDirNotAllowed)
	var dn *port.DirNotAllowedError
	if errors.As(bad, &dn) {
		t.Errorf("unknown dir reason gave a typed error %+v", dn)
	}
	bad = create(&exec.NotStartedError{Reason: "odd"}, "")
	checkExecErr(t, "unknown not-started reason", bad, port.ErrStepNotStarted)
	bad = create(&exec.BadNameError{Name: "n", Reason: "odd"}, "")
	checkExecErr(t, "unknown bad-name reason", bad, port.ErrBadName)
	checkAgentFieldsSet(t, port.BadNameError{Name: "n", Reason: port.BadNameReasonReserved, Module: "m"},
		port.StepNotStartedError{Reason: port.StepNotStartedReasonSandboxDestroyed, Missing: []port.MissingCredential{{}}})
}

type execUnknownValues struct {
	exec.Commands
	info   exec.CommandInfo
	result exec.StartResult
}

func (c execUnknownValues) Get(context.Context, ids.CommandID) (exec.CommandInfo, error) {
	return c.info, nil
}

func (c execUnknownValues) Start(context.Context, exec.StartRequest) (exec.StartResult, error) {
	return c.result, nil
}

// TestExecUnknownValues checks that a value exec returns and the port has no
// counterpart for fails the call, naming only the category, and returns no
// partial value.
func TestExecUnknownValues(t *testing.T) {
	ctx := context.Background()
	fake := exectest.New()
	cases := map[string]execUnknownValues{
		"command state": {info: exec.CommandInfo{State: "odd"}, result: exec.StartResult{State: "odd"}},
		"end reason":    {info: exec.CommandInfo{State: exec.CommandFinished, Reason: "odd"}},
	}
	for category, c := range cases {
		a := NewExec(fake.Sandboxes(), c, fake.Files(), fake.Credentials(), execImage)
		st, err := a.Command(ctx, "c")
		if err == nil || !reflect.DeepEqual(st, port.CommandStatus{}) ||
			err.Error() != "flow exec adapter: exec returned an unknown "+category {
			t.Errorf("%s: Command = %+v, %v; want no value and an error naming only the category", category, st, err)
		}
	}
	a := NewExec(fake.Sandboxes(), cases["command state"], fake.Files(), fake.Credentials(), execImage)
	s, err := a.StartStep(ctx, port.StepRequest{Project: "p", Key: "k", Origin: "o", Args: []string{"x"}, Dir: "/d", Timeout: time.Second})
	if err == nil || s != (port.StepStart{}) || err.Error() != "flow exec adapter: exec returned an unknown command state" {
		t.Errorf("StartStep with an unknown state = %+v, %v", s, err)
	}
	fake.SetCredentialMissing("A", "odd")
	m, err := a.CheckCredentials(ctx, []string{"A"})
	if err == nil || m != nil || err.Error() != "flow exec adapter: exec returned an unknown missing reason" {
		t.Errorf("CheckCredentials with an unknown reason = %+v, %v", m, err)
	}
	if !slices.Contains(fake.Calls(), exectest.MethodCheck) {
		t.Errorf("CheckCredentials did not reach exec")
	}
}
