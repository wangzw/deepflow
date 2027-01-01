package assembly

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
)

var fakeNow = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

func newExecAdapter() (*exectest.Fake, *execAdapter) {
	f := exectest.New(exectest.WithClock(func() time.Time { return fakeNow }))
	return f, &execAdapter{sandboxes: f.Sandboxes(), commands: f.Commands(), files: f.Files(), creds: f.Credentials()}
}

func newSandbox(t *testing.T, a *execAdapter) ids.SandboxID {
	t.Helper()
	id, err := a.CreateSandbox(t.Context(), port.SandboxSpec{Key: ids.IdempotencyKey("sandbox-" + string(ids.New[ids.RunID]())), Session: ids.New[ids.SessionID](), Image: "deepflow/session:test"})
	if err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	return id
}

func startCommand(t *testing.T, a *execAdapter, sandbox ids.SandboxID, keepStdin bool) ids.CommandID {
	t.Helper()
	st, err := a.StartCommand(t.Context(), port.CommandSpec{Key: ids.IdempotencyKey("command-" + string(ids.New[ids.RunID]())), Run: ids.New[ids.RunID](), Sandbox: sandbox, Args: []string{"claude"}, WorkDir: "/srv/p", KeepStdinOpen: keepStdin})
	if err != nil {
		t.Fatalf("StartCommand: %v", err)
	}
	return st.ID
}

// sameError reports whether got is want: the same refusal reason and missing
// names, the same refused directory, or else a match with errors.Is.
func sameError(got, want error) bool {
	if w, ok := errors.AsType[*port.StartRefusedError](want); ok {
		g, ok := errors.AsType[*port.StartRefusedError](got)
		return ok && g.Reason == w.Reason && slices.Equal(g.Missing, w.Missing)
	}
	if w, ok := errors.AsType[*port.MountRejectedError](want); ok {
		g, ok := errors.AsType[*port.MountRejectedError](got)
		return ok && g.Dir == w.Dir
	}
	return errors.Is(got, want)
}

func refused(reason agent.NotStartedReason, missing ...string) error {
	return &port.StartRefusedError{Reason: reason, Missing: missing}
}

// createFails answers every Create with id and err.
type createFails struct {
	exec.Sandboxes
	id  ids.SandboxID
	err error
}

func (s createFails) Create(context.Context, exec.CreateRequest) (ids.SandboxID, error) {
	return s.id, s.err
}

// TestExecAdapterSandboxes checks the create request and the mapping of
// every sandbox error, and that suspending a destroyed sandbox and
// destroying an unknown one succeed.
func TestExecAdapterSandboxes(t *testing.T) {
	ctx := t.Context()
	f, a := newExecAdapter()
	project, session := ids.New[ids.ProjectID](), ids.New[ids.SessionID]()
	f.AddProject(project)
	spec := port.SandboxSpec{
		Key: "run/sandbox", Session: session, Project: project, Image: "deepflow/session:test",
		Mounts: []port.Mount{{Host: "/srv/p", Sandbox: "/srv/p"}, {Host: "/srv/claude", Sandbox: "/srv/claude", ReadOnly: true}},
		Env:    map[string]string{"DEEPFLOW_X": "1"},
	}
	id, err := a.CreateSandbox(ctx, spec)
	if err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	rec, _ := f.SandboxRecord(id)
	want := exec.CreateRequest{
		Key: spec.Key, Project: project, Kind: exec.KindSession,
		Labels: map[string]string{"session": string(session), "project": string(project)},
		Declaration: exec.Declaration{
			Image: spec.Image, Env: spec.Env,
			Mounts: []exec.Mount{{HostPath: "/srv/p"}, {HostPath: "/srv/claude", ReadOnly: true}},
		},
	}
	if !reflect.DeepEqual(rec.Request, want) {
		t.Errorf("Create request = %+v, want %+v", rec.Request, want)
	}
	service, err := a.CreateSandbox(ctx, port.SandboxSpec{Key: "service/sandbox", Session: session, Image: spec.Image})
	if rec, _ := f.SandboxRecord(service); err != nil || !maps1(rec.Request.Labels, "session", string(session)) {
		t.Errorf("service-level labels = %v, %v; want only the session", rec.Request.Labels, err)
	}
	moved := spec
	moved.Key, moved.Mounts = "moved/sandbox", []port.Mount{{Host: "/srv/p", Sandbox: "/work"}}
	if _, err := a.CreateSandbox(ctx, moved); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("mount at another path: error = %v, want ErrInvalidRequest", err)
	}

	for i, c := range []struct {
		inject, want error
	}{
		{exec.ErrNoQuota, refused(agent.NotStartedNoCapacity)},
		{exec.ErrImageUnusable, refused(agent.NotStartedImageUnusable)},
		{exec.ErrSandboxDestroyed, refused(agent.NotStartedSandboxUnavailable)},
		{exec.ErrNoSuchProject, refused(agent.NotStartedSandboxUnavailable)},
		{&exec.MountRejectedError{Dir: "/srv/p"}, &port.MountRejectedError{Dir: "/srv/p"}},
		{exec.ErrBackendUnavailable, port.ErrBackendUnreachable},
		{&exec.PrepareError{Step: exec.StepTools}, port.ErrBackendUnreachable},
	} {
		f.FailNext(exectest.MethodCreate, c.inject)
		spec.Key = ids.IdempotencyKey(fmt.Sprintf("row-%d", i))
		if _, err := a.CreateSandbox(ctx, spec); !sameError(err, c.want) {
			t.Errorf("Create failing with %v: error = %v, want %v", c.inject, err, c.want)
		}
		f.FailNext(exectest.MethodResume, c.inject)
		if err := a.ResumeSandbox(ctx, id); !sameError(err, c.want) {
			t.Errorf("Resume failing with %v: error = %v, want %v", c.inject, err, c.want)
		}
	}
	if err := a.ResumeSandbox(ctx, ids.New[ids.SandboxID]()); !errors.Is(err, port.ErrUnknownSandbox) {
		t.Errorf("Resume of an unknown sandbox: error = %v", err)
	}
	recorded := ids.New[ids.SandboxID]()
	withID := &execAdapter{sandboxes: createFails{Sandboxes: f.Sandboxes(), id: recorded, err: exec.ErrBackendUnavailable}}
	if got, err := withID.CreateSandbox(ctx, spec); got != recorded || !errors.Is(err, port.ErrBackendUnreachable) {
		t.Errorf("Create with an id and an error = %q, %v; want %q, ErrBackendUnreachable", got, err, recorded)
	}

	if err := a.SuspendSandbox(ctx, id); err != nil {
		t.Errorf("SuspendSandbox: %v", err)
	}
	if rec, _ := f.SandboxRecord(id); rec.State != exec.SandboxSuspended {
		t.Errorf("state after suspend = %s", rec.State)
	}
	if err := a.DestroySandbox(ctx, id); err != nil {
		t.Errorf("DestroySandbox: %v", err)
	}
	if err := a.SuspendSandbox(ctx, id); err != nil {
		t.Errorf("SuspendSandbox of a destroyed sandbox: %v", err)
	}
	if err := a.DestroySandbox(ctx, ids.New[ids.SandboxID]()); err != nil {
		t.Errorf("DestroySandbox of an unknown sandbox: %v", err)
	}
	if err := a.SuspendSandbox(ctx, ids.New[ids.SandboxID]()); !errors.Is(err, port.ErrUnknownSandbox) {
		t.Errorf("SuspendSandbox of an unknown sandbox: error = %v", err)
	}
}

// maps1 reports whether m holds exactly the pair k, v.
func maps1(m map[string]string, k, v string) bool {
	return len(m) == 1 && m[k] == v
}

// TestExecAdapterCommands checks the start request, the refusals, an
// unknown start and the mapping of every command state and end reason.
func TestExecAdapterCommands(t *testing.T) {
	ctx := t.Context()
	f, a := newExecAdapter()
	sandbox := newSandbox(t, a)
	run := ids.New[ids.RunID]()
	spec := port.CommandSpec{
		Key: "run/command", Run: run, Sandbox: sandbox, Args: []string{"claude", "-p"},
		Env: map[string]string{"DEEPFLOW_X": "1"}, WorkDir: "/srv/p", Credentials: []string{"A_KEY"}, KeepStdinOpen: true,
	}
	st, startErr := a.StartCommand(ctx, spec)
	if startErr != nil || st.Unknown || st.ID == "" {
		t.Fatalf("StartCommand = %+v, %v", st, startErr)
	}
	rec, _ := f.CommandRecord(st.ID)
	want := exec.StartRequest{
		Sandbox: exec.ByID(sandbox), Key: spec.Key, Origin: exec.OriginID(run), Argv: spec.Args,
		Dir: spec.WorkDir, Env: spec.Env, Credentials: spec.Credentials, KeepStdin: true,
	}
	if !reflect.DeepEqual(rec.Request, want) {
		t.Errorf("Start request = %+v, want %+v", rec.Request, want)
	}

	f.SetCredentialMissing("B_KEY", exec.MissingAbsent)
	suspended := newSandbox(t, a)
	if err := a.SuspendSandbox(ctx, suspended); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name    string
		sandbox ids.SandboxID
		creds   []string
		want    error
	}{
		{"credentials missing", sandbox, []string{"A_KEY", "B_KEY"}, refused(agent.NotStartedCredentialsMissing, "B_KEY")},
		{"sandbox suspended", suspended, nil, refused(agent.NotStartedSandboxUnavailable)},
		{"no such sandbox", ids.New[ids.SandboxID](), nil, refused(agent.NotStartedSandboxUnavailable)},
	} {
		s := spec
		s.Key, s.Sandbox, s.Credentials = ids.IdempotencyKey(strings.ReplaceAll(c.name, " ", "-")), c.sandbox, c.creds
		if _, err := a.StartCommand(ctx, s); !sameError(err, c.want) {
			t.Errorf("%s: error = %v, want %v", c.name, err, c.want)
		}
	}
	f.NextStartUnknown()
	spec.Key = "unknown/command"
	unknown, err := a.StartCommand(ctx, spec)
	if err != nil || !unknown.Unknown || unknown.ID == "" || !strings.Contains(unknown.Reason, "backend unreachable") || strings.Contains(unknown.Reason, "exec:") {
		t.Errorf("unknown start = %+v, %v; want Unknown with the cause's class", unknown, err)
	}

	code := func(n int) *int { return &n }
	ended := func(r port.EndReason, exit *int) port.CommandStatus {
		return port.CommandStatus{State: port.CommandEnded, EndReason: r, ExitCode: exit, BackendReachable: true}
	}
	neverStarted := ended(port.EndLost, nil)
	neverStarted.NeverConfirmedStarted = true
	for _, c := range []struct {
		name string
		end  func(ids.CommandID) error
		want port.CommandStatus
	}{
		{"running", func(id ids.CommandID) error { return f.AppendOutput(id, exec.Stdout, []byte("x")) }, port.CommandStatus{State: port.CommandRunning, LastOutputAt: fakeNow, BackendReachable: true}},
		{"exited", func(id ids.CommandID) error { return f.Finish(id, 3) }, ended(port.EndExited, code(3))},
		{"timeout", func(id ids.CommandID) error { return f.EndWithCode(id, exec.EndTimeout, 137) }, ended(port.EndExited, code(137))},
		{"cancelled", func(id ids.CommandID) error { return f.End(id, exec.EndCancelled) }, ended(port.EndCancelled, nil)},
		{"sandbox destroyed", func(id ids.CommandID) error { return f.End(id, exec.EndSandboxDestroyed) }, ended(port.EndSandboxDestroyed, nil)},
		{"lost after starting", func(id ids.CommandID) error { return f.End(id, exec.EndLost) }, ended(port.EndLost, nil)},
		{"lost never started", func(id ids.CommandID) error { return f.ResolveUnknown(id, false) }, neverStarted},
	} {
		id := startCommand(t, a, sandbox, false)
		if c.name == "lost never started" {
			id = unknown.ID
		}
		if err := c.end(id); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if got, err := a.Command(ctx, id); err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: Command = %+v, %v; want %+v", c.name, got, err, c.want)
		}
	}
	f.SetBackendUnreachable(true)
	if got, err := a.Command(ctx, st.ID); err != nil || got.BackendReachable {
		t.Errorf("Command while the backend is unreachable = %+v, %v", got, err)
	}
	if _, err := a.Command(ctx, ids.New[ids.CommandID]()); !errors.Is(err, port.ErrUnknownCommand) {
		t.Errorf("Command of an unknown command: error = %v", err)
	}
}

// TestExecAdapterStdin checks the outcomes of writing to and closing stdin.
func TestExecAdapterStdin(t *testing.T) {
	ctx := t.Context()
	f, a := newExecAdapter()
	sandbox := newSandbox(t, a)
	open, shut := startCommand(t, a, sandbox, true), startCommand(t, a, sandbox, false)
	for _, c := range []struct {
		name   string
		id     ids.CommandID
		inject error
		want   port.InputResult
		target error
	}{
		{"written", open, nil, port.InputWritten, nil},
		{"stdin not kept", shut, nil, port.InputNotWritten, nil},
		{"result unknown", open, errors.New("connection reset"), port.InputUnknown, nil},
		{"no such command", ids.New[ids.CommandID](), nil, port.InputNotWritten, port.ErrUnknownCommand},
	} {
		if c.inject != nil {
			f.FailNext(exectest.MethodWriteStdin, c.inject)
		}
		got, err := a.WriteInput(ctx, c.id, []byte("line\n"))
		if got != c.want || (c.target != nil && !errors.Is(err, c.target)) || (c.want == port.InputWritten) != (err == nil) {
			t.Errorf("%s: WriteInput = %q, %v; want %q", c.name, got, err, c.want)
		}
	}
	if w := f.StdinWrites(open); len(w) != 1 || string(w[0]) != "line\n" {
		t.Errorf("stdin writes = %q", w)
	}

	if got, err := a.CloseInput(ctx, open); got != port.InputWritten || err != nil || f.StdinCloses(open) != 1 {
		t.Errorf("CloseInput = %q, %v; closes %d", got, err, f.StdinCloses(open))
	}
	f.NextStartUnknown()
	starting := startCommand(t, a, sandbox, true)
	if got, err := a.CloseInput(ctx, starting); got != port.InputNotWritten || err != nil {
		t.Errorf("CloseInput of a starting command = %q, %v; want not_written", got, err)
	}
	running := startCommand(t, a, sandbox, true)
	f.SetBackendUnreachable(true)
	if got, err := a.CloseInput(ctx, running); got != port.InputNotWritten || err != nil {
		t.Errorf("CloseInput while the backend is unreachable = %q, %v; want not_written", got, err)
	}
	if got, err := a.CloseInput(ctx, ids.New[ids.CommandID]()); got == port.InputNotWritten || !errors.Is(err, port.ErrUnknownCommand) {
		t.Errorf("CloseInput of an unknown command = %q, %v; want ErrUnknownCommand", got, err)
	}
	f.SetBackendUnreachable(false)
	if err := a.Cancel(ctx, running); err != nil || f.CancelRequests(running) != 1 {
		t.Errorf("Cancel = %v, requests %d", err, f.CancelRequests(running))
	}
}

// TestExecAdapterOutputAndFiles checks reading output items and the file,
// variable and credential calls with their errors.
func TestExecAdapterOutputAndFiles(t *testing.T) {
	ctx := t.Context()
	f, a := newExecAdapter()
	cmd := startCommand(t, a, newSandbox(t, a), false)
	for _, step := range []error{
		f.AppendOutput(cmd, exec.Stdout, []byte("ab")), f.AddGap(cmd, exec.Stdout, 3), f.AppendOutput(cmd, exec.Stdout, []byte("c")),
	} {
		if step != nil {
			t.Fatal(step)
		}
	}
	rd, openErr := a.OpenOutput(ctx, cmd, agent.OutputStdout, 0, false)
	if openErr != nil {
		t.Fatalf("OpenOutput: %v", openErr)
	}
	var items []agent.OutputItem
	for {
		it, err := rd.Next(ctx)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("Next: %v", err)
		}
		items = append(items, it)
	}
	if err := rd.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	wantItems := []agent.OutputItem{{Offset: 0, Data: []byte("ab")}, {Gap: &agent.Gap{From: 2, To: 5}}, {Offset: 5, Data: []byte("c")}}
	if !reflect.DeepEqual(items, wantItems) {
		t.Errorf("items = %+v, want %+v", items, wantItems)
	}
	if _, err := a.OpenOutput(ctx, cmd, agent.OutputStdout, 100, false); !errors.Is(err, agent.ErrInvalidRequest) {
		t.Errorf("OpenOutput beyond the end: error = %v", err)
	}
	if _, err := a.OpenOutput(ctx, ids.New[ids.CommandID](), agent.OutputStdout, 0, false); !errors.Is(err, port.ErrUnknownCommand) {
		t.Errorf("OpenOutput of an unknown command: error = %v", err)
	}

	project := ids.New[ids.ProjectID]()
	f.AddProject(project)
	file := port.FileRef{Project: project, Path: "runs/r1/expect.json"}
	if err := a.WriteFile(ctx, file, []byte("{}")); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if got, err := a.ReadFile(ctx, file); err != nil || string(got) != "{}" {
		t.Errorf("ReadFile = %q, %v", got, err)
	}
	entries, err := a.ListDir(ctx, port.FileRef{Project: project, Path: "runs"})
	if want := []port.DirEntry{{Name: "r1", Dir: true, ModTime: fakeNow}}; err != nil || !reflect.DeepEqual(entries, want) {
		t.Errorf("ListDir = %+v, %v; want %+v", entries, err, want)
	}
	if _, err := a.ReadFile(ctx, port.FileRef{Project: project, Path: "runs/none"}); !errors.Is(err, port.ErrFileNotFound) {
		t.Errorf("ReadFile of a missing file: error = %v", err)
	}
	if _, err := a.ListDir(ctx, port.FileRef{Project: project, Path: "none"}); !errors.Is(err, port.ErrFileNotFound) {
		t.Errorf("ListDir of a missing directory: error = %v", err)
	}
	if _, err := a.ReadFile(ctx, port.FileRef{Project: ids.New[ids.ProjectID](), Path: "x"}); !errors.Is(err, port.ErrUnknownProject) {
		t.Errorf("ReadFile in an unknown project: error = %v", err)
	}
	if err := a.DeclareEnv(ctx, []string{"DEEPFLOW_RUN_ID"}, []string{"DEEPFLOW_RUN_TOKEN_"}); err != nil {
		t.Fatalf("DeclareEnv: %v", err)
	}
	if names, prefixes, ok := f.Declared(agent.ModuleName); !ok || !slices.Equal(names, []string{"DEEPFLOW_RUN_ID"}) || !slices.Equal(prefixes, []string{"DEEPFLOW_RUN_TOKEN_"}) {
		t.Errorf("declared = %v, %v, %v", names, prefixes, ok)
	}
	f.SetCredentialMissing("B_KEY", exec.MissingUnreadable)
	if missing, err := a.CheckCredentials(ctx, []string{"A_KEY", "B_KEY"}); err != nil || !slices.Equal(missing, []string{"B_KEY"}) {
		t.Errorf("CheckCredentials = %v, %v; want [B_KEY]", missing, err)
	}
}

// TestExecAdapterActivity checks that only commands exec saw output from
// have an activity time.
func TestExecAdapterActivity(t *testing.T) {
	f, a := newExecAdapter()
	sandbox := newSandbox(t, a)
	spoke, silent := startCommand(t, a, sandbox, false), startCommand(t, a, sandbox, false)
	if err := f.AppendOutput(spoke, exec.Stderr, []byte("x")); err != nil {
		t.Fatal(err)
	}
	got, err := a.CommandActivity(t.Context(), nil, []ids.CommandID{spoke, silent, ids.New[ids.CommandID]()})
	if want := map[ids.CommandID]time.Time{spoke: fakeNow}; err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("CommandActivity = %v, %v; want %v", got, err, want)
	}
}

// TestExecAdapterErrorsCarryNoHostPath checks that mapped errors carry
// neither a path from the request or exec nor exec's wording.
func TestExecAdapterErrorsCarryNoHostPath(t *testing.T) {
	const hidden = "hidden/place"
	ctx := t.Context()
	f, a := newExecAdapter()
	project := ids.New[ids.ProjectID]()
	f.AddProject(project)
	sandbox := newSandbox(t, a)
	spec := port.SandboxSpec{Key: "k", Session: ids.New[ids.SessionID](), Image: "deepflow/session:test"}
	inside := port.FileRef{Project: project, Path: hidden + "/x"}
	errs := map[string]error{}

	f.FailNext(exectest.MethodCreate, &exec.MountRejectedError{Dir: "/srv/" + hidden})
	_, errs["mount rejected"] = a.CreateSandbox(ctx, spec)
	f.FailNext(exectest.MethodCreate, &exec.PrepareError{Step: exec.StepDelivery, Err: errors.New("copy /srv/" + hidden + ": denied")})
	_, errs["preparation"] = a.CreateSandbox(ctx, spec)
	_, errs["invalid start"] = a.StartCommand(ctx, port.CommandSpec{Key: "k", Run: ids.New[ids.RunID](), Sandbox: sandbox, Args: []string{"claude"}, WorkDir: hidden})
	f.SetNotAllowed(port2exec(inside), true)
	_, errs["path not allowed"] = a.ReadFile(ctx, inside)
	f.SetNotAllowed(port2exec(inside), false)
	f.SetSymlink(port2exec(inside), true)
	errs["symbolic link"] = a.WriteFile(ctx, inside, []byte("x"))
	f.FailNext(exectest.MethodCancel, errors.New("docker: /var/run/"+hidden))
	errs["cancel"] = a.Cancel(ctx, startCommand(t, a, sandbox, false))
	f.FailNext(exectest.MethodReadSessionRecord, fmt.Errorf("open /home/u/%s: %w", hidden, exec.ErrPathNotAllowed))
	_, errs["session record"] = recordsAdapter{files: f.Files()}.ReadSessionRecord(ctx, "p/s.jsonl")
	for name, err := range errs {
		if err == nil || strings.Contains(err.Error(), hidden) || strings.Contains(err.Error(), "exec:") {
			t.Errorf("%s: error %v carries a path or exec's wording", name, err)
		}
	}
}

func port2exec(f port.FileRef) exec.FileRef {
	return exec.FileRef{Project: f.Project, Path: f.Path}
}
