package assembly

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/train/port"
)

var ctx = context.Background()

type execRig struct {
	fake    *exectest.Fake
	adapter *execAdapter
	project ids.ProjectID
	sandbox ids.SandboxID
}

func newExecRig(t *testing.T) *execRig {
	t.Helper()
	f := exectest.New()
	p := ids.New[ids.ProjectID]()
	f.AddProject(p)
	sb, err := f.Sandboxes().Create(ctx, exec.CreateRequest{
		Key: "sandbox-key", Project: p, Kind: exec.KindDedicated, Declaration: exec.Declaration{Image: "img"},
	})
	if err != nil {
		t.Fatalf("create sandbox: %v", err)
	}
	return &execRig{fake: f, adapter: newExecAdapter(f.Sandboxes(), f.Commands(), f.Credentials()), project: p, sandbox: sb}
}

func (r *execRig) step(key string) port.StepRequest {
	return port.StepRequest{
		Project: r.project, Key: ids.IdempotencyKey(key), Source: "train-build", Args: []string{"replay", "--x"},
		WorkDir: "/work", Timeout: time.Minute, MainClone: "/main",
	}
}

// start starts a step without a main clone, so that steps of one rig never queue behind each other.
func (r *execRig) start(t *testing.T, key string) ids.CommandID {
	t.Helper()
	q := r.step(key)
	q.MainClone = ""
	s, err := r.adapter.StartStep(ctx, q)
	if err != nil || s.Command == "" {
		t.Fatalf("StartStep = %+v, %v", s, err)
	}
	return s.Command
}

// causelessUnknown leaves the outcome of every start unknown without a cause, which the double itself never does.
type causelessUnknown struct{ exec.Commands }

func (c causelessUnknown) Start(ctx context.Context, req exec.StartRequest) (exec.StartResult, error) {
	res, err := c.Commands.Start(ctx, req)
	res.Unknown, res.Cause = true, nil
	return res, err
}

func TestExecAdapterStartStep(t *testing.T) {
	t.Run("argv and fields", func(t *testing.T) {
		r := newExecRig(t)
		s, err := r.adapter.StartStep(ctx, r.step("k1"))
		if err != nil {
			t.Fatal(err)
		}
		info, err := r.fake.Commands().Get(ctx, s.Command)
		if err != nil {
			t.Fatal(err)
		}
		if info.MainClone != "/main" {
			t.Errorf("main clone = %q, want /main", info.MainClone)
		}
		if want := []string{"/opt/deepflow/bin/deepflow-step", "replay", "--x"}; !slices.Equal(info.Argv, want) {
			t.Errorf("argv = %v, want %v", info.Argv, want)
		}
		if info.Sandbox != r.sandbox || info.Origin != "train-build" || info.Dir != "/work" ||
			info.Timeout != time.Minute || len(info.Credentials) != 0 {
			t.Errorf("command = %+v", info)
		}
	})
	t.Run("empty main clone and credentials", func(t *testing.T) {
		r := newExecRig(t)
		q := r.step("k1")
		q.MainClone, q.Args, q.Credentials = "", nil, []string{"TOKEN_A", "TOKEN_B"}
		s, err := r.adapter.StartStep(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		info, _ := r.fake.Commands().Get(ctx, s.Command)
		if info.MainClone != "" || !slices.Equal(info.Credentials, q.Credentials) || len(info.Argv) != 1 {
			t.Errorf("command = %+v", info)
		}
	})
	t.Run("missing credentials", func(t *testing.T) {
		r := newExecRig(t)
		r.fake.SetCredentialMissing("TOKEN_B", exec.MissingAbsent)
		q := r.step("k1")
		q.Credentials = []string{"TOKEN_A", "TOKEN_B"}
		s, err := r.adapter.StartStep(ctx, q)
		if err != nil || s.Command != "" || !slices.Equal(s.MissingCredentials, []string{"TOKEN_B"}) {
			t.Fatalf("StartStep = %+v, %v; want TOKEN_B missing and no error", s, err)
		}
		if n := len(r.fake.CommandRecords()); n != 0 {
			t.Errorf("%d commands recorded, want none", n)
		}
	})
	t.Run("unknown start", func(t *testing.T) {
		r := newExecRig(t)
		r.fake.NextStartUnknown()
		s, err := r.adapter.StartStep(ctx, r.step("k1"))
		if err != nil || !s.Unknown || s.Command == "" || s.UnknownReason != "backend-unreachable" {
			t.Fatalf("StartStep = %+v, %v", s, err)
		}
		if strings.Contains(s.UnknownReason, "exec") {
			t.Errorf("reason %q carries exec text", s.UnknownReason)
		}
	})
	t.Run("unknown start without a cause", func(t *testing.T) {
		r := newExecRig(t)
		r.adapter.commands = causelessUnknown{r.fake.Commands()}
		s, err := r.adapter.StartStep(ctx, r.step("k1"))
		if err != nil || !s.Unknown || s.Command == "" || s.UnknownReason != "unspecified" {
			t.Fatalf("StartStep = %+v, %v; want an unknown start for an unspecified reason", s, err)
		}
	})
	t.Run("suspended sandbox", func(t *testing.T) {
		r := newExecRig(t)
		if err := r.fake.Sandboxes().Suspend(ctx, exec.ByID(r.sandbox)); err != nil {
			t.Fatal(err)
		}
		if _, err := r.adapter.StartStep(ctx, r.step("k1")); !errors.Is(err, port.ErrSandboxSuspended) {
			t.Errorf("error = %v, want ErrSandboxSuspended", err)
		}
	})
}

func TestExecAdapterCommand(t *testing.T) {
	r := newExecRig(t)
	status := func(id ids.CommandID) port.CommandStatus {
		t.Helper()
		st, err := r.adapter.Command(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		return st
	}

	running := r.start(t, "k-run")
	if st := status(running); st.State != port.CommandRunning || !st.ConfirmedStarted || !st.BackendReachable ||
		st.StartedAt.IsZero() || !st.EndedAt.IsZero() {
		t.Errorf("running = %+v", st)
	}
	r.fake.SetBackendUnreachable(true)
	if st := status(running); st.BackendReachable {
		t.Errorf("running with the backend unreachable = %+v", st)
	}
	r.fake.SetBackendUnreachable(false)

	exited := r.start(t, "k-exit")
	_ = r.fake.Finish(exited, 3)
	if st := status(exited); st.State != port.CommandEnded || st.EndReason != port.EndExited || st.ExitCode != 3 || st.EndedAt.IsZero() {
		t.Errorf("exited = %+v", st)
	}

	for _, c := range []struct {
		reason exec.EndReason
		want   port.EndReason
	}{
		{exec.EndTimeout, port.EndTimeout},
		{exec.EndLost, port.EndLost},
		{exec.EndCancelled, port.EndLost},
		{exec.EndSandboxDestroyed, port.EndLost},
	} {
		id := r.start(t, "k-"+string(c.reason))
		if err := r.fake.End(id, c.reason); err != nil {
			t.Fatal(err)
		}
		if st := status(id); st.State != port.CommandEnded || st.EndReason != c.want {
			t.Errorf("%s: status = %+v, want reason %s", c.reason, st, c.want)
		}
	}

	r.fake.NextStartUnknown()
	q := r.step("k-unknown")
	q.MainClone = ""
	s, err := r.adapter.StartStep(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	_ = r.fake.ResolveUnknown(s.Command, false)
	if st := status(s.Command); st.EndReason != port.EndLost || st.ConfirmedStarted {
		t.Errorf("never started = %+v", st)
	}
}

func readAll(t *testing.T, r *execRig, id ids.CommandID, req port.OutputRequest) port.OutputChunk {
	t.Helper()
	req.Command = id
	c, err := r.adapter.ReadOutput(ctx, req)
	if err != nil {
		t.Fatalf("ReadOutput(%+v): %v", req, err)
	}
	return c
}

func TestExecAdapterReadOutput(t *testing.T) {
	r := newExecRig(t)
	id := r.start(t, "k1")
	_ = r.fake.AppendOutput(id, exec.Stdout, []byte("abc"))
	_ = r.fake.AppendOutput(id, exec.Stdout, []byte("def"))
	_ = r.fake.AddGap(id, exec.Stdout, 5)
	_ = r.fake.AppendOutput(id, exec.Stdout, []byte("gh"))
	_ = r.fake.AppendOutput(id, exec.Stderr, []byte("err"))

	t.Run("chunks join up to a gap", func(t *testing.T) {
		c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Limit: 100})
		if string(c.Data) != "abcdef" || c.Next != 11 || c.Ended {
			t.Errorf("chunk = %q next %d ended %v; want abcdef, the end of the gap 11", c.Data, c.Next, c.Ended)
		}
		if c.Next <= int64(len(c.Data)) {
			t.Error("a gap must show as Next beyond Offset plus the data length")
		}
	})
	t.Run("limit", func(t *testing.T) {
		c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Limit: 4})
		if string(c.Data) != "abcd" || c.Next != 4 {
			t.Errorf("chunk = %q next %d", c.Data, c.Next)
		}
		c = readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 4, Limit: 4})
		if string(c.Data) != "ef" || c.Next != 11 {
			t.Errorf("chunk = %q next %d", c.Data, c.Next)
		}
	})
	t.Run("gap first", func(t *testing.T) {
		c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 6, Limit: 100})
		if len(c.Data) != 0 || c.Next != 11 {
			t.Errorf("chunk = %q next %d; want no data, next 11", c.Data, c.Next)
		}
	})
	t.Run("after the gap and the other stream", func(t *testing.T) {
		if c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 11, Limit: 100}); string(c.Data) != "gh" || c.Next != 13 || c.Ended {
			t.Errorf("chunk = %+v", c)
		}
		if c := readAll(t, r, id, port.OutputRequest{Stream: port.Stderr, Limit: 100}); string(c.Data) != "err" || c.Next != 3 {
			t.Errorf("chunk = %+v", c)
		}
	})
	t.Run("follow returns at once when there are bytes", func(t *testing.T) {
		c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 11, Limit: 100, Follow: true})
		if string(c.Data) != "gh" || c.Ended {
			t.Errorf("chunk = %+v", c)
		}
	})
	t.Run("end", func(t *testing.T) {
		_ = r.fake.Finish(id, 0)
		if c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 13, Limit: 100, Follow: true}); len(c.Data) != 0 || c.Next != 13 || !c.Ended {
			t.Errorf("follow at the end = %+v", c)
		}
		if c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 13, Limit: 100}); !c.Ended {
			t.Errorf("read at the end of a finished command = %+v", c)
		}
		if c := readAll(t, r, id, port.OutputRequest{Stream: port.Stdout, Offset: 11, Limit: 100}); string(c.Data) != "gh" || !c.Ended {
			t.Errorf("last chunk of a finished command = %+v", c)
		}
	})
	t.Run("bad requests", func(t *testing.T) {
		if _, err := r.adapter.ReadOutput(ctx, port.OutputRequest{Command: id, Stream: port.Stdout}); err == nil {
			t.Error("a limit of zero was accepted")
		}
		if _, err := r.adapter.ReadOutput(ctx, port.OutputRequest{Command: ids.New[ids.CommandID](), Stream: port.Stdout, Limit: 1}); !errors.Is(err, port.ErrCommandNotFound) {
			t.Errorf("error = %v, want ErrCommandNotFound", err)
		}
	})
}

func TestExecAdapterSandboxAndCredentials(t *testing.T) {
	r := newExecRig(t)
	if err := r.fake.Sandboxes().Suspend(ctx, exec.ByID(r.sandbox)); err != nil {
		t.Fatal(err)
	}
	if err := r.adapter.ResumeProjectSandbox(ctx, r.project); err != nil {
		t.Fatalf("ResumeProjectSandbox: %v", err)
	}
	rec, _ := r.fake.SandboxRecord(r.sandbox)
	if rec.State != exec.SandboxRunning {
		t.Errorf("sandbox state = %s, want running", rec.State)
	}
	if err := r.adapter.ResumeProjectSandbox(ctx, ids.New[ids.ProjectID]()); err == nil {
		t.Error("resume of a project without a sandbox succeeded")
	}

	r.fake.SetCredentialMissing("B_TOKEN", exec.MissingAbsent)
	r.fake.SetCredentialMissing("A_TOKEN", exec.MissingUnreadable)
	missing, err := r.adapter.CheckCredentials(ctx, []string{"C_TOKEN", "B_TOKEN", "A_TOKEN"})
	if err != nil || !slices.Equal(missing, []string{"B_TOKEN", "A_TOKEN"}) {
		t.Errorf("CheckCredentials = %v, %v; want B_TOKEN, A_TOKEN in the order given", missing, err)
	}
	if missing, err = r.adapter.CheckCredentials(ctx, []string{"C_TOKEN"}); err != nil || len(missing) != 0 {
		t.Errorf("CheckCredentials = %v, %v; want none", missing, err)
	}
}

func TestExecAdapterErrors(t *testing.T) {
	const raw = "backend detail /srv/host/path secret-text"
	r := newExecRig(t)
	id := r.start(t, "k1")
	calls := map[string]func() error{
		"resume": func() error { return r.adapter.ResumeProjectSandbox(ctx, r.project) },
		"check": func() error {
			_, err := r.adapter.CheckCredentials(ctx, []string{"A"})
			return err
		},
		"start": func() error {
			_, err := r.adapter.StartStep(ctx, r.step("k2"))
			return err
		},
		"command": func() error {
			_, err := r.adapter.Command(ctx, id)
			return err
		},
		"output": func() error {
			_, err := r.adapter.ReadOutput(ctx, port.OutputRequest{Command: id, Stream: port.Stdout, Limit: 1, Follow: true})
			return err
		},
	}
	methods := map[string]exectest.Method{
		"resume": exectest.MethodResume, "check": exectest.MethodCheck, "start": exectest.MethodStart,
		"command": exectest.MethodGet, "output": exectest.MethodReadOutput,
	}
	mapped := []struct {
		in   error
		want error
	}{
		{exec.ErrBackendUnavailable, port.ErrBackendUnreachable},
		{exec.ErrNoQuota, port.ErrNoCapacity},
		{exec.ErrNoSuchCommand, port.ErrCommandNotFound},
		{context.Canceled, context.Canceled},
		{context.DeadlineExceeded, context.DeadlineExceeded},
	}
	for name, call := range calls {
		m := methods[name]
		for _, c := range mapped {
			r.fake.FailNext(m, c.in)
			if err := call(); !errors.Is(err, c.want) || err.Error() != c.want.Error() {
				t.Errorf("%s: %v gave %v, want %v", name, c.in, err, c.want)
			}
		}
		r.fake.FailNext(m, &exec.MountRejectedError{Dir: "/mnt/x"})
		var mr *port.MountRejectedError
		if err := call(); !errors.As(err, &mr) || mr.Directory != "/mnt/x" {
			t.Errorf("%s: mount rejection gave %v", name, err)
		}
		cause := errors.New(raw)
		r.fake.FailNext(m, cause)
		err := call()
		if err == nil || strings.Contains(err.Error(), "secret-text") || strings.Contains(err.Error(), "/srv") || !strings.Contains(err.Error(), "train exec") {
			t.Errorf("%s: unlisted error gave %v; want a fixed text without the cause's words", name, err)
		}
		if !errors.Is(err, cause) {
			t.Errorf("%s: unlisted error %v does not unwrap to its cause", name, err)
		}
	}
}
