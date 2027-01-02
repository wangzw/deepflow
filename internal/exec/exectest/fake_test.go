package exectest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/files"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

var ctx = context.Background()

func mustNoErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func wantIs(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want one matching %v", err, target)
	}
}

func createReq(key string) exec.CreateRequest {
	return exec.CreateRequest{
		Key:         ids.IdempotencyKey(key),
		Kind:        exec.KindSession,
		Labels:      map[string]string{"role": "test"},
		Declaration: exec.Declaration{Image: "img"},
	}
}

func newSandbox(t *testing.T, f *Fake, key string) ids.SandboxID {
	t.Helper()
	id, err := f.Sandboxes().Create(ctx, createReq(key))
	mustNoErr(t, err)
	return id
}

func startReq(sb ids.SandboxID, key string) exec.StartRequest {
	return exec.StartRequest{
		Sandbox: exec.ByID(sb),
		Key:     ids.IdempotencyKey(key),
		Origin:  "run-1",
		Argv:    []string{"echo", "hi"},
		Dir:     "/work",
	}
}

func startCmd(t *testing.T, f *Fake, r exec.StartRequest) exec.StartResult {
	t.Helper()
	res, err := f.Commands().Start(ctx, r)
	mustNoErr(t, err)
	return res
}

func getInfo(t *testing.T, f *Fake, id ids.CommandID) exec.CommandInfo {
	t.Helper()
	i, err := f.Commands().Get(ctx, id)
	mustNoErr(t, err)
	return i
}

func TestFakeSandboxLifecycle(t *testing.T) {
	f := New()
	sb := f.Sandboxes()

	id := newSandbox(t, f, "k1")
	again, err := sb.Create(ctx, createReq("k1"))
	mustNoErr(t, err)
	if again != id {
		t.Fatalf("same key gave %s, want %s", again, id)
	}
	other := createReq("k1")
	other.Declaration.Image = "other"
	_, err = sb.Create(ctx, other)
	wantIs(t, err, exec.ErrIdempotencyConflict)
	_, err = sb.Create(ctx, exec.CreateRequest{})
	wantIs(t, err, exec.ErrInvalidRequest)

	res := startCmd(t, f, startReq(id, "c1"))
	wantIs(t, sb.Suspend(ctx, exec.ByID(id)), exec.ErrCommandsRunning)
	mustNoErr(t, f.Finish(res.ID, 0))
	mustNoErr(t, sb.Suspend(ctx, exec.ByID(id)))
	mustNoErr(t, sb.Suspend(ctx, exec.ByID(id)))
	if r, _ := f.SandboxRecord(id); r.State != exec.SandboxSuspended {
		t.Fatalf("state = %s", r.State)
	}
	_, err = f.Commands().Start(ctx, startReq(id, "c2"))
	var ns *exec.NotStartedError
	if !errors.As(err, &ns) || ns.Reason != exec.NotStartedSuspended {
		t.Fatalf("Start in a suspended sandbox = %v", err)
	}
	mustNoErr(t, sb.Resume(ctx, exec.ByID(id)))
	mustNoErr(t, sb.Resume(ctx, exec.ByID(id)))

	running := startCmd(t, f, startReq(id, "c3"))
	mustNoErr(t, sb.Destroy(ctx, id))
	if i := getInfo(t, f, running.ID); i.State != exec.CommandFinished || i.Reason != exec.EndSandboxDestroyed {
		t.Fatalf("command after destroy: %s %s", i.State, i.Reason)
	}
	mustNoErr(t, sb.Destroy(ctx, id))
	wantIs(t, sb.Resume(ctx, exec.ByID(id)), exec.ErrSandboxDestroyed)
	wantIs(t, sb.Suspend(ctx, exec.ByID(id)), exec.ErrSandboxDestroyed)
	_, err = sb.Create(ctx, createReq("k1"))
	wantIs(t, err, exec.ErrSandboxDestroyed)
	_, err = f.Commands().Start(ctx, startReq(id, "c4"))
	if !errors.As(err, &ns) || ns.Reason != exec.NotStartedDestroyed {
		t.Fatalf("Start in a destroyed sandbox = %v", err)
	}
	wantIs(t, sb.Destroy(ctx, ids.New[ids.SandboxID]()), exec.ErrNoSuchSandbox)

	proj := ids.New[ids.ProjectID]()
	ded := createReq("d1")
	ded.Kind, ded.Project = exec.KindDedicated, proj
	_, err = sb.Create(ctx, ded)
	wantIs(t, err, exec.ErrNoSuchProject)
	f.AddProject(proj)
	dedID, err := sb.Create(ctx, ded)
	mustNoErr(t, err)
	ded2 := ded
	ded2.Key = "d2"
	_, err = sb.Create(ctx, ded2)
	wantIs(t, err, exec.ErrDedicatedExists)
	mustNoErr(t, sb.Suspend(ctx, exec.DedicatedOf(proj)))
	mustNoErr(t, sb.Resume(ctx, exec.DedicatedOf(proj)))
	mustNoErr(t, sb.Destroy(ctx, dedID))
	wantIs(t, sb.Resume(ctx, exec.DedicatedOf(proj)), exec.ErrNoSuchSandbox)
	_, err = sb.Create(ctx, ded2)
	mustNoErr(t, err)
}

// TestFakeDestroyDedicated checks that DestroyDedicated destroys the project's dedicated sandbox even
// when the sandbox module lost it, answers nil when there is none, and takes injected failures.
func TestFakeDestroyDedicated(t *testing.T) {
	f := New()
	sb := f.Sandboxes()
	proj := ids.New[ids.ProjectID]()
	f.AddProject(proj)
	ded := createReq("d1")
	ded.Kind, ded.Project = exec.KindDedicated, proj
	id, err := sb.Create(ctx, ded)
	mustNoErr(t, err)
	mustNoErr(t, f.LoseSandbox(id))

	mustNoErr(t, sb.DestroyDedicated(ctx, proj))
	if r, _ := f.SandboxRecord(id); r.State != exec.SandboxDestroyed {
		t.Fatalf("state = %s, want destroyed", r.State)
	}
	mustNoErr(t, sb.DestroyDedicated(ctx, proj))
	ded.Key = "d2"
	_, err = sb.Create(ctx, ded)
	mustNoErr(t, err)

	wantIs(t, sb.DestroyDedicated(ctx, ""), exec.ErrInvalidRequest)
	f.FailNext(MethodDestroyDedicated, exec.ErrBackendUnavailable)
	wantIs(t, sb.DestroyDedicated(ctx, proj), exec.ErrBackendUnavailable)
}

func TestFakeSandboxList(t *testing.T) {
	f := New()
	sb := f.Sandboxes()
	a := newSandbox(t, f, "a")
	f.SeedBackendSandbox(exec.ListedSandbox{BackendID: "orphan", Labels: map[string]string{"role": "test"}, State: exec.SandboxRunning, ID: "ignored"})
	list, err := sb.List(ctx, exec.ListQuery{Labels: map[string]string{"role": "test"}})
	mustNoErr(t, err)
	if len(list) != 2 || list[0].ID != a || list[0].Record != exec.RecordValid || list[0].RunningSince == nil {
		t.Fatalf("list = %+v", list)
	}
	if list[1].Record != exec.RecordNone || list[1].ID != "" || list[1].BackendID != "orphan" {
		t.Fatalf("seeded = %+v", list[1])
	}
	none, err := sb.List(ctx, exec.ListQuery{Labels: map[string]string{"role": "x"}})
	mustNoErr(t, err)
	if len(none) != 0 {
		t.Fatalf("label filter gave %d", len(none))
	}
	f.SetBackendUnreachable(true)
	_, err = sb.List(ctx, exec.ListQuery{})
	wantIs(t, err, exec.ErrBackendUnavailable)
	wantIs(t, sb.Destroy(ctx, a), exec.ErrBackendUnavailable)
	f.SetBackendUnreachable(false)
	list, err = sb.List(ctx, exec.ListQuery{Project: ""})
	mustNoErr(t, err)
	if list[0].Record != exec.RecordDestroyed || list[0].DestroyedAt == nil {
		t.Fatalf("destroyed on record, present on backend: %+v", list[0])
	}
	mustNoErr(t, sb.Destroy(ctx, a))
	list, err = sb.List(ctx, exec.ListQuery{})
	mustNoErr(t, err)
	if len(list) != 1 || list[0].Record != exec.RecordNone {
		t.Fatalf("list after destroy = %+v", list)
	}
}

func TestFakeCommandIdempotency(t *testing.T) {
	f := New()
	cmds := f.Commands()
	sb := newSandbox(t, f, "k")
	r := startReq(sb, "c1")
	r.Env = map[string]string{"A": "1"}
	first := startCmd(t, f, r)
	if first.State != exec.CommandRunning || first.Unknown {
		t.Fatalf("result = %+v", first)
	}
	if again := startCmd(t, f, r); again.ID != first.ID {
		t.Fatalf("same request gave %s", again.ID)
	}
	fields := map[string]func(*exec.StartRequest){
		"Env":         func(r *exec.StartRequest) { r.Env = map[string]string{"A": "2"} },
		"Argv":        func(r *exec.StartRequest) { r.Argv = []string{"echo"} },
		"Dir":         func(r *exec.StartRequest) { r.Dir = "/other" },
		"Origin":      func(r *exec.StartRequest) { r.Origin = "run-2" },
		"KeepStdin":   func(r *exec.StartRequest) { r.KeepStdin = true },
		"Timeout":     func(r *exec.StartRequest) { r.Timeout = time.Second },
		"MainClone":   func(r *exec.StartRequest) { r.MainClone = "/clone" },
		"Credentials": func(r *exec.StartRequest) { r.Credentials = []string{"TOKEN"} },
	}
	for name, mod := range fields {
		d := r
		mod(&d)
		_, err := cmds.Start(ctx, d)
		if !errors.Is(err, exec.ErrIdempotencyConflict) {
			t.Fatalf("a different %s: error = %v", name, err)
		}
	}
	mustNoErr(t, f.Finish(first.ID, 3))
	if again := startCmd(t, f, r); again.ID != first.ID || again.State != exec.CommandFinished {
		t.Fatalf("after the end: %+v", again)
	}
	i := getInfo(t, f, first.ID)
	if i.ExitCode == nil || *i.ExitCode != 3 || i.Reason != exec.EndExited || !i.ConfirmedStarted || !i.BackendReachable || i.Sandbox != sb {
		t.Fatalf("info = %+v", i)
	}
	_, err := cmds.Get(ctx, ids.New[ids.CommandID]())
	wantIs(t, err, exec.ErrNoSuchCommand)
	_, err = cmds.Start(ctx, exec.StartRequest{})
	wantIs(t, err, exec.ErrInvalidRequest)
	_, err = cmds.Start(ctx, startReq(ids.New[ids.SandboxID](), "c9"))
	wantIs(t, err, exec.ErrNoSuchSandbox)

	second := startCmd(t, f, startReq(sb, "c2"))
	third := startCmd(t, f, startReq(sb, "c3"))
	list, err := cmds.List(ctx, exec.ByID(sb), exec.CommandQuery{})
	mustNoErr(t, err)
	if len(list) != 3 || list[1].ID != second.ID {
		t.Fatalf("list = %d", len(list))
	}
	list, err = cmds.List(ctx, exec.ByID(sb), exec.CommandQuery{After: first.ID, Limit: 1})
	mustNoErr(t, err)
	if len(list) != 1 || list[0].ID != second.ID {
		t.Fatalf("after + limit = %+v", list)
	}
	mustNoErr(t, f.Finish(third.ID, 0))
	list, err = cmds.List(ctx, exec.ByID(sb), exec.CommandQuery{State: exec.CommandRunning})
	mustNoErr(t, err)
	if len(list) != 1 || list[0].ID != second.ID {
		t.Fatalf("state filter = %+v", list)
	}
	_, err = cmds.List(ctx, exec.ByID(ids.New[ids.SandboxID]()), exec.CommandQuery{})
	wantIs(t, err, exec.ErrNoSuchSandbox)

	var wg sync.WaitGroup
	got := make([]ids.CommandID, 8)
	for n := range got {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := cmds.Start(ctx, startReq(sb, "race"))
			if err == nil {
				got[n] = res.ID
			}
		}()
	}
	wg.Wait()
	for _, id := range got {
		if id == "" || id != got[0] {
			t.Fatalf("concurrent starts gave %v", got)
		}
	}
	f.SetBackendUnreachable(true)
	if i := getInfo(t, f, first.ID); i.BackendReachable {
		t.Fatal("BackendReachable stayed true")
	}
}

func TestFakeMainCloneQueue(t *testing.T) {
	f := New()
	cmds := f.Commands()
	sb := newSandbox(t, f, "k")
	mk := func(key, clone string) exec.StartResult {
		r := startReq(sb, key)
		r.MainClone = clone
		return startCmd(t, f, r)
	}
	a, b, c := mk("a", "/clone"), mk("b", "/clone"), mk("c", "/clone")
	free := mk("free", "/other")
	if a.State != exec.CommandRunning || b.State != exec.CommandQueued || c.State != exec.CommandQueued || free.State != exec.CommandRunning {
		t.Fatalf("states: %s %s %s %s", a.State, b.State, c.State, free.State)
	}
	wantIs(t, sbView(f).Suspend(ctx, exec.ByID(sb)), exec.ErrCommandsRunning)
	if i := getInfo(t, f, b.ID); i.ConfirmedStarted || i.StartedAt != nil {
		t.Fatalf("a queued command is not started: %+v", i)
	}
	mustNoErr(t, f.Finish(a.ID, 0))
	if getInfo(t, f, b.ID).State != exec.CommandRunning || getInfo(t, f, c.ID).State != exec.CommandQueued {
		t.Fatal("finishing the first command should start the next one only")
	}
	reason, err := cmds.Cancel(ctx, c.ID)
	mustNoErr(t, err)
	if reason != exec.EndCancelled || getInfo(t, f, c.ID).State != exec.CommandFinished {
		t.Fatalf("cancel of a queued command = %q", reason)
	}
	d := mk("d", "/clone")
	if d.State != exec.CommandQueued {
		t.Fatalf("d = %s", d.State)
	}
	mustNoErr(t, f.End(b.ID, exec.EndTimeout))
	if getInfo(t, f, d.ID).State != exec.CommandRunning {
		t.Fatal("an end other than exit also starts the next command")
	}
	mustNoErr(t, sbView(f).Destroy(ctx, sb))
	if i := getInfo(t, f, d.ID); i.Reason != exec.EndSandboxDestroyed {
		t.Fatalf("reason = %s", i.Reason)
	}
}

func sbView(f *Fake) exec.Sandboxes { return f.Sandboxes() }

func TestFakeOutputFollowAndGaps(t *testing.T) {
	f := New()
	cmds := f.Commands()
	sb := newSandbox(t, f, "k")
	res := startCmd(t, f, startReq(sb, "c"))
	mustNoErr(t, f.AppendOutput(res.ID, exec.Stdout, []byte("hello")))
	mustNoErr(t, f.AddGap(res.ID, exec.Stdout, 3))
	mustNoErr(t, f.AppendOutput(res.ID, exec.Stdout, []byte("world")))
	mustNoErr(t, f.AppendOutput(res.ID, exec.Stderr, []byte("err")))
	i := getInfo(t, f, res.ID)
	if i.Stdout.End != 13 || len(i.Stdout.Gaps) != 1 || i.Stdout.Gaps[0] != (exec.Gap{From: 5, To: 8}) || i.Stderr.End != 3 || i.LastOutputAt == nil {
		t.Fatalf("info = %+v", i)
	}

	next := func(r exec.OutputReader) exec.OutputItem {
		t.Helper()
		it, err := r.Next(ctx)
		mustNoErr(t, err)
		return it
	}
	r, err := cmds.ReadOutput(ctx, res.ID, exec.Stdout, 0, false)
	mustNoErr(t, err)
	if it := next(r); string(it.Chunk.Data) != "hello" || it.Chunk.Offset != 0 || it.Gap != nil {
		t.Fatalf("item 1 = %+v", it)
	}
	if it := next(r); it.Gap == nil || *it.Gap != (exec.Gap{From: 5, To: 8}) {
		t.Fatalf("item 2 = %+v", it)
	}
	if it := next(r); string(it.Chunk.Data) != "world" || it.Chunk.Offset != 8 {
		t.Fatalf("item 3 = %+v", it)
	}
	_, err = r.Next(ctx)
	if !errors.Is(err, io.EOF) {
		t.Fatalf("at the end: %v", err)
	}
	mustNoErr(t, r.Close())
	mustNoErr(t, r.Close())

	r, err = cmds.ReadOutput(ctx, res.ID, exec.Stdout, 2, false)
	mustNoErr(t, err)
	if it := next(r); string(it.Chunk.Data) != "llo" || it.Chunk.Offset != 2 {
		t.Fatalf("from offset 2 = %+v", it)
	}
	r, err = cmds.ReadOutput(ctx, res.ID, exec.Stdout, 6, false)
	mustNoErr(t, err)
	if it := next(r); it.Gap == nil || *it.Gap != (exec.Gap{From: 6, To: 8}) {
		t.Fatalf("from inside the gap = %+v", it)
	}
	for _, bad := range []int64{-1, 14} {
		_, err = cmds.ReadOutput(ctx, res.ID, exec.Stdout, bad, false)
		wantIs(t, err, exec.ErrInvalidRequest)
	}
	_, err = cmds.ReadOutput(ctx, res.ID, "stdin", 0, false)
	wantIs(t, err, exec.ErrInvalidRequest)
	_, err = cmds.ReadOutput(ctx, ids.New[ids.CommandID](), exec.Stdout, 0, false)
	wantIs(t, err, exec.ErrNoSuchCommand)

	// A follow reader waits at the end, wakes on new output and on the end of the command.
	fr, err := cmds.ReadOutput(ctx, res.ID, exec.Stdout, 13, true)
	mustNoErr(t, err)
	type result struct {
		it  exec.OutputItem
		err error
	}
	ch := make(chan result, 1)
	go func() {
		it, nerr := fr.Next(ctx)
		ch <- result{it, nerr}
	}()
	select {
	case got := <-ch:
		t.Fatalf("Next returned early: %+v", got)
	case <-time.After(50 * time.Millisecond):
	}
	mustNoErr(t, f.AppendOutput(res.ID, exec.Stdout, []byte("!")))
	got := <-ch
	if got.err != nil || string(got.it.Chunk.Data) != "!" || got.it.Chunk.Offset != 13 {
		t.Fatalf("woken Next = %+v", got)
	}
	go func() {
		it, nerr := fr.Next(ctx)
		ch <- result{it, nerr}
	}()
	time.Sleep(20 * time.Millisecond)
	mustNoErr(t, f.Finish(res.ID, 0))
	if got := <-ch; !errors.Is(got.err, io.EOF) {
		t.Fatalf("Next after the end = %+v", got)
	}

	// Next returns on ctx and on Close.
	res2 := startCmd(t, f, startReq(sb, "c2"))
	cr, err := cmds.ReadOutput(ctx, res2.ID, exec.Stdout, 0, true)
	mustNoErr(t, err)
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err = cr.Next(cctx)
	wantIs(t, err, context.DeadlineExceeded)
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = cr.Close()
	}()
	_, err = cr.Next(ctx)
	wantIs(t, err, ErrReaderClosed)
	if f.AppendOutput(res.ID, exec.Stdout, []byte("late")) == nil {
		t.Fatal("output after the end should be rejected")
	}
}

func TestFakeStdinCloseCancel(t *testing.T) {
	f := New()
	cmds := f.Commands()
	sb := newSandbox(t, f, "k")
	r := startReq(sb, "keep")
	r.KeepStdin = true
	keep := startCmd(t, f, r)

	out, err := cmds.WriteStdin(ctx, keep.ID, []byte("a"))
	if out != exec.Written || err != nil {
		t.Fatalf("write = %s %v", out, err)
	}
	out, err = cmds.WriteStdin(ctx, keep.ID, []byte("a"))
	if out != exec.Written || err != nil {
		t.Fatalf("a repeated write is not deduplicated: %s %v", out, err)
	}
	if w := f.StdinWrites(keep.ID); len(w) != 2 || string(w[0]) != "a" {
		t.Fatalf("writes = %q", w)
	}
	out, err = cmds.WriteStdin(ctx, keep.ID, nil)
	if out != exec.NotWritten {
		t.Fatalf("empty write = %s", out)
	}
	wantIs(t, err, exec.ErrInvalidRequest)
	out, err = cmds.WriteStdin(ctx, ids.New[ids.CommandID](), []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, exec.ErrNoSuchCommand)

	f.SetBackendUnreachable(true)
	out, err = cmds.WriteStdin(ctx, keep.ID, []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, exec.ErrBackendUnavailable)
	f.SetBackendUnreachable(false)

	mustNoErr(t, cmds.CloseStdin(ctx, keep.ID))
	mustNoErr(t, cmds.CloseStdin(ctx, keep.ID))
	if f.StdinCloses(keep.ID) != 1 {
		t.Fatalf("closes = %d", f.StdinCloses(keep.ID))
	}
	out, err = cmds.WriteStdin(ctx, keep.ID, []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, exec.ErrStdinClosed)

	plain := startCmd(t, f, startReq(sb, "plain"))
	out, err = cmds.WriteStdin(ctx, plain.ID, []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, exec.ErrStdinClosed)

	mustNoErr(t, f.Finish(keep.ID, 0))
	out, err = cmds.WriteStdin(ctx, keep.ID, []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, exec.ErrNotRunning)

	// An ended command is not running whether or not the backend answers.
	f.SetBackendUnreachable(true)
	out, err = cmds.WriteStdin(ctx, keep.ID, []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, exec.ErrNotRunning)
	f.SetBackendUnreachable(false)
	mustNoErr(t, cmds.CloseStdin(ctx, keep.ID))

	q := startReq(sb, "queued")
	q.MainClone = "/clone"
	q.KeepStdin = true
	head := startReq(sb, "head")
	head.MainClone = "/clone"
	startCmd(t, f, head)
	queued := startCmd(t, f, q)
	wantIs(t, cmds.CloseStdin(ctx, queued.ID), exec.ErrNotRunning)
	_, err = cmds.WriteStdin(ctx, queued.ID, []byte("x"))
	wantIs(t, err, exec.ErrNotRunning)
	wantIs(t, cmds.CloseStdin(ctx, ids.New[ids.CommandID]()), exec.ErrNoSuchCommand)

	reason, err := cmds.Cancel(ctx, plain.ID)
	mustNoErr(t, err)
	if reason != "" || f.CancelRequests(plain.ID) != 1 || getInfo(t, f, plain.ID).State != exec.CommandRunning {
		t.Fatalf("cancel of a running command: %q, %d", reason, f.CancelRequests(plain.ID))
	}
	mustNoErr(t, f.End(plain.ID, exec.EndCancelled))
	reason, err = cmds.Cancel(ctx, plain.ID)
	mustNoErr(t, err)
	if reason != exec.EndCancelled {
		t.Fatalf("cancel of a finished command = %q", reason)
	}
	_, err = cmds.Cancel(ctx, ids.New[ids.CommandID]())
	wantIs(t, err, exec.ErrNoSuchCommand)
}

func TestFakeUnknownStartAndLoss(t *testing.T) {
	f := New()
	sb := newSandbox(t, f, "k")

	f.NextStartUnknown()
	res := startCmd(t, f, startReq(sb, "u1"))
	if !res.Unknown || res.State != exec.CommandStarting {
		t.Fatalf("result = %+v", res)
	}
	wantIs(t, res.Cause, exec.ErrBackendUnavailable)
	if again := startCmd(t, f, startReq(sb, "u1")); again.ID != res.ID || !again.Unknown {
		t.Fatalf("repeat = %+v", again)
	}
	if i := getInfo(t, f, res.ID); i.ConfirmedStarted || i.State != exec.CommandStarting {
		t.Fatalf("info = %+v", i)
	}
	mustNoErr(t, f.ResolveUnknown(res.ID, true))
	if i := getInfo(t, f, res.ID); !i.ConfirmedStarted || i.State != exec.CommandRunning {
		t.Fatalf("confirmed info = %+v", i)
	}
	if f.ResolveUnknown(res.ID, true) == nil {
		t.Fatal("resolving a known start should fail")
	}

	f.NextStartUnknown()
	lostUnknown := startCmd(t, f, startReq(sb, "u2"))
	mustNoErr(t, f.ResolveUnknown(lostUnknown.ID, false))
	if i := getInfo(t, f, lostUnknown.ID); i.Reason != exec.EndLost || i.ConfirmedStarted {
		t.Fatalf("lost unknown = %+v", i)
	}

	f.NextStartUnknown()
	pending := startCmd(t, f, startReq(sb, "u3"))
	mustNoErr(t, f.LoseSandbox(sb))
	if i := getInfo(t, f, res.ID); i.Reason != exec.EndLost || !i.ConfirmedStarted {
		t.Fatalf("lost running = %+v", i)
	}
	if i := getInfo(t, f, pending.ID); i.Reason != exec.EndLost || i.ConfirmedStarted {
		t.Fatalf("lost never confirmed = %+v", i)
	}
	if r, _ := f.SandboxRecord(sb); r.State != exec.SandboxSuspended || r.Rebuilds != 0 {
		t.Fatalf("record = %+v", r)
	}
	list, err := f.Sandboxes().List(ctx, exec.ListQuery{})
	mustNoErr(t, err)
	if len(list) != 0 {
		t.Fatalf("a lost sandbox is not listed: %+v", list)
	}
	mustNoErr(t, f.Sandboxes().Resume(ctx, exec.ByID(sb)))
	if r, _ := f.SandboxRecord(sb); r.State != exec.SandboxRunning || r.Rebuilds != 1 {
		t.Fatalf("record after resume = %+v", r)
	}
	if startCmd(t, f, startReq(sb, "after")).State != exec.CommandRunning {
		t.Fatal("rebuilt sandbox should run commands")
	}
	if f.LoseSandbox(ids.New[ids.SandboxID]()) == nil {
		t.Fatal("unknown sandbox")
	}
}

func TestFakeFilesAndCredentials(t *testing.T) {
	f := New()
	files := f.Files()
	proj := ids.New[ids.ProjectID]()
	ref := func(p string) exec.FileRef { return exec.FileRef{Project: proj, Path: p} }

	_, err := files.ReadFile(ctx, ref("a.txt"))
	wantIs(t, err, exec.ErrNoSuchProject)
	f.AddProject(proj)
	_, err = files.ReadFile(ctx, ref("a.txt"))
	wantIs(t, err, exec.ErrFileNotFound)
	mustNoErr(t, files.WriteFile(ctx, ref("dir/b.txt"), []byte("bb")))
	mustNoErr(t, files.WriteFile(ctx, ref("a.txt"), []byte("a")))
	mustNoErr(t, files.WriteFile(ctx, ref("a.txt"), []byte("aa")))
	data, err := files.ReadFile(ctx, ref("a.txt"))
	mustNoErr(t, err)
	if string(data) != "aa" {
		t.Fatalf("data = %q", data)
	}
	data[0] = 'x'
	if got, _ := f.FileContent(ref("a.txt")); string(got) != "aa" {
		t.Fatal("ReadFile returned the stored slice")
	}
	entries, err := files.ListDir(ctx, ref(""))
	mustNoErr(t, err)
	if len(entries) != 2 || entries[0].Name != "a.txt" || entries[0].Size != 2 || !entries[1].Dir || entries[1].Name != "dir" {
		t.Fatalf("entries = %+v", entries)
	}
	_, err = files.ListDir(ctx, ref("nope"))
	wantIs(t, err, exec.ErrFileNotFound)
	_, err = files.ReadFile(ctx, ref("../x"))
	wantIs(t, err, exec.ErrInvalidRequest)
	wantIs(t, files.WriteFile(ctx, ref(""), nil), exec.ErrInvalidRequest)

	f.SetSymlink(ref("dir"), true)
	_, err = files.ReadFile(ctx, ref("dir/b.txt"))
	wantIs(t, err, exec.ErrSymlink)
	entries, err = files.ListDir(ctx, ref(""))
	mustNoErr(t, err)
	if !entries[1].Symlink {
		t.Fatalf("listing should flag the link: %+v", entries)
	}
	f.SetSymlink(ref("dir"), false)
	f.SetNotAllowed(ref("a.txt"), true)
	wantIs(t, files.WriteFile(ctx, ref("a.txt"), nil), exec.ErrPathNotAllowed)
	f.SetNotAllowed(ref("a.txt"), false)

	service := exec.FileRef{Path: "notes.md"}
	f.SeedFile(service, []byte("n"))
	if data, rerr := files.ReadFile(ctx, service); rerr != nil || string(data) != "n" {
		t.Fatalf("service file = %q %v", data, rerr)
	}

	f.SeedSessionRecord("p/s.jsonl", []byte("line"))
	rc, err := files.ReadSessionRecord(ctx, "p/s.jsonl")
	mustNoErr(t, err)
	body, _ := io.ReadAll(rc)
	mustNoErr(t, rc.Close())
	if string(body) != "line" {
		t.Fatalf("record = %q", body)
	}
	_, err = files.ReadSessionRecord(ctx, "missing")
	wantIs(t, err, exec.ErrFileNotFound)
	_, err = files.ReadSessionRecord(ctx, "../secret")
	wantIs(t, err, exec.ErrInvalidRequest)
	_, err = files.ReadSessionRecord(ctx, "")
	wantIs(t, err, exec.ErrInvalidRequest)

	mustNoErr(t, files.CheckDirectory(ctx, "/work"))
	var dn *exec.DirNotAllowedError
	err = files.CheckDirectory(ctx, "work")
	if !errors.As(err, &dn) || dn.Reason != exec.DirInvalid {
		t.Fatalf("relative dir: %v", err)
	}
	f.SetDirectoryVerdict("/svc", &exec.DirNotAllowedError{Dir: "/svc", Reason: exec.DirService})
	err = files.CheckDirectory(ctx, "/svc")
	if !errors.As(err, &dn) || dn.Reason != exec.DirService {
		t.Fatalf("verdict: %v", err)
	}

	creds := f.Credentials()
	f.SetCredentialMissing("B_TOKEN", exec.MissingAbsent)
	f.SetCredentialMissing("D_TOKEN", exec.MissingUnreadable)
	missing, err := creds.Check(ctx, []string{"D_TOKEN", "A_TOKEN", "B_TOKEN"})
	mustNoErr(t, err)
	if len(missing) != 2 || missing[0] != (exec.MissingCredential{Name: "D_TOKEN", Reason: exec.MissingUnreadable}) || missing[1].Name != "B_TOKEN" {
		t.Fatalf("missing = %+v", missing)
	}
	_, err = creds.Check(ctx, []string{"1bad"})
	wantIs(t, err, exec.ErrInvalidRequest)

	sb := newSandbox(t, f, "k")
	r := startReq(sb, "cred")
	r.Credentials = []string{"A_TOKEN", "B_TOKEN"}
	_, err = f.Commands().Start(ctx, r)
	var ns *exec.NotStartedError
	if !errors.As(err, &ns) || ns.Reason != exec.NotStartedCredentials || len(ns.Missing) != 1 || ns.Missing[0].Name != "B_TOKEN" {
		t.Fatalf("Start = %v", err)
	}
	wantIs(t, err, exec.ErrNotStarted)
	if len(f.CommandRecords()) != 0 {
		t.Fatal("a command that did not start left a record")
	}
	f.SetCredentialMissing("B_TOKEN", "")
	res := startCmd(t, f, r)
	if i := getInfo(t, f, res.ID); len(i.Fetches) != 1 || !i.Fetches[0].OK || len(i.Fetches[0].Names) != 2 {
		t.Fatalf("fetches = %+v", i.Fetches)
	}

	mustNoErr(t, creds.DeclareVariables(ctx, "agent", []string{"CLAUDE_HOME"}, []string{"AGENT_"}))
	mustNoErr(t, creds.DeclareVariables(ctx, "agent", []string{"CLAUDE_HOME"}, []string{"AGENT_"}))
	if n, p, ok := f.Declared("agent"); !ok || len(n) != 1 || len(p) != 1 {
		t.Fatalf("declared = %v %v %v", n, p, ok)
	}
	var bn *exec.BadNameError
	if err := creds.CheckName(ctx, "CLAUDE_HOME"); !errors.As(err, &bn) || bn.Reason != exec.NameReserved || bn.Module != "agent" {
		t.Fatalf("reserved name: %v", err)
	}
	if err := creds.CheckName(ctx, "AGENT_X"); !errors.As(err, &bn) || bn.Reason != exec.NameReserved {
		t.Fatalf("reserved prefix: %v", err)
	}
	if err := creds.CheckName(ctx, "a-b"); !errors.As(err, &bn) || bn.Reason != exec.NameSyntax {
		t.Fatalf("syntax: %v", err)
	}
	mustNoErr(t, creds.CheckName(ctx, "GITHUB_TOKEN"))
	wantIs(t, creds.DeclareVariables(ctx, "", nil, nil), exec.ErrInvalidRequest)
	wantIs(t, creds.DeclareVariables(ctx, "m", []string{"a b"}, nil), exec.ErrInvalidRequest)
	mustNoErr(t, creds.DeclareVariables(ctx, "agent", nil, nil))
	mustNoErr(t, creds.CheckName(ctx, "CLAUDE_HOME"))
}

// TestFakeCredentialUsesTies checks that uses at the same time come back
// newest first, the later seeded one before the earlier one.
func TestFakeCredentialUsesTies(t *testing.T) {
	base := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	f := New(WithClock(func() time.Time { return base }))
	sb := newSandbox(t, f, "k")
	for _, p := range []string{"first", "second"} {
		f.SeedUse(sb, exec.CredentialUse{Kind: exec.UseToken, At: base, Platform: p, Outcome: exec.UseSucceeded})
	}
	page, err := f.CredentialUses().List(ctx, sb, exec.UseQuery{})
	mustNoErr(t, err)
	if len(page.Uses) != 2 || page.Uses[0].Platform != "second" || page.Uses[1].Platform != "first" {
		t.Fatalf("uses at one time = %+v", page.Uses)
	}
}

func TestFakeCredentialUses(t *testing.T) {
	base := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	f := New(WithClock(func() time.Time { return base }))
	sb := newSandbox(t, f, "k")
	uses := f.CredentialUses()
	for i := 4; i >= 0; i-- {
		f.SeedUse(sb, exec.CredentialUse{Kind: exec.UseToken, At: base.Add(time.Duration(i) * time.Minute), Platform: fmt.Sprint("p", i), Outcome: exec.UseSucceeded})
	}

	page, err := uses.List(ctx, sb, exec.UseQuery{Limit: 2})
	mustNoErr(t, err)
	if len(page.Uses) != 2 || page.Uses[0].Platform != "p4" || page.Uses[1].Platform != "p3" || page.Next == "" {
		t.Fatalf("page 1 = %+v", page)
	}
	page, err = uses.List(ctx, sb, exec.UseQuery{Limit: 2, Cursor: page.Next})
	mustNoErr(t, err)
	if len(page.Uses) != 2 || page.Uses[0].Platform != "p2" || page.Uses[1].Platform != "p1" || page.Next == "" {
		t.Fatalf("page 2 = %+v", page)
	}
	page, err = uses.List(ctx, sb, exec.UseQuery{Limit: 2, Cursor: page.Next})
	mustNoErr(t, err)
	if len(page.Uses) != 1 || page.Uses[0].Platform != "p0" || page.Next != "" {
		t.Fatalf("last page = %+v", page)
	}
	page, err = uses.List(ctx, sb, exec.UseQuery{Since: base.Add(time.Minute), Until: base.Add(3 * time.Minute)})
	mustNoErr(t, err)
	if len(page.Uses) != 2 || page.Uses[0].Platform != "p2" || page.Uses[1].Platform != "p1" {
		t.Fatalf("time window = %+v", page)
	}
	page, err = uses.List(ctx, sb, exec.UseQuery{Until: base.Add(4 * time.Minute)})
	mustNoErr(t, err)
	if len(page.Uses) != 4 || page.Uses[0].Platform != "p3" || page.Uses[3].Platform != "p0" {
		t.Fatalf("a use at Until = %+v", page)
	}
	page, err = uses.List(ctx, sb, exec.UseQuery{Since: base.Add(2 * time.Minute), Until: base.Add(2 * time.Minute)})
	mustNoErr(t, err)
	if len(page.Uses) != 0 {
		t.Fatalf("a window with Since equal to Until = %+v", page)
	}
	_, err = uses.List(ctx, ids.New[ids.SandboxID](), exec.UseQuery{})
	wantIs(t, err, exec.ErrNoSuchSandbox)
	_, err = uses.List(ctx, sb, exec.UseQuery{Limit: -1})
	wantIs(t, err, exec.ErrInvalidRequest)
	_, err = uses.List(ctx, sb, exec.UseQuery{Cursor: "x"})
	wantIs(t, err, exec.ErrInvalidRequest)
	mustNoErr(t, f.Sandboxes().Destroy(ctx, sb))
	if _, err := uses.List(ctx, sb, exec.UseQuery{}); err != nil {
		t.Fatalf("the audit of a destroyed sandbox stays readable: %v", err)
	}
}

func TestFakeFaultInjection(t *testing.T) {
	f := New()
	sb := f.Sandboxes()
	boom := errors.New("boom")

	f.FailNext(MethodCreate, exec.ErrNoQuota)
	f.FailNext(MethodCreate, boom)
	_, err := sb.Create(ctx, createReq("k"))
	wantIs(t, err, exec.ErrNoQuota)
	_, err = sb.Create(ctx, createReq("k"))
	wantIs(t, err, boom)
	if len(f.SandboxRecords()) != 0 {
		t.Fatal("a failed create left a record")
	}
	id, err := sb.Create(ctx, createReq("k"))
	mustNoErr(t, err)

	f.FailNext(MethodCreate, boom)
	_, err = sb.Create(ctx, exec.CreateRequest{})
	wantIs(t, err, exec.ErrInvalidRequest)
	_, err = sb.Create(ctx, createReq("k"))
	wantIs(t, err, boom)

	f.FailNext(MethodResume, &exec.MountRejectedError{Dir: "/x"})
	var mr *exec.MountRejectedError
	err = sb.Resume(ctx, exec.ByID(id))
	if !errors.As(err, &mr) || mr.Dir != "/x" {
		t.Fatalf("Resume = %v", err)
	}
	f.FailNext(MethodSuspend, &exec.PrepareError{Step: exec.StepTools, Err: exec.ErrBackendUnavailable})
	err = sb.Suspend(ctx, exec.ByID(id))
	wantIs(t, err, exec.ErrPrepareFailed)
	wantIs(t, err, exec.ErrBackendUnavailable)

	res := startCmd(t, f, func() exec.StartRequest { r := startReq(id, "c"); r.KeepStdin = true; return r }())
	f.FailNext(MethodStart, boom)
	_, err = f.Commands().Start(ctx, startReq(id, "c2"))
	wantIs(t, err, boom)
	f.FailNext(MethodWriteStdin, boom)
	out, err := f.Commands().WriteStdin(ctx, res.ID, []byte("x"))
	if out != exec.WriteUnknown {
		t.Fatalf("outcome = %s", out)
	}
	wantIs(t, err, boom)
	f.FailNext(MethodWriteStdin, exec.ErrBackendUnavailable)
	out, _ = f.Commands().WriteStdin(ctx, res.ID, []byte("x"))
	if out != exec.NotWritten {
		t.Fatalf("outcome = %s", out)
	}
	f.FailNext(MethodGet, boom)
	_, err = f.Commands().Get(ctx, res.ID)
	wantIs(t, err, boom)
	f.FailNext(MethodReadFile, exec.ErrFileNotFound)
	_, err = f.Files().ReadFile(ctx, exec.FileRef{Path: "x"})
	wantIs(t, err, exec.ErrFileNotFound)
	f.FailNext(MethodListCredentialUses, boom)
	_, err = f.CredentialUses().List(ctx, id, exec.UseQuery{})
	wantIs(t, err, boom)

	calls := f.Calls()
	if len(calls) == 0 || calls[0] != MethodCreate {
		t.Fatalf("calls = %v", calls)
	}
	if _, ok := f.SandboxRecord(id); !ok {
		t.Fatal("record")
	}
	if rec, ok := f.CommandRecord(res.ID); !ok || rec.Request.Key != "c" {
		t.Fatalf("command record = %+v", rec)
	}
}

func recordNames(entries []exec.DirEntry) []string {
	var out []string
	for _, e := range entries {
		out = append(out, e.Name)
	}
	return out
}

// TestFakeListSessionRecords checks the Fake's listing of seeded session
// records, the sentinel of each bad rel, and fault injection after validation.
func TestFakeListSessionRecords(t *testing.T) {
	base := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	tick := 0
	f := New(WithClock(func() time.Time { tick++; return base.Add(time.Duration(tick) * time.Second) }))
	view := f.Files()

	entries, err := view.ListSessionRecords(ctx, "")
	mustNoErr(t, err)
	if entries == nil || len(entries) != 0 {
		t.Fatalf("empty root = %#v", entries)
	}
	f.SeedSessionRecord("-work-p/s1.jsonl", []byte("record"))
	f.SeedSessionRecord("-work-p/s1/subagents/a1.jsonl", []byte("subagent"))
	f.SeedSessionRecord("-work-q/s2.jsonl", []byte("r2"))
	at := func(n int) time.Time { return base.Add(time.Duration(n) * time.Second) }

	for _, c := range []struct {
		rel  string
		want []exec.DirEntry
	}{
		{"", []exec.DirEntry{{Name: "-work-p", Dir: true, ModTime: at(2)}, {Name: "-work-q", Dir: true, ModTime: at(3)}}},
		{"-work-p", []exec.DirEntry{{Name: "s1", Dir: true, ModTime: at(2)}, {Name: "s1.jsonl", Size: 6, ModTime: at(1)}}},
		{"-work-p/s1/subagents", []exec.DirEntry{{Name: "a1.jsonl", Size: 8, ModTime: at(2)}}},
	} {
		entries, err = view.ListSessionRecords(ctx, c.rel)
		if err != nil || !slices.Equal(entries, c.want) {
			t.Errorf("ListSessionRecords(%q) = %+v, %v; want %+v", c.rel, entries, err, c.want)
		}
	}

	for _, c := range []struct {
		rel  string
		want error
	}{
		{"none", exec.ErrFileNotFound},
		{"-work-p/none", exec.ErrFileNotFound},
		{"-work-p/s1.jsonl/x", exec.ErrFileNotFound},
		{"-work-p/s1.jsonl", exec.ErrInvalidRequest},
		{"/etc", exec.ErrInvalidRequest},
		{"..", exec.ErrInvalidRequest},
		{"../secret", exec.ErrInvalidRequest},
		{"-work-p/../..", exec.ErrInvalidRequest},
		{".", exec.ErrInvalidRequest},
		{"-work-p/", exec.ErrInvalidRequest},
		{"a//b", exec.ErrInvalidRequest},
		{"a\x00b", exec.ErrInvalidRequest},
	} {
		entries, err = view.ListSessionRecords(ctx, c.rel)
		if entries != nil || !errors.Is(err, c.want) {
			t.Errorf("ListSessionRecords(%q) = %+v, %v; want %v", c.rel, entries, err, c.want)
		}
	}

	f.FailNext(MethodListSessionRecords, exec.ErrSymlink)
	_, err = view.ListSessionRecords(ctx, "..")
	wantIs(t, err, exec.ErrInvalidRequest)
	_, err = view.ListSessionRecords(ctx, "-work-p")
	wantIs(t, err, exec.ErrSymlink)
	_, err = view.ListSessionRecords(ctx, "-work-p")
	mustNoErr(t, err)
	calls := f.Calls()
	if len(calls) != 19 || calls[len(calls)-1] != MethodListSessionRecords {
		t.Fatalf("calls = %v", calls)
	}
}

// TestFakeFilesFailNextAfterValidation checks that an invalid request to a
// file operation is refused before the injected failure, which stays for the
// next valid call.
func TestFakeFilesFailNextAfterValidation(t *testing.T) {
	f := New()
	view := f.Files()
	boom := errors.New("boom")
	for _, c := range []struct {
		m       Method
		call    func(p string) error
		invalid []string
		refusal error
		valid   string
	}{
		{MethodWriteFile, func(p string) error { return view.WriteFile(ctx, exec.FileRef{Path: p}, nil) }, []string{"", "../x", "/x"}, exec.ErrInvalidRequest, "x"},
		{MethodReadFile, func(p string) error { _, err := view.ReadFile(ctx, exec.FileRef{Path: p}); return err }, []string{"", "../x", "/x"}, exec.ErrInvalidRequest, "x"},
		{MethodListDir, func(p string) error { _, err := view.ListDir(ctx, exec.FileRef{Path: p}); return err }, []string{".", "../x", "/x"}, exec.ErrInvalidRequest, ""},
		{MethodReadSessionRecord, func(p string) error { _, err := view.ReadSessionRecord(ctx, p); return err }, []string{"", "../x", "/x"}, exec.ErrInvalidRequest, "x"},
		{MethodListSessionRecords, func(p string) error { _, err := view.ListSessionRecords(ctx, p); return err }, []string{".", "../x", "/x"}, exec.ErrInvalidRequest, ""},
		{MethodCheckDirectory, func(p string) error { return view.CheckDirectory(ctx, p) }, []string{"", "work", "/work/"}, exec.ErrDirNotAllowed, "/work"},
	} {
		f.FailNext(c.m, boom)
		for _, p := range c.invalid {
			if err := c.call(p); !errors.Is(err, c.refusal) {
				t.Errorf("%s(%q) = %v, want %v", c.m, p, err, c.refusal)
			}
		}
		if err := c.call(c.valid); !errors.Is(err, boom) {
			t.Errorf("%s(%q) after invalid requests = %v, want the injected error", c.m, c.valid, err)
		}
	}
}

// TestFakeCredentialsFailNextAfterValidation checks that a credentials
// request with a name of bad syntax is refused before the injected failure,
// which stays for the next valid call, and that the refused call is logged.
func TestFakeCredentialsFailNextAfterValidation(t *testing.T) {
	f := New()
	creds := f.Credentials()
	boom := errors.New("boom")
	invalid := func(err error) bool { return errors.Is(err, exec.ErrInvalidRequest) }
	syntax := func(err error) bool {
		var bn *exec.BadNameError
		return errors.As(err, &bn) && bn.Reason == exec.NameSyntax
	}
	for _, c := range []struct {
		m       Method
		call    func(name string) error
		refused func(error) bool
	}{
		{MethodCheck, func(n string) error { _, err := creds.Check(ctx, []string{n}); return err }, invalid},
		{MethodDeclareVariables, func(n string) error { return creds.DeclareVariables(ctx, "agent", []string{n}, nil) }, invalid},
		{MethodCheckName, func(n string) error { return creds.CheckName(ctx, n) }, syntax},
	} {
		f.FailNext(c.m, boom)
		for _, n := range []string{"", "1BAD", "a-b"} {
			if err := c.call(n); !c.refused(err) {
				t.Errorf("%s(%q) = %v, want the refusal of a bad name", c.m, n, err)
			}
		}
		if err := c.call("GITHUB_TOKEN"); !errors.Is(err, boom) {
			t.Errorf("%s after invalid requests = %v, want the injected error", c.m, err)
		}
	}
	if calls := f.Calls(); len(calls) != 12 {
		t.Errorf("calls = %v, want every call logged", calls)
	}
}

// sentinel returns the file-operation sentinel err matches, or nil.
func sentinel(err error) error {
	for _, s := range []error{exec.ErrInvalidRequest, exec.ErrFileNotFound, exec.ErrPathNotAllowed, exec.ErrSymlink} {
		if errors.Is(err, s) {
			return s
		}
	}
	return nil
}

// sameListing reports whether two results of a listing agree: the same
// sentinel or none, and entries with the same names, kinds, link marks and
// file sizes.
func sameListing(want []exec.DirEntry, werr error, got []exec.DirEntry, gerr error) bool {
	same := errors.Is(gerr, sentinel(werr)) && errors.Is(werr, sentinel(gerr)) && slices.Equal(recordNames(want), recordNames(got)) && (want == nil) == (got == nil)
	for i := 0; same && i < len(want); i++ {
		same = want[i].Dir == got[i].Dir && want[i].Symlink == got[i].Symlink && (want[i].Dir || want[i].Size == got[i].Size)
	}
	return same
}

// sameRead reports whether two results of a read agree: the same sentinel or
// none, and the same content.
func sameRead(want []byte, werr error, got []byte, gerr error) bool {
	return errors.Is(gerr, sentinel(werr)) && errors.Is(werr, sentinel(gerr)) && string(want) == string(got)
}

// readAll reads and closes the reader a read returned.
func readAll(rc io.ReadCloser, err error) ([]byte, error) {
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return io.ReadAll(rc)
}

// TestFakeSessionRecordsMatchFiles checks that the Fake and the host
// implementation give the same entries or content, or the same sentinel, for
// the same session records and the same rel, also while the session record
// directory is missing.
func TestFakeSessionRecordsMatchFiles(t *testing.T) {
	dir := t.TempDir()
	config := filepath.Join(dir, "claude")
	o := exec.Options{
		ServiceDir:       filepath.Join(dir, "service"),
		ClaudeConfigDir:  config,
		SessionRecordDir: filepath.Join(config, "projects"),
	}
	host := files.New(o, nil)
	tctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	f := New()
	view := f.Files()

	rels := []string{
		"", "-work-p", "-work-p/s1", "-work-p/s1/subagents", "-work-p/s1/subagents/a1.jsonl", "none", "-work-p/none",
		"-work-p/s1.jsonl", "-work-p/s1.jsonl/x", "/etc", o.SessionRecordDir, "..", "../secret", "-work-p/../..", ".",
		"-work-p/", "a//b", "a\x00b",
	}
	compare := func(stage string) {
		t.Helper()
		for _, rel := range rels {
			want, werr := host.ListSessionRecords(tctx, rel)
			got, gerr := view.ListSessionRecords(ctx, rel)
			if !sameListing(want, werr, got, gerr) {
				t.Errorf("%s: ListSessionRecords(%q): host %+v, %v; fake %+v, %v", stage, rel, want, werr, got, gerr)
			}
			wdata, werr := readAll(host.ReadSessionRecord(tctx, rel))
			gdata, gerr := readAll(view.ReadSessionRecord(ctx, rel))
			if !sameRead(wdata, werr, gdata, gerr) {
				t.Errorf("%s: ReadSessionRecord(%q): host %q, %v; fake %q, %v", stage, rel, wdata, werr, gdata, gerr)
			}
		}
	}
	f.SetSessionRecordDirMissing(true)
	compare("record directory missing")

	f.SetSessionRecordDirMissing(false)
	if err := os.MkdirAll(o.SessionRecordDir, 0o755); err != nil {
		t.Fatal(err)
	}
	compare("no records")

	for rel, data := range map[string]string{
		"-work-p/s1.jsonl":              "record",
		"-work-p/s1/subagents/a1.jsonl": "subagent",
		"-work-q/s2.jsonl":              "r2",
	} {
		p := filepath.Join(o.SessionRecordDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		f.SeedSessionRecord(rel, []byte(data))
	}
	compare("records")

	if err := os.Rename(o.SessionRecordDir, o.SessionRecordDir+".gone"); err != nil {
		t.Fatal(err)
	}
	f.SetSessionRecordDirMissing(true)
	compare("record directory removed")
}

// compareFiles reports where the Fake and the host implementation give
// different entries or content, or different sentinels, when listing and
// reading each path of project.
func compareFiles(t *testing.T, stage string, host *files.Files, tctx context.Context, view exec.Files, project ids.ProjectID, paths []string) {
	t.Helper()
	for _, p := range paths {
		ref := exec.FileRef{Project: project, Path: p}
		want, werr := host.ListDir(tctx, ref)
		got, gerr := view.ListDir(ctx, ref)
		if !sameListing(want, werr, got, gerr) {
			t.Errorf("%s: ListDir(%q): host %+v, %v; fake %+v, %v", stage, p, want, werr, got, gerr)
		}
		wdata, werr := host.ReadFile(tctx, ref)
		gdata, gerr := view.ReadFile(ctx, ref)
		if !sameRead(wdata, werr, gdata, gerr) {
			t.Errorf("%s: ReadFile(%q): host %q, %v; fake %q, %v", stage, p, wdata, werr, gdata, gerr)
		}
	}
}

// compareWrite writes the same file through the Fake and the host
// implementation and reports when they return different sentinels.
func compareWrite(t *testing.T, stage string, host *files.Files, tctx context.Context, view exec.Files, ref exec.FileRef, data string) {
	t.Helper()
	werr := host.WriteFile(tctx, ref, []byte(data))
	gerr := view.WriteFile(ctx, ref, []byte(data))
	if !errors.Is(gerr, sentinel(werr)) || !errors.Is(werr, sentinel(gerr)) {
		t.Errorf("%s: WriteFile(%q): host %v; fake %v", stage, ref.Path, werr, gerr)
	}
}

// TestFakeServiceFilesMatchFiles checks that the Fake and the host
// implementation give the same entries or content, or the same sentinel, for
// the same files in the service-level fixed directory and the same path,
// also before the first write creates that directory.
func TestFakeServiceFilesMatchFiles(t *testing.T) {
	o := exec.Options{ServiceDir: filepath.Join(t.TempDir(), "service")}
	host := files.New(o, nil)
	tctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	f := New()
	view := f.Files()
	paths := []string{
		"", "a.txt", "dir", "dir/b.txt", "dir/sub", "dir/sub/c.txt", "none", "dir/none", "a.txt/x",
		"/etc", o.ServiceDir, "..", "../x", "dir/../..", ".", "dir/", "a//b", "a\x00b",
	}
	compareFiles(t, "service directory missing", host, tctx, view, "", paths)

	compareWrite(t, "first write", host, tctx, view, exec.FileRef{Path: "a.txt"}, "aa")
	compareFiles(t, "after the first write", host, tctx, view, "", paths)

	for rel, data := range map[string]string{"dir/b.txt": "bbb", "dir/sub/c.txt": "c"} {
		p := filepath.Join(o.ServiceDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data), 0o644); err != nil {
			t.Fatal(err)
		}
		f.SeedFile(exec.FileRef{Path: rel}, []byte(data))
	}
	compareFiles(t, "files", host, tctx, view, "", paths)
}

// oneProject is the external of the host implementation: it knows one
// project and its root.
type oneProject struct {
	id   ids.ProjectID
	root string
}

func (p oneProject) Project(_ context.Context, id ids.ProjectID) (port.Project, error) {
	if id != p.id {
		return port.Project{}, fmt.Errorf("%w: %s", exec.ErrNoSuchProject, id)
	}
	return port.Project{Root: p.root}, nil
}

func (oneProject) Platforms(context.Context) ([]port.Platform, error) { return nil, nil }

// TestFakeProjectRootMissingMatchesFiles checks that the Fake and the host
// implementation give the same sentinel for every file operation in a
// project whose root is missing, that writing does not create the root, and
// that both agree again once the root exists.
func TestFakeProjectRootMissingMatchesFiles(t *testing.T) {
	dir := t.TempDir()
	source := filepath.Join(dir, "projects")
	if err := os.Mkdir(source, 0o755); err != nil {
		t.Fatal(err)
	}
	proj := ids.New[ids.ProjectID]()
	root := filepath.Join(source, "p")
	o := exec.Options{MountSources: []exec.MountSource{{Name: "projects", Root: source, Projects: true}}}
	host := files.New(o, oneProject{id: proj, root: root})
	tctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	f := New()
	view := f.Files()
	f.AddProject(proj)
	f.SetProjectRootMissing(proj, true)
	paths := []string{"", "a.txt", "dir", "dir/b.txt", "none"}

	compareWrite(t, "project root missing", host, tctx, view, exec.FileRef{Project: proj, Path: "a.txt"}, "aa")
	compareFiles(t, "project root missing", host, tctx, view, proj, paths)
	if _, err := os.Lstat(root); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("the host project root exists after a write: %v", err)
	}

	if err := os.Mkdir(root, 0o755); err != nil {
		t.Fatal(err)
	}
	f.SetProjectRootMissing(proj, false)
	if _, ok := f.FileContent(exec.FileRef{Project: proj, Path: "a.txt"}); ok {
		t.Fatal("a write while the project root was missing stored a file")
	}
	compareFiles(t, "empty project root", host, tctx, view, proj, paths)
	compareWrite(t, "project root", host, tctx, view, exec.FileRef{Project: proj, Path: "dir/b.txt"}, "bbb")
	compareFiles(t, "files", host, tctx, view, proj, paths)
}
