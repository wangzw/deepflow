package command

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// TestStartIdempotent checks that the same key and request give the same command and one start
// request, also after the end, that another request under the key is refused, and that a starting
// record without a backend command id is requested again.
func TestStartIdempotent(t *testing.T) {
	r := newRig(t)
	req := r.req("key-1")
	first := r.start(req)
	if first.State != exec.CommandRunning || first.Unknown {
		t.Fatalf("first start: %+v", first)
	}
	if again := r.start(req); again.ID != first.ID || again.State != exec.CommandRunning {
		t.Fatalf("second start: %+v, want %s running", again, first.ID)
	}
	if _, err := r.records.UpdateCommand(r.ctx, first.ID, []exec.CommandState{exec.CommandRunning}, Update{
		State: ptr(exec.CommandFinished), Reason: ptr(exec.EndExited), ExitCode: ptr(0), FinishedAt: ptr(time.Now()),
	}); err != nil {
		t.Fatal(err)
	}
	if ended := r.start(req); ended.ID != first.ID || ended.State != exec.CommandFinished {
		t.Fatalf("start after the end: %+v, want %s finished", ended, first.ID)
	}
	if n := len(r.sb.runs()); n != 1 {
		t.Fatalf("Run called %d times, want 1", n)
	}

	other := req
	other.Argv = []string{"make", "lint"}
	if _, err := r.svc.Start(r.ctx, other); !errors.Is(err, exec.ErrIdempotencyConflict) {
		t.Fatalf("another request under the key: want ErrIdempotencyConflict, got %v", err)
	}

	t.Run("starting without a backend command id is requested again", func(t *testing.T) {
		req := r.req("key-2")
		rec, created, err := r.records.InsertCommand(r.ctx, Record{
			ID: ids.New[ids.CommandID](), Key: req.Key, Sandbox: r.sandbox, Origin: req.Origin, Argv: req.Argv,
			Dir: req.Dir, State: exec.CommandStarting, CreatedAt: time.Now(), BackendSandboxID: r.backend,
		})
		if err != nil || !created {
			t.Fatalf("InsertCommand: created %v, err %v", created, err)
		}
		before := len(r.sb.runs())
		res := r.start(req)
		if res.ID != rec.ID || res.State != exec.CommandRunning {
			t.Fatalf("start: %+v, want %s running", res, rec.ID)
		}
		if n := len(r.sb.runs()) - before; n != 1 {
			t.Fatalf("Run called %d times, want 1", n)
		}
	})
}

// TestStartNotStartedReleasesKey checks every way a start definitely does not happen: no record is
// left, the reason is returned, and the key starts the command once the cause is gone.
func TestStartNotStartedReleasesKey(t *testing.T) {
	for _, tc := range []struct {
		state SandboxState
		want  exec.NotStartedReason
	}{
		{SandboxCreating, exec.NotStartedSuspended},
		{SandboxSuspending, exec.NotStartedSuspended},
		{SandboxSuspended, exec.NotStartedSuspended},
		{SandboxDestroyed, exec.NotStartedDestroyed},
	} {
		t.Run("sandbox record "+string(tc.state), func(t *testing.T) {
			r := newRig(t)
			r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.State = tc.state })
			_, err := r.svc.Start(r.ctx, r.req("key"))
			wantNotStarted(t, err, tc.want)
			if recs := r.listed(); len(recs) != 0 || len(r.sb.runs()) != 0 {
				t.Fatalf("records %v, Run calls %d: want none", recs, len(r.sb.runs()))
			}
			r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.State = SandboxRunning })
			if res := r.start(r.req("key")); res.State != exec.CommandRunning {
				t.Fatalf("start after the sandbox runs: %+v", res)
			}
		})
	}

	t.Run("backend suspended", func(t *testing.T) {
		r := newRig(t)
		if err := r.fake.Suspend(r.ctx, r.backend, sandbox.SuspendOptions{}); err != nil {
			t.Fatal(err)
		}
		_, err := r.svc.Start(r.ctx, r.req("key"))
		wantNotStarted(t, err, exec.NotStartedSuspended)
		if recs := r.listed(); len(recs) != 0 {
			t.Fatalf("records %v, want none", recs)
		}
		if err := r.fake.Resume(r.ctx, r.backend); err != nil {
			t.Fatal(err)
		}
		if res := r.start(r.req("key")); res.State != exec.CommandRunning {
			t.Fatalf("start after resume: %+v", res)
		}
	})

	t.Run("backend destroyed", func(t *testing.T) {
		r := newRig(t)
		if err := r.fake.Destroy(r.ctx, r.backend); err != nil {
			t.Fatal(err)
		}
		_, err := r.svc.Start(r.ctx, r.req("key"))
		wantNotStarted(t, err, exec.NotStartedDestroyed)
		if recs := r.listed(); len(recs) != 0 {
			t.Fatalf("records %v, want none", recs)
		}
		rebuilt, err := r.fake.Create(r.ctx, sandbox.Declaration{Image: "img"})
		if err != nil {
			t.Fatal(err)
		}
		r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.BackendID = rebuilt.ID })
		res := r.start(r.req("key"))
		if res.State != exec.CommandRunning || r.record(res.ID).BackendSandboxID != rebuilt.ID {
			t.Fatalf("start after the rebuild: %+v, record %+v", res, r.record(res.ID))
		}
	})

	t.Run("launch environment failing", func(t *testing.T) {
		r := newRig(t)
		r.delivery.fail("origin", errors.New("telemetry record not written"))
		_, err := r.svc.Start(r.ctx, r.req("key"))
		if err == nil || errors.Is(err, exec.ErrNotStarted) {
			t.Fatalf("want a plain failure, got %v", err)
		}
		if recs := r.listed(); len(recs) != 0 || len(r.sb.runs()) != 0 {
			t.Fatalf("records %v, Run calls %d: want none", recs, len(r.sb.runs()))
		}
		r.delivery.fail("origin", nil)
		if res := r.start(r.req("key")); res.State != exec.CommandRunning {
			t.Fatalf("start after the environment can be taken: %+v", res)
		}
	})

	t.Run("deleting the record is retried", func(t *testing.T) {
		r := newRig(t)
		r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.BackendID = "sbx-gone" })
		r.records.FailNext("DeleteCommand", errors.New("database unavailable"))
		r.records.FailNext("DeleteCommand", errors.New("database unavailable"))
		_, err := r.svc.Start(r.ctx, r.req("key"))
		wantNotStarted(t, err, exec.NotStartedDestroyed)
		if recs := r.listed(); len(recs) != 0 {
			t.Fatalf("records %v, want none", recs)
		}
	})
}

// TestStartCredentialsMissing checks that named credentials that cannot be given are returned, the
// command is not requested and its record is gone.
func TestStartCredentialsMissing(t *testing.T) {
	r := newRig(t)
	missing := exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingAbsent}
	r.delivery.refuse("origin", missing)
	req := r.req("key")
	req.Credentials = []string{"BUILD_TOKEN"}
	_, err := r.svc.Start(r.ctx, req)
	ns := wantNotStarted(t, err, exec.NotStartedCredentials)
	if !slices.Equal(ns.Missing, []exec.MissingCredential{missing}) {
		t.Fatalf("missing %v, want %v", ns.Missing, missing)
	}
	if n := len(r.sb.runs()); n != 0 {
		t.Fatalf("Run called %d times, want 0", n)
	}
	if recs := r.listed(); len(recs) != 0 {
		t.Fatalf("records %v, want none", recs)
	}
	if calls := r.delivery.calls(); len(calls) != 1 || !slices.Equal(calls[0].Names, req.Credentials) {
		t.Fatalf("launches %+v, want one naming %v", calls, req.Credentials)
	}
}

// TestStartUnknownOutcome checks that a start request failing with a command id is answered as
// unknown with a cause in the service's words, matching exec.ErrBackendUnavailable only when the
// runtime is unavailable, is not sent again, and leaves the record starting with both backend ids.
func TestStartUnknownOutcome(t *testing.T) {
	r := newRig(t)
	r.fake.SetUnreachable(true)
	req := r.req("key")
	res := r.start(req)
	if !res.Unknown || res.State != exec.CommandStarting || !errors.Is(res.Cause, exec.ErrBackendUnavailable) {
		t.Fatalf("result %+v, want unknown, starting, cause ErrBackendUnavailable", res)
	}
	if strings.Contains(res.Cause.Error(), "sandboxfake") {
		t.Fatalf("cause %q carries the sandbox module's text", res.Cause)
	}
	rec := r.record(res.ID)
	if rec.State != exec.CommandStarting || rec.BackendSandboxID != r.backend || rec.BackendCommandID == "" || rec.ConfirmedStarted {
		t.Fatalf("record %+v, want starting with both backend ids, not confirmed", rec)
	}
	again := r.start(req)
	if again.ID != res.ID || !again.Unknown || again.State != exec.CommandStarting || again.Cause == nil {
		t.Fatalf("repeated start %+v, want %s unknown", again, res.ID)
	}
	if n := len(r.sb.runs()); n != 1 {
		t.Fatalf("Run called %d times, want 1", n)
	}

	t.Run("deadline during the request", func(t *testing.T) {
		r := newRig(t)
		r.sb.cutWith(fmt.Errorf("sandboxfake: supervisor run call: %w", context.DeadlineExceeded))
		res := r.start(r.req("key"))
		if !res.Unknown || res.State != exec.CommandStarting || res.Cause == nil {
			t.Fatalf("result %+v, want unknown, starting, with a cause", res)
		}
		if errors.Is(res.Cause, exec.ErrBackendUnavailable) || errors.Is(res.Cause, context.DeadlineExceeded) ||
			!strings.Contains(res.Cause.Error(), "deadline exceeded") || strings.Contains(res.Cause.Error(), "sandboxfake") {
			t.Fatalf("cause %q, want one naming the class and matching no sentinel", res.Cause)
		}
		if rec := r.record(res.ID); rec.State != exec.CommandStarting || rec.BackendCommandID == "" {
			t.Fatalf("record %+v, want starting with a backend command id", rec)
		}
	})
}

// TestStartRequest checks the request sent to the sandbox module: the key, the timeout, standard
// input, the order of the environment's sources, and that no credential value reaches the record.
func TestStartRequest(t *testing.T) {
	r := newRig(t)
	r.tools.env = map[string]string{"B": "tools", "C": "tools"}
	r.delivery.setEnv(map[string]string{"C": "launch", "BUILD_TOKEN": "secret-value"})
	r.signer.err = errors.New("signing helper not delivered")
	req := r.req("key")
	req.Env = map[string]string{"A": "request", "B": "request", "C": "request"}
	req.Credentials = []string{"BUILD_TOKEN"}
	req.KeepStdin = true
	res := r.start(req)
	if res.State != exec.CommandRunning {
		t.Fatalf("result %+v, want running", res)
	}

	spec := r.sb.runs()[0]
	if spec.IdempotencyKey != string(res.ID) {
		t.Errorf("key %q, want the command id %q", spec.IdempotencyKey, res.ID)
	}
	if !spec.NoTimeout || spec.Timeout != 0 {
		t.Errorf("no timeout given: NoTimeout %v, Timeout %s", spec.NoTimeout, spec.Timeout)
	}
	if !spec.Stdin || !slices.Equal(spec.Argv, req.Argv) || spec.Dir != req.Dir {
		t.Errorf("spec %+v, want Stdin, argv %v, dir %s", spec, req.Argv, req.Dir)
	}
	wantEnv := map[string]string{"A": "request", "B": "tools", "C": "launch", "BUILD_TOKEN": "secret-value"}
	if !maps.Equal(spec.Env, wantEnv) {
		t.Errorf("environment %v, want %v", spec.Env, wantEnv)
	}
	launch := r.delivery.calls()[0]
	wantLaunch := port.Launch{Sandbox: r.sandbox, BackendID: r.backend, Command: res.ID, Origin: req.Origin, Names: req.Credentials}
	if fmt.Sprint(launch) != fmt.Sprint(wantLaunch) {
		t.Errorf("launch %+v, want %+v", launch, wantLaunch)
	}
	if !slices.Equal(r.signer.asked, []ids.SandboxID{r.sandbox}) {
		t.Errorf("signing helper asked for %v, want %s", r.signer.asked, r.sandbox)
	}

	rec := r.record(res.ID)
	if !maps.Equal(rec.Env, req.Env) || !slices.Equal(rec.Credentials, req.Credentials) {
		t.Errorf("record env %v, credentials %v: want the request's", rec.Env, rec.Credentials)
	}
	if strings.Contains(fmt.Sprintf("%+v", rec), "secret-value") {
		t.Errorf("record %+v holds a credential value", rec)
	}
	if !rec.ConfirmedStarted || rec.StartedAt == nil || rec.BackendCommandID == "" || rec.BackendSandboxID != r.backend {
		t.Errorf("record %+v, want confirmed started with both backend ids", rec)
	}

	timed := r.req("key-timed")
	timed.Timeout = 90 * time.Second
	r.start(timed)
	if spec := r.sb.runs()[1]; spec.Timeout != 90*time.Second || spec.NoTimeout {
		t.Errorf("timeout given: Timeout %s, NoTimeout %v", spec.Timeout, spec.NoTimeout)
	}
}

// TestStartSerialisesOneKey checks that concurrent starts with one key make one request and get one
// command.
func TestStartSerialisesOneKey(t *testing.T) {
	r := newRig(t)
	gate := r.sb.hold()
	const n = 8
	results := make([]exec.StartResult, n)
	errs := make([]error, n)
	waits := make(chan struct{}, n)
	r.svc.keys.waiting = func() { waits <- struct{}{} }
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = r.svc.Start(r.ctx, r.req("key"))
		}()
	}
	eventually(t, "a start request is made", func() bool { return len(r.sb.runs()) > 0 })
	for range n - 1 {
		await(t, "the other calls wait for the key", waits)
	}
	close(gate)
	wg.Wait()
	for i := range n {
		if errs[i] != nil || results[i].ID != results[0].ID || results[i].State != exec.CommandRunning {
			t.Fatalf("call %d: %+v, %v; want %s running", i, results[i], errs[i], results[0].ID)
		}
	}
	if got := len(r.sb.runs()); got != 1 {
		t.Fatalf("Run called %d times, want 1", got)
	}
}

// TestStartNeedsTenant checks that a context without a tenant is refused before anything else.
func TestStartNeedsTenant(t *testing.T) {
	r := newRig(t)
	invalid := r.req("")
	for _, req := range []exec.StartRequest{r.req("key"), invalid} {
		if _, err := r.svc.Start(context.Background(), req); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Fatalf("Start %q: want ErrNoTenantInContext, got %v", req.Key, err)
		}
	}
	if _, err := r.svc.Relaunch(context.Background(), ids.New[ids.CommandID]()); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("Relaunch: want ErrNoTenantInContext, got %v", err)
	}
	if n := len(r.sb.runs()); n != 0 {
		t.Fatalf("Run called %d times, want 0", n)
	}
}

// tracked checks a command that is tracked as a start whose outcome is not known, with the backend
// command: its record is not confirmed started, and it stays starting while the sandbox module holds
// the command running, or ends lost once the sandbox module holds it lost.
func tracked(t *testing.T, r *rig, id ids.CommandID, backendCommand string) {
	t.Helper()
	cmd, err := r.fake.Command(r.ctx, backendCommand)
	if err != nil {
		t.Fatal(err)
	}
	state, reason := exec.CommandStarting, exec.EndReason("")
	if cmd.State == sandbox.CommandFinished {
		state, reason = exec.CommandFinished, exec.EndLost
		eventually(t, "the command is recorded lost", func() bool { return r.record(id).State == exec.CommandFinished })
	}
	if got := r.record(id); got.State != state || got.Reason != reason || got.BackendCommandID != backendCommand || got.ConfirmedStarted {
		t.Fatalf("record %+v, want %s %s with backend command %s, not confirmed", got, state, reason, backendCommand)
	}
}

// TestRelaunchLooksUpByKey checks the resend of a starting record without a backend command id: it
// gets the command the sandbox module holds, an ended one as a start whose outcome is not known that
// then ends lost, and for every answer that says it did not start (the sandbox record not running, a
// state conflict without a command id, named credentials refused) it looks the command up by key
// first. Found, the command is tracked as a start whose outcome is not known; not found, it did not
// start; the lookup failing as unreachable, the record stays starting, a Start under its key does not
// request it again, and the lookup is made again until it answers.
func TestRelaunchLooksUpByKey(t *testing.T) {
	missing := exec.MissingCredential{Name: "BUILD_TOKEN", Reason: exec.MissingUnreadable}
	setup := func(t *testing.T) (*rig, Record) {
		t.Helper()
		r := newRig(t)
		rec, created, err := r.records.InsertCommand(r.ctx, Record{
			ID: ids.New[ids.CommandID](), Key: "relaunch", Sandbox: r.sandbox, Origin: "origin",
			Argv: []string{"make", "check"}, Dir: "/work", Credentials: []string{"BUILD_TOKEN"},
			State: exec.CommandStarting, CreatedAt: time.Now(), BackendSandboxID: r.backend,
		})
		if err != nil || !created {
			t.Fatalf("InsertCommand: created %v, err %v", created, err)
		}
		return r, rec
	}
	sentBefore := func(t *testing.T, r *rig, rec Record) sandbox.Command {
		t.Helper()
		cmd, err := r.fake.Run(r.ctx, r.backend, sandbox.CommandSpec{
			IdempotencyKey: string(rec.ID), Argv: rec.Argv, Dir: rec.Dir, NoTimeout: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		return cmd
	}

	t.Run("resend gets the command the sandbox module holds", func(t *testing.T) {
		r, rec := setup(t)
		cmd := sentBefore(t, r, rec)
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		if err != nil || res.ID != rec.ID || res.State != exec.CommandRunning {
			t.Fatalf("Relaunch: %+v, %v; want %s running", res, err, rec.ID)
		}
		if got := r.record(rec.ID); got.BackendCommandID != cmd.ID || !got.ConfirmedStarted {
			t.Fatalf("record %+v, want backend command %s, confirmed", got, cmd.ID)
		}
		if n := r.fake.Calls(sandboxfake.MethodRun); n != 2 {
			t.Fatalf("Run called %d times on the double, want 2", n)
		}
	})

	t.Run("resend gets a command the sandbox module judged lost", func(t *testing.T) {
		r, rec := setup(t)
		r.fake.SetUnreachable(true)
		cmd, err := r.fake.Run(r.ctx, r.backend, sandbox.CommandSpec{
			IdempotencyKey: string(rec.ID), Argv: rec.Argv, Dir: rec.Dir, NoTimeout: true,
		})
		if cmd.ID == "" || !errors.Is(err, sandbox.ErrRuntimeUnavailable) {
			t.Fatalf("Run while unreachable: %+v, %v", cmd, err)
		}
		r.fake.SetUnreachable(false)
		if n := r.fake.ExpireStartGrace(); n != 1 {
			t.Fatalf("%d commands judged lost, want 1", n)
		}
		// Held output keeps the end of the lost command from being recorded before Relaunch answers.
		release := r.sb.holdOutput()
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		if err != nil || !res.Unknown || res.State != exec.CommandStarting || res.Cause == nil {
			t.Fatalf("Relaunch: %+v, %v; want unknown, starting", res, err)
		}
		close(release)
		tracked(t, r, rec.ID, cmd.ID)
	})

	// Each answer that says the resend did not start is preceded by a lookup by key, since the
	// earlier request may have started the command before the service stopped.
	answers := []struct {
		name   string
		reason exec.NotStartedReason
		refuse func(*rig)
	}{
		{"sandbox record not running", exec.NotStartedSuspended, func(r *rig) {
			r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.State = SandboxSuspended })
		}},
		{"state conflict without a command id", exec.NotStartedSuspended, func(r *rig) {
			if err := r.fake.LoseInstance(r.backend); err != nil {
				r.t.Fatal(err)
			}
		}},
		{"credentials refused", exec.NotStartedCredentials, func(r *rig) { r.delivery.refuse("origin", missing) }},
	}
	for _, a := range answers {
		t.Run(a.name+"/found", func(t *testing.T) {
			r, rec := setup(t)
			cmd := sentBefore(t, r, rec)
			a.refuse(r)
			// Held output keeps the end of a command the refusal ended from being recorded before Relaunch
			// answers.
			release := r.sb.holdOutput()
			res, err := r.svc.Relaunch(r.ctx, rec.ID)
			if err != nil || res.ID != rec.ID || !res.Unknown || res.State != exec.CommandStarting || res.Cause == nil {
				t.Fatalf("Relaunch: %+v, %v; want %s unknown, starting", res, err, rec.ID)
			}
			close(release)
			tracked(t, r, rec.ID, cmd.ID)
		})

		t.Run(a.name+"/not found", func(t *testing.T) {
			r, rec := setup(t)
			a.refuse(r)
			_, err := r.svc.Relaunch(r.ctx, rec.ID)
			ns := wantNotStarted(t, err, a.reason)
			if a.reason == exec.NotStartedCredentials && !slices.Equal(ns.Missing, []exec.MissingCredential{missing}) {
				t.Fatalf("missing %v, want %v", ns.Missing, missing)
			}
			if n := r.sb.lookupCalls(); n != 1 {
				t.Fatalf("looked up by key %d times, want 1", n)
			}
			r.gone(rec.ID)
		})

		t.Run(a.name+"/lookup unreachable", func(t *testing.T) {
			r, rec := setup(t)
			cmd := sentBefore(t, r, rec)
			a.refuse(r)
			r.sb.setLookupDown(true)
			res, err := r.svc.Relaunch(r.ctx, rec.ID)
			if err != nil || res.ID != rec.ID || !res.Unknown || res.State != exec.CommandStarting ||
				!errors.Is(res.Cause, exec.ErrBackendUnavailable) {
				t.Fatalf("Relaunch: %+v, %v; want %s unknown, starting, cause ErrBackendUnavailable", res, err, rec.ID)
			}
			launches, runs := len(r.delivery.calls()), len(r.sb.runs())
			again := r.start(exec.StartRequest{
				Sandbox: exec.ByID(r.sandbox), Key: rec.Key, Origin: rec.Origin, Argv: rec.Argv, Dir: rec.Dir,
				Credentials: rec.Credentials,
			})
			if again.ID != rec.ID || !again.Unknown || again.State != exec.CommandStarting {
				t.Fatalf("Start under the key while the lookup waits: %+v, want %s unknown, starting", again, rec.ID)
			}
			if len(r.delivery.calls()) != launches || len(r.sb.runs()) != runs {
				t.Fatal("Start under the key while the lookup waits requested the command again")
			}
			eventually(t, "the lookup is made again", func() bool { return r.sb.lookupCalls() >= 3 })
			if got := r.record(rec.ID); fmt.Sprint(got) != fmt.Sprint(rec) {
				t.Fatalf("record changed while the lookup fails: %+v, was %+v", got, rec)
			}
			r.sb.setLookupDown(false)
			eventually(t, "the command found by key is recorded", func() bool { return r.record(rec.ID).BackendCommandID == cmd.ID })
			tracked(t, r, rec.ID, cmd.ID)
		})
	}

	t.Run("records in other states", func(t *testing.T) {
		r, rec := setup(t)
		res := r.start(r.req("running"))
		if _, err := r.svc.Relaunch(r.ctx, res.ID); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Fatalf("Relaunch of a running command: want ErrInvalidRequest, got %v", err)
		}
		if _, err := r.svc.Relaunch(r.ctx, ids.New[ids.CommandID]()); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("Relaunch of an unknown command: want ErrNoSuchCommand, got %v", err)
		}
		if got := r.record(rec.ID); got.State != exec.CommandStarting {
			t.Fatalf("record %+v changed", got)
		}
	})
}

// TestLookupRetriedOnlyWhileUnreachable checks that a lookup by key failing for a reason other than an
// unreachable backend or an answer that something is not there is not made again, whether the first
// lookup fails so or a lookup made again after the backend was unreachable does: the record stays as
// it is, and calls are answered as starting with an outcome that is not known, in words that carry
// none of the sandbox module's text.
func TestLookupRetriedOnlyWhileUnreachable(t *testing.T) {
	const raw = "recordingSandboxes: listing commands"
	permanent := fmt.Errorf("%s: %w", raw, sandbox.ErrInvalidRequest)
	setup := func(t *testing.T) (*rig, Record) {
		t.Helper()
		r := newRig(t)
		rec := r.interrupted(r.req("relaunch"), time.Now())
		// The resend does not start, so the command is looked up by key.
		r.records.ChangeSandbox(r.ctx, r.sandbox, func(s *Sandbox) { s.State = SandboxSuspended })
		return r, rec
	}
	unknown := func(t *testing.T, what string, res exec.StartResult, err error) {
		t.Helper()
		switch {
		case err != nil || !res.Unknown || res.State != exec.CommandStarting || res.Cause == nil:
			t.Errorf("%s: %+v, %v; want starting with an unknown outcome", what, res, err)
		case strings.Contains(res.Cause.Error(), raw):
			t.Errorf("%s: the cause carries the sandbox module's text: %v", what, res.Cause)
		}
	}
	unchanged := func(t *testing.T, r *rig, rec Record) {
		t.Helper()
		if got := r.record(rec.ID); fmt.Sprint(got) != fmt.Sprint(rec) {
			t.Errorf("record changed after a lookup that failed: %+v, was %+v", got, rec)
		}
	}

	t.Run("first lookup", func(t *testing.T) {
		r, rec := setup(t)
		r.sb.failLookups(permanent)
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		unknown(t, "Relaunch with a lookup that cannot succeed", res, err)
		res, err = r.svc.Relaunch(r.ctx, rec.ID)
		unknown(t, "Relaunch again", res, err)
		if err := r.svc.Close(); err != nil {
			t.Fatal(err)
		}
		if n := r.sb.lookupCalls(); n != 1 {
			t.Errorf("looked up by key %d times, want 1", n)
		}
		unchanged(t, r, rec)
	})

	t.Run("lookup made again", func(t *testing.T) {
		r, rec := setup(t)
		r.sb.setLookupDown(true)
		res, err := r.svc.Relaunch(r.ctx, rec.ID)
		if err != nil || !res.Unknown || !errors.Is(res.Cause, exec.ErrBackendUnavailable) {
			t.Fatalf("Relaunch with the lookup unreachable: %+v, %v; want unknown, cause ErrBackendUnavailable", res, err)
		}
		eventually(t, "the lookup is made again while unreachable", func() bool { return r.sb.lookupCalls() >= 2 })
		r.sb.failLookups(permanent)
		eventually(t, "the lookup fails", func() bool { return r.sb.failedLookups() >= 1 })
		res, err = r.svc.Relaunch(r.ctx, rec.ID)
		unknown(t, "Relaunch after the lookup failed", res, err)
		if err := r.svc.Close(); err != nil {
			t.Fatal(err)
		}
		if n := r.sb.failedLookups(); n != 1 {
			t.Errorf("the failing lookup was made %d times, want 1", n)
		}
		unchanged(t, r, rec)
	})
}
