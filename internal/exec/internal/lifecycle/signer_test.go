package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

var signerArgv = []string{sandbox.ScratchDir + "/bin/ssh-signer", "--socket", sandbox.ScratchDir + "/ssh.sock"}

var errCrash = errors.New("crash")

// onlyCommand returns the one command of the backend sandbox.
func (h *harness) onlyCommand(ctx context.Context, backendID string) sandbox.Command {
	h.t.Helper()
	cs := h.commandsOf(ctx, backendID)
	if len(cs) != 1 {
		h.t.Fatalf("commands = %+v, want one", cs)
	}
	return cs[0]
}

// TestSignerStart checks the signing helper's command, its keys, and that a start repeated after a
// crash between the run and SetSigner reaches the same command.
func TestSignerStart(t *testing.T) {
	t.Run("command spec", func(t *testing.T) {
		h := newHarness(t)
		sp := h.spy()
		ctx := h.ctx()
		rec := h.seedRunning(ctx)

		h.svc.startSigner(ctx, rec.ID, signerArgv)

		specs, _ := sp.seen()
		want := sandbox.CommandSpec{
			IdempotencyKey: "exec-signer-1",
			Argv:           signerArgv,
			Dir:            sandbox.ScratchDir,
			NoTimeout:      true,
			NoOutput:       true,
		}
		if len(specs) != 1 || !reflect.DeepEqual(specs[0], want) {
			t.Fatalf("Run specs = %+v, want [%+v]", specs, want)
		}
		c := h.onlyCommand(ctx, rec.BackendID)
		if c.IdempotencyKey != want.IdempotencyKey || !slices.Equal(c.Argv, signerArgv) || c.Dir != sandbox.ScratchDir ||
			c.Timeout != 0 || c.Stdin || c.TTY != nil || !c.NoOutput || c.State != sandbox.CommandRunning {
			t.Fatalf("command = %+v", c)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != c.ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, c.ID)
		}
	})

	t.Run("keys", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		first := h.onlyCommand(ctx, rec.BackendID)
		if err := h.sandbox.Exit(first.ID, 0); err != nil {
			t.Fatal(err)
		}

		h.svc.startSigner(ctx, rec.ID, signerArgv)
		cs := h.commandsOf(ctx, rec.BackendID)
		if len(cs) != 2 || cs[1].IdempotencyKey != "exec-signer-after-"+first.ID {
			t.Fatalf("commands after a restart = %+v", cs)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != cs[1].ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, cs[1].ID)
		}

		other := mustCreateRecord(t, h.records, ctx, newRecord("second backend"))
		h.addBackend(ctx, other.ID, 1)
		backend := h.addBackend(ctx, other.ID, 2)
		h.svc.startSigner(ctx, other.ID, signerArgv)
		if c := h.onlyCommand(ctx, backend); c.IdempotencyKey != "exec-signer-2" {
			t.Fatalf("first key in backend sandbox 2 = %q", c.IdempotencyKey)
		}

		for _, k := range []string{signerKey("", 1), signerKey(string(ids.New[ids.CommandID]()), 0)} {
			if _, err := ids.Parse[ids.CommandID](k); err == nil {
				t.Fatalf("key %q is a UUID", k)
			}
		}
	})

	t.Run("repeat after a crash before SetSigner", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.records.FailNext("SetSigner", errCrash)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != "" {
			t.Fatalf("SignerCommandID after the crash = %q", got.SignerCommandID)
		}

		h.svc.startSigner(ctx, rec.ID, signerArgv)
		c := h.onlyCommand(ctx, rec.BackendID)
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != c.ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, c.ID)
		}
		if n := h.sandbox.Calls(sandboxfake.MethodRun); n != 2 {
			t.Fatalf("Run calls = %d, want 2", n)
		}
	})

	t.Run("the crashed attempt's helper ended meanwhile", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.records.FailNext("SetSigner", errCrash)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		lost := h.onlyCommand(ctx, rec.BackendID)
		if err := h.sandbox.Exit(lost.ID, 1); err != nil {
			t.Fatal(err)
		}

		h.svc.startSigner(ctx, rec.ID, signerArgv)
		cs := h.commandsOf(ctx, rec.BackendID)
		if len(cs) != 2 || cs[1].State != sandbox.CommandRunning || cs[1].IdempotencyKey != "exec-signer-after-"+lost.ID {
			t.Fatalf("commands = %+v", cs)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != cs[1].ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, cs[1].ID)
		}
	})

	t.Run("a running helper is not started again", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		h.onlyCommand(ctx, rec.BackendID)
		if n := h.sandbox.Calls(sandboxfake.MethodRun); n != 1 {
			t.Fatalf("Run calls = %d, want 1", n)
		}
	})

	t.Run("no helper", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, nil)
		if n := h.sandbox.Calls(sandboxfake.MethodRun); n != 0 {
			t.Fatalf("Run calls = %d", n)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != "" {
			t.Fatalf("SignerCommandID = %q", got.SignerCommandID)
		}
	})

	t.Run("a failure is logged", func(t *testing.T) {
		h := newHarness(t)
		var buf bytes.Buffer
		ctx := log.WithLogger(h.ctx(), slog.New(slog.NewJSONHandler(&buf, nil)))
		rec := h.seedRunning(ctx)
		h.sandbox.FailNext(sandboxfake.MethodRun, fmt.Errorf("refused at %s: %w", daemonPath, sandbox.ErrRuntimeUnavailable))

		h.svc.startSigner(ctx, rec.ID, signerArgv)

		out := buf.String()
		if !strings.Contains(out, `"msg":"signing helper not started"`) || !strings.Contains(out, string(rec.ID)) {
			t.Fatalf("log = %s", out)
		}
		if strings.Contains(out, daemonPath) {
			t.Fatalf("log carries the sandbox module's text: %s", out)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != "" {
			t.Fatalf("SignerCommandID = %q", got.SignerCommandID)
		}
	})
}

// TestSignerEnsureRunning checks that EnsureRunning starts the helper only for a running record
// whose recorded helper does not run, with the argv of the last delivery or of the recorded helper.
func TestSignerEnsureRunning(t *testing.T) {
	t.Run("a running helper is left alone", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		if err := h.svc.EnsureRunning(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		h.onlyCommand(ctx, rec.BackendID)
		if n := h.sandbox.Calls(sandboxfake.MethodRun); n != 1 {
			t.Fatalf("Run calls = %d, want 1", n)
		}
	})

	t.Run("a finished helper is restarted with the same argv", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		old := h.onlyCommand(ctx, rec.BackendID)
		if err := h.sandbox.Exit(old.ID, 2); err != nil {
			t.Fatal(err)
		}
		if err := h.svc.EnsureRunning(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		cs := h.commandsOf(ctx, rec.BackendID)
		if len(cs) != 2 || !slices.Equal(cs[1].Argv, signerArgv) || cs[1].State != sandbox.CommandRunning ||
			cs[1].IdempotencyKey != "exec-signer-after-"+old.ID {
			t.Fatalf("commands = %+v", cs)
		}
		if got := getRecord(t, h.records, ctx, rec.ID); got.SignerCommandID != cs[1].ID {
			t.Fatalf("SignerCommandID = %q, want %q", got.SignerCommandID, cs[1].ID)
		}
	})

	t.Run("after a restart the recorded helper's argv", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		old := h.onlyCommand(ctx, rec.BackendID)
		if err := h.sandbox.Exit(old.ID, 0); err != nil {
			t.Fatal(err)
		}
		h.restart()
		if err := h.svc.EnsureRunning(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		cs := h.commandsOf(ctx, rec.BackendID)
		if len(cs) != 2 || !slices.Equal(cs[1].Argv, signerArgv) || cs[1].State != sandbox.CommandRunning {
			t.Fatalf("commands = %+v", cs)
		}
	})

	t.Run("records not running are left alone", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		creating := mustCreateRecord(t, h.records, ctx, newRecord("creating"))
		suspending := h.seedRunning(ctx)
		h.transition(ctx, suspending.ID, StateRunning, StateSuspending)
		suspended := h.seedRunning(ctx)
		h.transition(ctx, suspended.ID, StateRunning, StateSuspended)
		for _, id := range []ids.SandboxID{creating.ID, suspending.ID, suspended.ID} {
			h.svc.signers.set(id, signerArgv)
			if err := h.svc.EnsureRunning(ctx, id); err != nil {
				t.Fatalf("EnsureRunning(%s): %v", id, err)
			}
		}
		if r, c := h.sandbox.Calls(sandboxfake.MethodRun), h.sandbox.Calls(sandboxfake.MethodCommand); r != 0 || c != 0 {
			t.Fatalf("Run calls = %d, Command calls = %d", r, c)
		}
	})

	t.Run("no helper expected", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		delivered := h.seedRunning(ctx)
		h.svc.startSigner(ctx, delivered.ID, nil)
		unknown := h.seedRunning(ctx)
		for _, id := range []ids.SandboxID{delivered.ID, unknown.ID} {
			if err := h.svc.EnsureRunning(ctx, id); err != nil {
				t.Fatalf("EnsureRunning(%s): %v", id, err)
			}
		}
		if r, c := h.sandbox.Calls(sandboxfake.MethodRun), h.sandbox.Calls(sandboxfake.MethodCommand); r != 0 || c != 0 {
			t.Fatalf("Run calls = %d, Command calls = %d", r, c)
		}
	})

	t.Run("errors", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		calls := h.sandbox.Calls(sandboxfake.MethodCommand)

		wantErr(t, h.svc.EnsureRunning(context.Background(), rec.ID), tenant.ErrNoTenantInContext)
		wantErr(t, h.svc.EnsureRunning(ctx, ids.New[ids.SandboxID]()), exec.ErrNoSuchSandbox)
		if n := h.sandbox.Calls(sandboxfake.MethodCommand); n != calls {
			t.Fatalf("Command calls = %d, want %d", n, calls)
		}

		if err := h.sandbox.LoseInstance(rec.BackendID); err != nil {
			t.Fatal(err)
		}
		wantErr(t, h.svc.EnsureRunning(ctx, rec.ID), errBackendFailed)
		h.sandbox.FailNext(sandboxfake.MethodCommand, fmt.Errorf("down: %w", sandbox.ErrRuntimeUnavailable))
		wantErr(t, h.svc.EnsureRunning(ctx, rec.ID), exec.ErrBackendUnavailable)
	})

	t.Run("waits for the sandbox's turn", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.signers.set(rec.ID, signerArgv)
		release, err := h.svc.turns.acquire(ctx, rec.ID)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- h.svc.EnsureRunning(ctx, rec.ID) }()
		waitFor(t, "EnsureRunning waits for the turn", func() bool { return h.turnRefs(rec.ID) == 2 })
		if n := h.sandbox.Calls(sandboxfake.MethodRun); n != 0 {
			t.Fatalf("Run calls while the turn is held = %d", n)
		}
		release()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		h.onlyCommand(ctx, rec.BackendID)
	})
}

// TestSignerCancelWaits checks that cancelling the signing helper returns only after the sandbox
// module reports it ended or gone, and with ctx's error when ctx ends first.
func TestSignerCancelWaits(t *testing.T) {
	started := func(t *testing.T) (*harness, *spySandboxes, context.Context, SandboxRecord) {
		t.Helper()
		h := newHarness(t)
		sp := h.spy()
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		h.svc.startSigner(ctx, rec.ID, signerArgv)
		return h, sp, ctx, getRecord(t, h.records, ctx, rec.ID)
	}

	t.Run("waits until the helper ended", func(t *testing.T) {
		h, sp, ctx, rec := started(t)
		sp.holdCancel = true
		done := make(chan error, 1)
		go func() { done <- h.svc.cancelSigner(ctx, rec) }()
		waitFor(t, "cancelSigner polls", func() bool { return h.clock.Waiters() > 0 })
		h.clock.Advance(h.svc.signerPoll)
		waitFor(t, "cancelSigner polls again", func() bool { return h.clock.Waiters() > 0 })
		select {
		case err := <-done:
			t.Fatalf("cancelSigner returned %v while the helper runs", err)
		default:
		}

		if err := h.sandbox.Exit(rec.SignerCommandID, 0); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(h.svc.signerPoll)
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("cancelSigner did not return after the helper ended")
		}
		if _, cancelled := sp.seen(); !slices.Equal(cancelled, []string{rec.SignerCommandID}) {
			t.Fatalf("cancelled = %v", cancelled)
		}
	})

	t.Run("ctx ends first", func(t *testing.T) {
		h, sp, ctx, rec := started(t)
		sp.holdCancel = true
		wctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { done <- h.svc.cancelSigner(wctx, rec) }()
		waitFor(t, "cancelSigner polls", func() bool { return h.clock.Waiters() > 0 })
		cancel()
		wantErr(t, <-done, context.Canceled)
		c, err := h.sandbox.Command(ctx, rec.SignerCommandID)
		if err != nil || c.State != sandbox.CommandRunning {
			t.Fatalf("helper = %+v, %v", c, err)
		}
	})

	t.Run("ended at once, ended before or gone", func(t *testing.T) {
		h, _, ctx, rec := started(t)
		if err := h.svc.cancelSigner(ctx, rec); err != nil {
			t.Fatal(err)
		}
		c, err := h.sandbox.Command(ctx, rec.SignerCommandID)
		if err != nil || c.Reason != sandbox.ReasonCancelled {
			t.Fatalf("helper = %+v, %v", c, err)
		}
		if err := h.svc.cancelSigner(ctx, rec); err != nil {
			t.Fatalf("cancel of an ended helper: %v", err)
		}
		if err := h.sandbox.Destroy(ctx, rec.BackendID); err != nil {
			t.Fatal(err)
		}
		if err := h.svc.cancelSigner(ctx, rec); err != nil {
			t.Fatalf("cancel of a helper the sandbox module no longer has: %v", err)
		}
		if n := h.clock.Waiters(); n != 0 {
			t.Fatalf("timers = %d", n)
		}
	})

	t.Run("no recorded helper", func(t *testing.T) {
		h := newHarness(t)
		sp := h.spy()
		ctx := h.ctx()
		rec := h.seedRunning(ctx)
		if err := h.svc.cancelSigner(ctx, rec); err != nil {
			t.Fatal(err)
		}
		if _, cancelled := sp.seen(); len(cancelled) != 0 {
			t.Fatalf("cancelled = %v", cancelled)
		}
	})

	t.Run("the sandbox module fails", func(t *testing.T) {
		h, _, ctx, rec := started(t)
		h.sandbox.FailNext(sandboxfake.MethodCancel, fmt.Errorf("down: %w", sandbox.ErrRuntimeUnavailable))
		wantErr(t, h.svc.cancelSigner(ctx, rec), exec.ErrBackendUnavailable)
		h.sandbox.FailNext(sandboxfake.MethodCommand, errors.New("unknown"))
		wantErr(t, h.svc.cancelSigner(ctx, rec), errBackendFailed)
	})
}

func TestLifecycleLogsCarryNoSpeedText(t *testing.T) {
	const text = "SPEEDTEXT /var/lib/daemon-side/secret"
	type logged struct {
		Msg     string `json:"msg"`
		Sandbox string `json:"sandbox"`
		Backend string `json:"backend"`
		Cause   string `json:"cause"`
		Error   string `json:"error"`
	}
	read := func(t *testing.T, out, msg string) logged {
		t.Helper()
		if strings.Contains(out, "SPEEDTEXT") || strings.Contains(out, "daemon-side") {
			t.Fatalf("log carries speed's text or a host path: %s", out)
		}
		var found []logged
		for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
			var l logged
			if err := json.Unmarshal([]byte(line), &l); err != nil {
				t.Fatalf("log line %q: %v", line, err)
			}
			if l.Msg == msg {
				found = append(found, l)
			}
		}
		if len(found) != 1 || found[0].Error != "" {
			t.Fatalf("records %+v for %q, want one with a cause and no error text", found, msg)
		}
		return found[0]
	}

	for _, c := range []struct {
		name  string
		err   error
		cause string
	}{
		{"a credential class", fmt.Errorf("%s: %w", text, credential.ErrUnavailable), "credential.ErrUnavailable"},
		{"a delivery class", fmt.Errorf("%s: %w", text, delivery.ErrGone), "delivery.ErrGone"},
		{"a sandbox module class", fmt.Errorf("%s: %w", text, sandbox.ErrRuntimeUnavailable), "sandbox.ErrRuntimeUnavailable"},
		{"no class", errors.New(text), "unclassified"},
	} {
		t.Run("delivery plan not withdrawn, "+c.name, func(t *testing.T) {
			h := newHarness(t)
			var buf bytes.Buffer
			ctx := log.WithLogger(h.ctx(), slog.New(slog.NewJSONHandler(&buf, nil)))
			rec := h.create(ctx, h.request("key-1"))
			if err := h.sandbox.Destroy(ctx, "sbx-1"); err != nil {
				t.Fatal(err)
			}
			h.delivery.forgetErr = c.err
			if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
				t.Fatal(err)
			}
			l := read(t, buf.String(), "delivery plan not withdrawn")
			if l.Cause != c.cause || l.Backend != "sbx-1" || l.Sandbox != string(rec.ID) {
				t.Errorf("record %+v, want cause %q, backend sbx-1 and sandbox %s", l, c.cause, rec.ID)
			}
		})
	}

	t.Run("signing helper not started", func(t *testing.T) {
		h := newHarness(t)
		var buf bytes.Buffer
		ctx := log.WithLogger(h.ctx(), slog.New(slog.NewJSONHandler(&buf, nil)))
		rec := h.seedRunning(ctx)
		h.sandbox.FailNext(sandboxfake.MethodRun, fmt.Errorf("%s: %w", text, sandbox.ErrRuntimeUnavailable))

		h.svc.startSigner(ctx, rec.ID, signerArgv)

		l := read(t, buf.String(), "signing helper not started")
		if l.Cause != "exec.ErrBackendUnavailable" || l.Sandbox != string(rec.ID) {
			t.Errorf("record %+v, want the exec class and sandbox %s", l, rec.ID)
		}
	})
}
