package lifecycle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

func wantTime(t *testing.T, name string, got *time.Time, want time.Time) {
	t.Helper()
	if got == nil || !got.Equal(want) {
		t.Fatalf("%s = %v, want %v", name, got, want)
	}
}

// TestResumeSequence checks the order of resuming a suspended sandbox in place, and that running,
// suspending, creating and dedicated sandboxes are resumed as their record says.
func TestResumeSequence(t *testing.T) {
	t.Run("suspended sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.signer = port.SignerCommand{Argv: signerArgv}
		rec := h.create(ctx, h.request("key-1"))
		h.clock.Advance(time.Minute)
		rec = h.suspendAll(ctx, rec.ID)
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Get sbx-1",
			"CheckMounts",
			"sandbox.Resume sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 resumed",
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Run exec-signer-after-" + rec.SignerCommandID,
			"records.SetSigner",
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateRunning)
		wantTime(t, "RunningSince", got.RunningSince, h.clock.Now())
		wantTime(t, "SuspendedAt", got.SuspendedAt, *rec.SuspendedAt)
		if got.BackendID != "sbx-1" {
			t.Fatalf("BackendID = %q, want sbx-1", got.BackendID)
		}
		if signers := h.runningSigners(ctx, "sbx-1"); len(signers) != 1 || signers[0].ID != got.SignerCommandID {
			t.Fatalf("running commands = %+v, signer %q", signers, got.SignerCommandID)
		}
	})

	t.Run("running sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		mark := h.trace.mark()

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{"sandbox.Get sbx-1"})
		if got := getRecord(t, h.records, ctx, rec.ID); !reflect.DeepEqual(got, rec) {
			t.Fatalf("record = %+v, want %+v", got, rec)
		}
	})

	t.Run("suspending sandbox whose backend sandbox runs", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.signer = port.SignerCommand{Argv: signerArgv}
		rec := h.create(ctx, h.request("key-1"))
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Get sbx-1",
			"CheckMounts",
			"sandbox.Resume sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 resumed",
			"sandbox.Command " + rec.SignerCommandID,
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateRunning)
		wantTime(t, "RunningSince", got.RunningSince, *rec.RunningSince)
	})

	t.Run("creating sandbox continues its creation", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.deliverErr = errors.New("not delivered in time")
		id, _ := h.svc.Create(ctx, h.request("key-1"))
		h.delivery.deliverErr = nil
		mark := h.trace.mark()

		if err := h.svc.Resume(ctx, exec.ByID(id)); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Get sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 created",
			"records.Transition running",
		})
		wantState(t, getRecord(t, h.records, ctx, id), StateRunning)
	})

	t.Run("dedicated sandbox by project", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		r.Kind = exec.KindDedicated
		rec := h.create(ctx, r)
		h.suspendAll(ctx, rec.ID)

		if err := h.svc.Resume(ctx, exec.DedicatedOf(r.Project)); err != nil {
			t.Fatal(err)
		}
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
	})
}

// TestResumeRebuilds checks that a sandbox the sandbox module no longer has is rebuilt in a new
// backend sandbox from its declaration, the old one retired and its delivery plan withdrawn, and that
// a failed rebuild is continued without a third backend sandbox.
func TestResumeRebuilds(t *testing.T) {
	t.Run("backend sandbox gone", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.signer = port.SignerCommand{Argv: signerArgv}
		rec := h.create(ctx, h.request("key-1"))
		h.clock.Advance(time.Minute)
		if err := h.sandbox.Destroy(ctx, "sbx-1"); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		now := h.clock.Now()
		mark := h.trace.mark()

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatal(err)
		}
		got := getRecord(t, h.records, ctx, rec.ID)
		next := got.BackendID
		if next == "" || next == "sbx-1" {
			t.Fatalf("BackendID = %q, want a new backend sandbox", next)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"sandbox.Get sbx-1",
			"records.Transition suspended",
			"CheckMounts",
			"Prepare",
			"Declare",
			"sandbox.Create " + backendKey(rec.ID, 2),
			"records.SetBackend " + next,
			"Forget sbx-1",
			"ToolsPrepare " + next,
			"Deliver " + next + " created",
			"sandbox.Command " + rec.SignerCommandID,
			"sandbox.Run exec-signer-after-" + rec.SignerCommandID,
			"records.SetSigner",
			"records.Transition running",
		})
		wantState(t, got, StateRunning)
		wantTime(t, "SuspendedAt", got.SuspendedAt, now)
		wantTime(t, "RunningSince", got.RunningSince, now)
		if live := h.liveBackends(ctx); !slices.Equal(live, []string{next}) {
			t.Fatalf("backend sandboxes = %q, want [%s]", live, next)
		}
		bs := h.history(ctx, rec.ID)
		if len(bs) != 2 || bs[0].BackendID != "sbx-1" || bs[0].RetiredAt == nil || !bs[0].RetiredAt.Equal(now) ||
			bs[1].BackendID != next || bs[1].Seq != 2 || bs[1].RetiredAt != nil {
			t.Fatalf("backends = %+v", bs)
		}
		if signers := h.runningSigners(ctx, next); len(signers) != 1 || signers[0].ID != got.SignerCommandID {
			t.Fatalf("running commands = %+v, signer %q", signers, got.SignerCommandID)
		}
	})

	t.Run("withdrawing the old plan fails", func(t *testing.T) {
		h := newHarness(t)
		var buf bytes.Buffer
		ctx := log.WithLogger(h.ctx(), slog.New(slog.NewJSONHandler(&buf, nil)))
		rec := h.create(ctx, h.request("key-1"))
		if err := h.sandbox.Destroy(ctx, "sbx-1"); err != nil {
			t.Fatal(err)
		}
		h.delivery.forgetErr = errors.New("plan store down")

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatal(err)
		}
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
		if !strings.Contains(buf.String(), "delivery plan not withdrawn") || !strings.Contains(buf.String(), `"backend":"sbx-1"`) {
			t.Fatalf("log = %s", buf.String())
		}
	})

	t.Run("repeated after a failure", func(t *testing.T) {
		for _, c := range []struct {
			name string
			fail func(h *harness)
			heal func(h *harness)
			want error
		}{
			{
				name: "Tools.Prepare",
				fail: func(h *harness) { h.tools.prepareErr = errors.New("links not written") },
				heal: func(h *harness) { h.tools.prepareErr = nil },
				want: exec.ErrPrepareFailed,
			},
			{
				name: "SetBackend",
				fail: func(h *harness) { h.records.FailNext("SetBackend", errCrash) },
				heal: func(*harness) {},
				want: errCrash,
			},
		} {
			t.Run(c.name, func(t *testing.T) {
				h := newHarness(t)
				ctx := h.ctx()
				rec := h.create(ctx, h.request("key-1"))
				if err := h.sandbox.Destroy(ctx, "sbx-1"); err != nil {
					t.Fatal(err)
				}
				c.fail(h)
				wantErr(t, h.svc.Resume(ctx, exec.ByID(rec.ID)), c.want)
				wantState(t, getRecord(t, h.records, ctx, rec.ID), StateSuspended)
				c.heal(h)

				if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
					t.Fatal(err)
				}
				got := getRecord(t, h.records, ctx, rec.ID)
				wantState(t, got, StateRunning)
				if live := h.liveBackends(ctx); !slices.Equal(live, []string{"sbx-2"}) || got.BackendID != "sbx-2" {
					t.Fatalf("backend sandboxes = %q, BackendID %q, want sbx-2", live, got.BackendID)
				}
				if bs := h.history(ctx, rec.ID); len(bs) != 2 {
					t.Fatalf("backends = %+v, want two", bs)
				}
			})
		}
	})

	t.Run("no backend sandbox recorded", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := mustCreateRecord(t, h.records, ctx, newRecord("key-1"))
		h.transition(ctx, rec.ID, StateCreating, StateSuspended)
		mark := h.trace.mark()

		if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"CheckMounts",
			"Prepare",
			"Declare",
			"sandbox.Create " + backendKey(rec.ID, 1),
			"records.SetBackend sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 created",
			"records.Transition running",
		})
	})
}

// TestResumeLostInPlace checks that a sandbox whose compute instance the sandbox module judged lost
// is recorded suspended at that time and resumed in the same backend sandbox, with its delivery
// synced and its signing helper restarted.
func TestResumeLostInPlace(t *testing.T) {
	for _, state := range []RecordState{StateRunning, StateSuspending} {
		t.Run(string(state), func(t *testing.T) {
			h := newHarness(t)
			ctx := h.ctx()
			h.delivery.signer = port.SignerCommand{Argv: signerArgv}
			rec := h.create(ctx, h.request("key-1"))
			if state == StateSuspending {
				h.transition(ctx, rec.ID, StateRunning, StateSuspending)
			}
			h.clock.Advance(time.Minute)
			lostAt := h.clock.Now()
			if err := h.sandbox.LoseInstance("sbx-1"); err != nil {
				t.Fatal(err)
			}
			h.clock.Advance(time.Minute)
			mark := h.trace.mark()

			if err := h.svc.Resume(ctx, exec.ByID(rec.ID)); err != nil {
				t.Fatal(err)
			}
			wantTrace(t, h.trace.since(mark), []string{
				"sandbox.Get sbx-1",
				"records.Transition suspended",
				"CheckMounts",
				"sandbox.Resume sbx-1",
				"ToolsPrepare sbx-1",
				"Deliver sbx-1 resumed",
				"sandbox.Command " + rec.SignerCommandID,
				"sandbox.Run exec-signer-after-" + rec.SignerCommandID,
				"records.SetSigner",
				"records.Transition running",
			})
			got := getRecord(t, h.records, ctx, rec.ID)
			wantState(t, got, StateRunning)
			wantTime(t, "SuspendedAt", got.SuspendedAt, lostAt)
			wantTime(t, "RunningSince", got.RunningSince, h.clock.Now())
			if got.BackendID != "sbx-1" || len(h.history(ctx, rec.ID)) != 1 {
				t.Fatalf("BackendID = %q, backends %+v, want sbx-1 only", got.BackendID, h.history(ctx, rec.ID))
			}
			if signers := h.runningSigners(ctx, "sbx-1"); len(signers) != 1 || signers[0].ID != got.SignerCommandID {
				t.Fatalf("running commands = %+v, signer %q", signers, got.SignerCommandID)
			}
		})
	}
}

// TestResumeRefusals checks the errors of Resume and that a failed resume leaves the record
// suspended.
func TestResumeRefusals(t *testing.T) {
	t.Run("nothing to resume", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		destroyed := h.create(ctx, h.request("key-2"))
		h.transition(ctx, destroyed.ID, StateRunning, StateDestroyed)

		cases := []struct {
			name string
			ctx  context.Context
			ref  exec.SandboxRef
			want error
		}{
			{"destroyed", ctx, exec.ByID(destroyed.ID), exec.ErrSandboxDestroyed},
			{"unknown id", ctx, exec.ByID(ids.New[ids.SandboxID]()), exec.ErrNoSuchSandbox},
			{"no dedicated sandbox", ctx, exec.DedicatedOf(rec.Project), exec.ErrNoSuchSandbox},
			{"invalid ref", ctx, exec.SandboxRef{}, exec.ErrInvalidRequest},
			{"no tenant", context.Background(), exec.ByID(rec.ID), tenant.ErrNoTenantInContext},
			{"other tenant", h.enter("tenant-b"), exec.ByID(rec.ID), exec.ErrNoSuchSandbox},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				mark := h.trace.mark()
				wantErr(t, h.svc.Resume(c.ctx, c.ref), c.want)
				if calls := h.trace.since(mark); len(calls) != 0 {
					t.Fatalf("calls = %q, want none", calls)
				}
			})
		}
	})

	refused := func(sentinel error) error {
		return fmt.Errorf("docker daemon at %s: %w", daemonPath, sentinel)
	}
	cases := []struct {
		name    string
		arrange func(h *harness, dir string)
		want    error
	}{
		{
			name:    "mount refused by the check",
			arrange: func(h *harness, dir string) { h.paths.err = &exec.MountRejectedError{Dir: dir} },
			want:    exec.ErrMountRejected,
		},
		{
			name: "mount refused by the sandbox module",
			arrange: func(h *harness, dir string) {
				h.sandbox.FailNext(sandboxfake.MethodResume, &sandbox.MountNotAllowedError{
					Source: "projects", Target: dir, Err: refused(sandbox.ErrMountNotAllowed),
				})
			},
			want: exec.ErrMountRejected,
		},
		{
			name: "quota",
			arrange: func(h *harness, _ string) {
				h.sandbox.FailNext(sandboxfake.MethodResume, refused(sandbox.ErrQuotaExceeded))
			},
			want: exec.ErrNoQuota,
		},
		{
			name: "image",
			arrange: func(h *harness, _ string) {
				h.sandbox.FailNext(sandboxfake.MethodResume, refused(sandbox.ErrImageUnusable))
			},
			want: exec.ErrImageUnusable,
		},
		{
			name:    "backend unreachable",
			arrange: func(h *harness, _ string) { h.sandbox.SetUnreachable(true) },
			want:    exec.ErrBackendUnavailable,
		},
		{
			name:    "bundled programs not prepared",
			arrange: func(h *harness, _ string) { h.tools.prepareErr = errors.New("links not written") },
			want:    exec.ErrPrepareFailed,
		},
		{
			name:    "not delivered",
			arrange: func(h *harness, _ string) { h.delivery.deliverErr = errors.New("not delivered in time") },
			want:    exec.ErrPrepareFailed,
		},
	}
	for _, setup := range []string{"suspended", "lost"} {
		for _, c := range cases {
			t.Run(setup+"/"+c.name, func(t *testing.T) {
				h := newHarness(t)
				ctx := h.ctx()
				r := h.request("key-1")
				dir := r.Declaration.Mounts[0].HostPath
				rec := h.create(ctx, r)
				h.clock.Advance(time.Minute)
				suspendedAt := h.clock.Now()
				if setup == "suspended" {
					h.suspendAll(ctx, rec.ID)
				} else if err := h.sandbox.LoseInstance("sbx-1"); err != nil {
					t.Fatal(err)
				}
				h.clock.Advance(time.Minute)
				c.arrange(h, dir)

				err := h.svc.Resume(ctx, exec.ByID(rec.ID))
				wantErr(t, err, c.want)
				if mr := (*exec.MountRejectedError)(nil); errors.As(err, &mr) && mr.Dir != dir {
					t.Fatalf("error = %v, want a refused mount of %s", err, dir)
				}
				if strings.Contains(err.Error(), daemonPath) {
					t.Fatalf("error %q carries the sandbox module's text", err)
				}
				got := getRecord(t, h.records, ctx, rec.ID)
				wantState(t, got, StateSuspended)
				wantTime(t, "SuspendedAt", got.SuspendedAt, suspendedAt)
			})
		}
	}

	t.Run("refused rebuild", func(t *testing.T) {
		for _, c := range []struct {
			sentinel, want error
		}{
			{sandbox.ErrQuotaExceeded, exec.ErrNoQuota},
			{sandbox.ErrImageNotAllowed, exec.ErrImageUnusable},
		} {
			h := newHarness(t)
			ctx := h.ctx()
			rec := h.create(ctx, h.request("key-1"))
			if err := h.sandbox.Destroy(ctx, "sbx-1"); err != nil {
				t.Fatal(err)
			}
			h.sandbox.FailNext(sandboxfake.MethodCreate, refused(c.sentinel))
			wantErr(t, h.svc.Resume(ctx, exec.ByID(rec.ID)), c.want)
			got := getRecord(t, h.records, ctx, rec.ID)
			if got.State != StateSuspended || got.BackendID != "sbx-1" {
				t.Fatalf("record = %+v, want suspended in sbx-1", got)
			}
		}
	})

	t.Run("context ends while waiting for the turn", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		rec := h.create(ctx, r)
		release, err := h.svc.turns.acquire(ctx, rec.ID)
		if err != nil {
			t.Fatal(err)
		}
		defer release()

		waiting, cancel := context.WithCancel(ctx)
		resumed := make(chan error, 1)
		go func() { resumed <- h.svc.Resume(waiting, exec.ByID(rec.ID)) }()
		waitFor(t, "Resume waits", func() bool { return h.turnRefs(rec.ID) == 2 })
		cancel()
		wantErr(t, <-resumed, context.Canceled)

		waiting, cancel = context.WithCancel(ctx)
		type result struct {
			id  ids.SandboxID
			err error
		}
		created := make(chan result, 1)
		go func() {
			id, createErr := h.svc.Create(waiting, r)
			created <- result{id, createErr}
		}()
		waitFor(t, "Create waits", func() bool { return h.turnRefs(rec.ID) == 2 })
		cancel()
		res := <-created
		id, err := res.id, res.err
		wantErr(t, err, context.Canceled)
		if id != rec.ID {
			t.Fatalf("id = %q, want %q with the error", id, rec.ID)
		}
	})
}
