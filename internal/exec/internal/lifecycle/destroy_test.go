package lifecycle

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

func (h *harness) wantGone(ctx context.Context, backendIDs ...string) {
	h.t.Helper()
	for _, b := range backendIDs {
		if sb, err := h.sandbox.Get(ctx, b); !errors.Is(err, sandbox.ErrSandboxNotFound) {
			h.t.Fatalf("backend sandbox %s = %+v, %v; want it gone", b, sb, err)
		}
	}
}

// forgotten returns the backend sandboxes whose delivery plan was withdrawn, in order.
func (h *harness) forgotten() []string {
	var out []string
	for _, c := range h.delivery.all() {
		if b, ok := strings.CutPrefix(c, "Forget "); ok {
			out = append(out, b)
		}
	}
	return out
}

// orphan creates in the sandbox module a backend sandbox labelled as rec's under its backend
// number seq, as an attempt that crashed before SetBackend leaves it.
func (h *harness) orphan(ctx context.Context, rec SandboxRecord, seq int) string {
	h.t.Helper()
	sb, err := h.sandbox.Create(ctx, sandbox.Declaration{IdempotencyKey: backendKey(rec.ID, seq), Image: "img", Labels: backendLabels(rec)})
	if err != nil {
		h.t.Fatalf("orphan Create: %v", err)
	}
	return sb.ID
}

// TestDestroyIdempotent checks that Destroy marks the record destroyed and ends its unfinished
// commands in one transaction before it asks the sandbox module, and that a repeated call, after a
// backend failure or not, destroys again.
func TestDestroyIdempotent(t *testing.T) {
	t.Run("record first, then the backend sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.withSigner(ctx, "key-1")
		c1, c2, done := ids.New[ids.CommandID](), ids.New[ids.CommandID](), ids.New[ids.CommandID]()
		h.records.AddCommand(ctx, done, rec.ID, true)
		for _, c := range []ids.CommandID{c1, c2} {
			if err := h.records.InsertCommand(ctx, c, rec.ID); err != nil {
				t.Fatal(err)
			}
		}
		h.clock.Advance(time.Minute)
		at := h.clock.Now()
		mark := h.trace.mark()

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("Destroy: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.Transition destroyed",
			"records.EndUnfinishedCommands",
			"sandbox.List",
			"sandbox.List",
			"sandbox.Destroy " + rec.BackendID,
			"Forget " + rec.BackendID,
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		wantState(t, got, StateDestroyed)
		wantTime(t, "DestroyedAt", got.DestroyedAt, at)
		for _, c := range h.records.Commands(ctx, rec.ID) {
			switch {
			case c.id == done && c.reason != "":
				t.Errorf("finished command %s ended again: %+v", c.id, c)
			case c.id != done && (!c.finished || c.reason != exec.EndSandboxDestroyed || !c.endedAt.Equal(at)):
				t.Errorf("command %s = %+v, want ended as sandbox-destroyed at %v", c.id, c, at)
			}
		}
		h.wantGone(ctx, rec.BackendID)

		h.clock.Advance(time.Minute)
		mark = h.trace.mark()
		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("repeated Destroy: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.EndUnfinishedCommands",
			"sandbox.List",
			"sandbox.Destroy " + rec.BackendID,
			"Forget " + rec.BackendID,
		})
		wantTime(t, "DestroyedAt", getRecord(t, h.records, ctx, rec.ID).DestroyedAt, at)
		wantErr(t, h.svc.Resume(ctx, exec.ByID(rec.ID)), exec.ErrSandboxDestroyed)
	})

	t.Run("commands are ended in the transaction that destroys the record", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		if err := h.records.InsertCommand(ctx, ids.New[ids.CommandID](), rec.ID); err != nil {
			t.Fatal(err)
		}
		h.records.FailNext("EndUnfinishedCommands", errCrash)
		mark := h.trace.mark()

		wantErr(t, h.svc.Destroy(ctx, rec.ID), errCrash)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
		for _, c := range h.trace.since(mark) {
			if strings.HasPrefix(c, "sandbox.") {
				t.Fatalf("the sandbox module was called: %q", h.trace.since(mark))
			}
		}
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
	})

	t.Run("backend failure, then the repeat", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		h.sandbox.FailNext(sandboxfake.MethodDestroy, errDown)

		wantErr(t, h.svc.Destroy(ctx, rec.ID), exec.ErrBackendUnavailable)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateDestroyed)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
		if f := h.forgotten(); len(f) != 0 {
			t.Fatalf("forgotten = %v before the backend sandbox was destroyed", f)
		}
		wantErr(t, h.svc.Suspend(ctx, exec.ByID(rec.ID)), exec.ErrSandboxDestroyed)

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("repeated Destroy: %v", err)
		}
		h.wantGone(ctx, rec.BackendID)
		if f := h.forgotten(); !slices.Equal(f, []string{rec.BackendID}) {
			t.Fatalf("forgotten = %v", f)
		}
	})

	t.Run("a backend sandbox the sandbox module no longer has", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		h.sandbox.FailNext(sandboxfake.MethodDestroy, sandbox.ErrSandboxNotFound)

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("Destroy: %v", err)
		}
		if f := h.forgotten(); !slices.Equal(f, []string{rec.BackendID}) {
			t.Fatalf("forgotten = %v", f)
		}
	})

	t.Run("a record without a backend sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := mustCreateRecord(t, h.records, ctx, newRecord("key-1"))
		mark := h.trace.mark()

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("Destroy: %v", err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.Transition destroyed",
			"records.EndUnfinishedCommands",
			"sandbox.List",
		})
	})

	t.Run("a failure to withdraw the delivery plan is only logged", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		h.delivery.forgetErr = errCrash

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("Destroy: %v", err)
		}
		h.wantGone(ctx, rec.BackendID)
	})

	t.Run("an unknown sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		wantErr(t, h.svc.Destroy(ctx, ids.New[ids.SandboxID]()), exec.ErrNoSuchSandbox)
	})
}

// TestDestroyDedicated checks that DestroyDedicated destroys the project's undestroyed dedicated
// sandbox whether or not the sandbox module still has it, so that the project's next one can be
// created, and that a project without one, or whose one is destroyed already, changes nothing.
func TestDestroyDedicated(t *testing.T) {
	dedicated := func(h *harness, ctx context.Context) (exec.CreateRequest, SandboxRecord) {
		h.t.Helper()
		r := h.request("key-1")
		r.Kind = exec.KindDedicated
		return r, h.create(ctx, r)
	}
	createNext := func(h *harness, ctx context.Context, r exec.CreateRequest, old ids.SandboxID) {
		h.t.Helper()
		r.Key = "key-2"
		if id, err := h.svc.Create(ctx, r); err != nil || id == old {
			h.t.Fatalf("Create of the next dedicated sandbox = %q, %v; want a new one", id, err)
		}
	}

	t.Run("a sandbox the sandbox module lost", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r, rec := dedicated(h, ctx)
		if err := h.sandbox.Destroy(ctx, rec.BackendID); err != nil {
			t.Fatal(err)
		}
		h.sandbox.FailNext(sandboxfake.MethodDestroy, sandbox.ErrSandboxNotFound)

		if err := h.svc.DestroyDedicated(ctx, r.Project); err != nil {
			t.Fatalf("DestroyDedicated: %v", err)
		}
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateDestroyed)
		createNext(h, ctx, r, rec.ID)
	})

	t.Run("a sandbox the sandbox module still has", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r, rec := dedicated(h, ctx)
		session := r
		session.Key, session.Kind, session.Labels = "session-key", exec.KindSession, map[string]string{"session": "s1"}
		other := h.create(ctx, session)

		if err := h.svc.DestroyDedicated(ctx, r.Project); err != nil {
			t.Fatalf("DestroyDedicated: %v", err)
		}
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateDestroyed)
		h.wantGone(ctx, rec.BackendID)
		wantState(t, getRecord(t, h.records, ctx, other.ID), StateRunning)
		createNext(h, ctx, r, rec.ID)
	})

	t.Run("a backend failure leaves the record destroyed", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r, rec := dedicated(h, ctx)
		h.sandbox.FailNext(sandboxfake.MethodDestroy, errDown)

		wantErr(t, h.svc.DestroyDedicated(ctx, r.Project), exec.ErrBackendUnavailable)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateDestroyed)
		createNext(h, ctx, r, rec.ID)
	})

	t.Run("none, or one destroyed already, changes nothing", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r, rec := dedicated(h, ctx)
		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatal(err)
		}
		at := *getRecord(t, h.records, ctx, rec.ID).DestroyedAt
		h.clock.Advance(time.Minute)
		mark, before := h.trace.mark(), h.sandboxCalls()

		for name, p := range map[string]ids.ProjectID{"destroyed": r.Project, "none": ids.New[ids.ProjectID]()} {
			if err := h.svc.DestroyDedicated(ctx, p); err != nil {
				t.Errorf("DestroyDedicated of %s = %v", name, err)
			}
		}
		wantTrace(t, h.trace.since(mark), nil)
		if n := h.sandboxCalls(); n != before {
			t.Fatalf("sandbox module calls = %d, want %d", n, before)
		}
		wantTime(t, "DestroyedAt", getRecord(t, h.records, ctx, rec.ID).DestroyedAt, at)
	})

	t.Run("another tenant's or an invalid project", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r, rec := dedicated(h, ctx)

		if err := h.svc.DestroyDedicated(h.enter("tenant-b"), r.Project); err != nil {
			t.Fatalf("DestroyDedicated in another tenant = %v", err)
		}
		wantErr(t, h.svc.DestroyDedicated(ctx, ""), exec.ErrInvalidRequest)
		wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
	})
}

// TestDestroyOrphans checks that Destroy also destroys the backend sandboxes labelled as the
// sandbox's that crashed attempts left, and no other.
func TestDestroyOrphans(t *testing.T) {
	setup := func(t *testing.T) (*harness, context.Context, SandboxRecord, string, []string) {
		t.Helper()
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		orphan := h.orphan(ctx, rec, 2)
		other := h.create(ctx, h.request("key-2"))
		foreign, err := h.sandbox.Create(ctx, sandbox.Declaration{Image: "img", Labels: map[string]string{"team": "x"}})
		if err != nil {
			t.Fatal(err)
		}
		return h, ctx, rec, orphan, []string{other.BackendID, foreign.ID}
	}

	t.Run("orphans destroyed and forgotten", func(t *testing.T) {
		h, ctx, rec, orphan, others := setup(t)

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("Destroy: %v", err)
		}
		h.wantGone(ctx, rec.BackendID, orphan)
		for _, b := range others {
			h.wantBackend(ctx, b, sandbox.StateRunning)
		}
		if f := h.forgotten(); !slices.Equal(f, []string{rec.BackendID, orphan}) {
			t.Fatalf("forgotten = %v", f)
		}
	})

	t.Run("one backend sandbox fails, the others are destroyed", func(t *testing.T) {
		h, ctx, rec, orphan, _ := setup(t)
		h.sandbox.FailNext(sandboxfake.MethodDestroy, errDown)

		wantErr(t, h.svc.Destroy(ctx, rec.ID), exec.ErrBackendUnavailable)
		h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
		h.wantGone(ctx, orphan)
		if f := h.forgotten(); !slices.Equal(f, []string{orphan}) {
			t.Fatalf("forgotten = %v", f)
		}

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("repeated Destroy: %v", err)
		}
		h.wantGone(ctx, rec.BackendID)
	})

	t.Run("listing fails, the current backend sandbox is destroyed", func(t *testing.T) {
		h, ctx, rec, orphan, _ := setup(t)
		h.sandbox.FailNext(sandboxfake.MethodList, errDown)

		wantErr(t, h.svc.Destroy(ctx, rec.ID), exec.ErrBackendUnavailable)
		h.wantGone(ctx, rec.BackendID)
		h.wantBackend(ctx, orphan, sandbox.StateRunning)

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("repeated Destroy: %v", err)
		}
		h.wantGone(ctx, orphan)
	})

	t.Run("a retired backend sandbox still in the sandbox module", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		rec := h.create(ctx, h.request("key-1"))
		old := rec.BackendID
		next := h.orphan(ctx, rec, 2)
		if err := update(t, h.records, ctx, func(tx RecordTx) error {
			return tx.SetBackend(rec.ID, next, h.clock.Now().UTC())
		}); err != nil {
			t.Fatal(err)
		}

		if err := h.svc.Destroy(ctx, rec.ID); err != nil {
			t.Fatalf("Destroy: %v", err)
		}
		h.wantGone(ctx, old, next)
	})
}
