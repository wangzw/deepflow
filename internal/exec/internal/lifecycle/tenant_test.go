package lifecycle

import (
	"context"
	"testing"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// sandboxCalls returns how many calls the sandbox double has received, over every method.
func (h *harness) sandboxCalls() int {
	n := 0
	for _, m := range []sandboxfake.Method{
		sandboxfake.MethodCreate, sandboxfake.MethodGet, sandboxfake.MethodList, sandboxfake.MethodSuspend,
		sandboxfake.MethodResume, sandboxfake.MethodDestroy, sandboxfake.MethodRun, sandboxfake.MethodCommand,
		sandboxfake.MethodOutput, sandboxfake.MethodDiscardOutput, sandboxfake.MethodCancel,
		sandboxfake.MethodCommands, sandboxfake.MethodWriteInput, sandboxfake.MethodResize,
		sandboxfake.MethodWriteFile, sandboxfake.MethodReadFile, sandboxfake.MethodRemoveFile, sandboxfake.MethodPing,
	} {
		n += h.sandbox.Calls(m)
	}
	return n
}

// TestTenantRequired checks that every method refuses a context without a tenant before it calls
// the sandbox module or a port, and that a sandbox of one tenant is unknown to another.
func TestTenantRequired(t *testing.T) {
	h := newHarness(t)
	ctx := h.ctx()
	rec := h.create(ctx, h.request("key-1"))
	r := h.request("key-2")
	calls := func(ctx context.Context) map[string]func() error {
		return map[string]func() error{
			"Create":           func() error { _, err := h.svc.Create(ctx, r); return err },
			"Resume":           func() error { return h.svc.Resume(ctx, exec.ByID(rec.ID)) },
			"Suspend":          func() error { return h.svc.Suspend(ctx, exec.ByID(rec.ID)) },
			"Destroy":          func() error { return h.svc.Destroy(ctx, rec.ID) },
			"DestroyDedicated": func() error { return h.svc.DestroyDedicated(ctx, rec.Project) },
			"List":             func() error { _, err := h.svc.List(ctx, exec.ListQuery{}); return err },
			"EnsureRunning":    func() error { return h.svc.EnsureRunning(ctx, rec.ID) },
			"Observe":          func() error { return h.svc.Observe(ctx, rec.ID) },
		}
	}

	mark, before := h.trace.mark(), h.sandboxCalls()
	for name, call := range calls(context.Background()) {
		t.Run("no tenant/"+name, func(t *testing.T) {
			wantErr(t, call(), tenant.ErrNoTenantInContext)
		})
	}
	wantTrace(t, h.trace.since(mark), nil)
	if n := h.sandboxCalls(); n != before {
		t.Fatalf("sandbox module calls = %d, want %d", n, before)
	}

	other := h.enter("tenant-b")
	for name, call := range calls(other) {
		if name == "Create" || name == "List" || name == "DestroyDedicated" {
			continue
		}
		t.Run("another tenant/"+name, func(t *testing.T) {
			wantErr(t, call(), exec.ErrNoSuchSandbox)
		})
	}
	wantState(t, getRecord(t, h.records, ctx, rec.ID), StateRunning)
	h.wantBackend(ctx, rec.BackendID, sandbox.StateRunning)
}
