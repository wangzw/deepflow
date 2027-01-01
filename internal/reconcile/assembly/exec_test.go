package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/exectest"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// execRig is a sandbox source over an exectest.Fake whose clock reads now.
type execRig struct {
	t    *testing.T
	ctx  context.Context
	now  time.Time
	fake *exectest.Fake
	src  *sandboxSource
}

func newExecRig(t *testing.T) *execRig {
	t.Helper()
	r := &execRig{t: t, ctx: tenanttest.Enter(t, context.Background(), "tenant-a"), now: at(0)}
	r.fake = exectest.New(exectest.WithClock(func() time.Time { return r.now }))
	r.fake.AddProject(projA)
	r.src = newSandboxSource(r.fake.Sandboxes())
	return r
}

// create records a running session sandbox of project p with labels and
// returns its id and the sandbox module's id.
func (r *execRig) create(key string, p ids.ProjectID, labels map[string]string) (ids.SandboxID, string) {
	r.t.Helper()
	id, err := r.fake.Sandboxes().Create(r.ctx, exec.CreateRequest{
		Key: ids.IdempotencyKey(key), Project: p, Kind: exec.KindSession, Labels: labels,
		Declaration: exec.Declaration{Image: "deepflow/session"},
	})
	if err != nil {
		r.t.Fatalf("Create: %v", err)
	}
	rec, _ := r.fake.SandboxRecord(id)
	return id, rec.BackendID
}

// listedOnly is exec's Sandboxes whose List returns listed.
type listedOnly struct {
	exec.Sandboxes
	listed []exec.ListedSandbox
}

func (l listedOnly) List(context.Context, exec.ListQuery) ([]exec.ListedSandbox, error) {
	return l.listed, nil
}

// TestSandboxList checks that the sandbox source lists every sandbox of the
// backend with what exec's records say: a recorded sandbox under exec's id,
// one no record names under the sandbox module's id, each with the module's
// id as its label and a destroyed one with its time; that an unreachable
// backend is reported as such and any other error unchanged; and that a
// listing it cannot convert fails naming the sandbox.
func TestSandboxList(t *testing.T) {
	t.Run("valid, destroyed, none", func(t *testing.T) {
		r := newExecRig(t)
		valid, validBackend := r.create("sandbox-1", projA, map[string]string{"session": string(sess1)})
		gone, goneBackend := r.create("sandbox-2", "", nil)
		r.now = at(3)
		r.fake.SetBackendUnreachable(true)
		if err := r.fake.Sandboxes().Destroy(r.ctx, gone); !errors.Is(err, exec.ErrBackendUnavailable) {
			t.Fatalf("Destroy while unreachable: %v", err)
		}
		r.fake.SetBackendUnreachable(false)
		r.fake.SeedBackendSandbox(exec.ListedSandbox{BackendID: "orphan-1", State: exec.SandboxRunning, CreatedAt: at(1)})

		got, err := r.src.List(r.ctx)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		want := []reconcile.SandboxFact{
			{ID: valid, Label: validBackend, State: reconcile.SandboxRecordValid},
			{ID: gone, Label: goneBackend, State: reconcile.SandboxRecordDestroyed, DestroyedAt: ptr(at(3))},
			{ID: "orphan-1", Label: "orphan-1", State: reconcile.SandboxRecordNone},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("List =\n%+v\nwant\n%+v", got, want)
		}
	})

	t.Run("unreachable", func(t *testing.T) {
		r := newExecRig(t)
		r.create("sandbox-1", projA, nil)
		r.fake.SetBackendUnreachable(true)
		if _, err := r.src.List(r.ctx); !errors.Is(err, reconcile.ErrSandboxBackendUnreachable) {
			t.Errorf("List: %v, want %v", err, reconcile.ErrSandboxBackendUnreachable)
		}
		r.fake.SetBackendUnreachable(false)
		r.fake.FailNext(exectest.MethodListSandboxes, fmt.Errorf("probe: %w", exec.ErrBackendUnavailable))
		if _, err := r.src.List(r.ctx); !errors.Is(err, reconcile.ErrSandboxBackendUnreachable) {
			t.Errorf("List after a wrapped failure: %v, want %v", err, reconcile.ErrSandboxBackendUnreachable)
		}
	})

	t.Run("other error unchanged", func(t *testing.T) {
		r := newExecRig(t)
		boom := errors.New("exec failed")
		r.fake.FailNext(exectest.MethodListSandboxes, boom)
		_, err := r.src.List(r.ctx)
		if !errors.Is(err, boom) || errors.Is(err, reconcile.ErrSandboxBackendUnreachable) {
			t.Errorf("List: %v, want %v unchanged", err, boom)
		}
	})

	t.Run("listings refused", func(t *testing.T) {
		cases := []struct {
			name   string
			listed exec.ListedSandbox
			names  string
		}{
			{
				name:   "unknown record status",
				listed: exec.ListedSandbox{Record: "lost", ID: "sandbox-x", BackendID: "backend-x"},
				names:  "backend-x",
			},
			{
				name:   "destroyed without a time",
				listed: exec.ListedSandbox{Record: exec.RecordDestroyed, ID: "sandbox-y", BackendID: "backend-y"},
				names:  "sandbox-y",
			},
			{
				name:   "destroyed at the zero time",
				listed: exec.ListedSandbox{Record: exec.RecordDestroyed, ID: "sandbox-z", BackendID: "backend-z", DestroyedAt: &time.Time{}},
				names:  "sandbox-z",
			},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				src := newSandboxSource(listedOnly{listed: []exec.ListedSandbox{c.listed}})
				_, err := src.List(context.Background())
				if err == nil || !strings.Contains(err.Error(), c.names) {
					t.Errorf("List: %v, want an error naming %s", err, c.names)
				}
			})
		}
	})
}

// TestSandboxDestroy checks that the sandbox source destroys the sandbox
// through exec, that a sandbox already gone is success, and that exec's
// errors come back unchanged.
func TestSandboxDestroy(t *testing.T) {
	r := newExecRig(t)
	id, _ := r.create("sandbox-1", projA, nil)
	if err := r.src.Destroy(r.ctx, id); err != nil {
		t.Fatalf("Destroy: %v", err)
	}
	if rec, _ := r.fake.SandboxRecord(id); rec.State != exec.SandboxDestroyed {
		t.Errorf("record state %q after Destroy, want %q", rec.State, exec.SandboxDestroyed)
	}
	if err := r.src.Destroy(r.ctx, id); err != nil {
		t.Errorf("Destroy of a sandbox already gone: %v", err)
	}

	boom := errors.New("exec failed")
	r.fake.FailNext(exectest.MethodDestroy, boom)
	if err := r.src.Destroy(r.ctx, id); !errors.Is(err, boom) {
		t.Errorf("Destroy: %v, want %v", err, boom)
	}

	other, _ := r.create("sandbox-2", projA, nil)
	r.fake.SetBackendUnreachable(true)
	if err := r.src.Destroy(r.ctx, other); !errors.Is(err, exec.ErrBackendUnavailable) {
		t.Errorf("Destroy while unreachable: %v, want %v unchanged", err, exec.ErrBackendUnavailable)
	}
}
