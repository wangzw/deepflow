package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/sandbox"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/exec/internal/sandboxfake"
)

// errSpeedFailure is an error of the sandbox module that matches no exec sentinel.
var errSpeedFailure = fmt.Errorf("supervisor at %s: %w", daemonPath, sandbox.ErrSupervisorUnavailable)

// request registers a project and returns a request for a session sandbox of it with the project
// directory mounted.
func (h *harness) request(key string) exec.CreateRequest {
	h.t.Helper()
	p := ids.New[ids.ProjectID]()
	h.external.projects[p] = port.Project{Root: testProjectsRoot + "/" + string(p)}
	return exec.CreateRequest{
		Key:     ids.IdempotencyKey(key),
		Project: p,
		Kind:    exec.KindSession,
		Labels:  map[string]string{"session": "s1"},
		Declaration: exec.Declaration{
			Image:  "registry.example/dev:1",
			Mounts: []exec.Mount{{HostPath: testProjectsRoot + "/" + string(p)}},
			Env:    map[string]string{"GOFLAGS": "-mod=mod"},
		},
	}
}

// create creates the sandbox through the service and returns its record.
func (h *harness) create(ctx context.Context, r exec.CreateRequest) SandboxRecord {
	h.t.Helper()
	id, err := h.svc.Create(ctx, r)
	if err != nil {
		h.t.Fatalf("Create: %v", err)
	}
	return getRecord(h.t, h.records, ctx, id)
}

// liveBackends returns the ids of the double's undestroyed backend sandboxes.
func (h *harness) liveBackends(ctx context.Context) []string {
	h.t.Helper()
	sbs, err := h.sandbox.List(ctx, sandbox.ListQuery{})
	if err != nil {
		h.t.Fatalf("List: %v", err)
	}
	var out []string
	for _, sb := range sbs {
		out = append(out, sb.ID)
	}
	return out
}

// history returns the sandbox's backend records.
func (h *harness) history(ctx context.Context, id ids.SandboxID) []BackendRecord {
	h.t.Helper()
	var bs []BackendRecord
	if err := view(h.t, h.records, ctx, func(tx RecordTx) (err error) {
		bs, err = tx.Backends(id)
		return err
	}); err != nil {
		h.t.Fatalf("Backends: %v", err)
	}
	return bs
}

// runningSigners returns the running commands of the backend sandbox.
func (h *harness) runningSigners(ctx context.Context, backendID string) []sandbox.Command {
	h.t.Helper()
	var out []sandbox.Command
	for _, c := range h.commandsOf(ctx, backendID) {
		if c.State == sandbox.CommandRunning {
			out = append(out, c)
		}
	}
	return out
}

func wantTrace(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("calls:\n  got  %q\n  want %q", got, want)
	}
}

func wantPrepareStep(t *testing.T, err error, step exec.PrepareStep) {
	t.Helper()
	var pe *exec.PrepareError
	if !errors.As(err, &pe) || pe.Step != step {
		t.Fatalf("error = %v, want a *exec.PrepareError at step %s", err, step)
	}
}

func wantState(t *testing.T, got SandboxRecord, state RecordState) {
	t.Helper()
	if got.State != state {
		t.Fatalf("record state = %s, want %s", got.State, state)
	}
}

// TestCreateSequence checks the order of a new sandbox's creation across the ports, the sandbox
// module and the records, and what the record and the backend sandbox hold afterwards.
func TestCreateSequence(t *testing.T) {
	t.Run("project sandbox", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.prepared = port.Prepared{Calls: true}
		h.delivery.signer = port.SignerCommand{Argv: signerArgv}
		r := h.request("key-1")
		h.clock.Advance(time.Minute)
		now := h.clock.Now().UTC()
		mark := h.trace.mark()

		id, err := h.svc.Create(ctx, r)
		if err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"records.CreateSandbox",
			"CheckMounts",
			"Prepare",
			"Declare",
			"sandbox.Create " + backendKey(id, 1),
			"records.SetBackend sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 created",
			"sandbox.Run exec-signer-1",
			"records.SetSigner",
			"records.Transition running",
		})

		rec := getRecord(t, h.records, ctx, id)
		wantState(t, rec, StateRunning)
		if rec.Key != r.Key || rec.Project != r.Project || rec.Kind != r.Kind ||
			!maps.Equal(rec.Labels, r.Labels) || !reflect.DeepEqual(rec.Declaration, r.Declaration) {
			t.Fatalf("record = %+v, want the request %+v", rec, r)
		}
		if !rec.CreatedAt.Equal(now) || rec.RunningSince == nil || !rec.RunningSince.Equal(now) {
			t.Fatalf("CreatedAt = %v, RunningSince = %v, want %v", rec.CreatedAt, rec.RunningSince, now)
		}
		if rec.BackendID != "sbx-1" {
			t.Fatalf("BackendID = %q, want sbx-1", rec.BackendID)
		}
		signers := h.runningSigners(ctx, rec.BackendID)
		if len(signers) != 1 || rec.SignerCommandID != signers[0].ID {
			t.Fatalf("SignerCommandID = %q, running commands %+v", rec.SignerCommandID, signers)
		}
		if bs := h.history(ctx, id); len(bs) != 1 || bs[0].Seq != 1 || bs[0].BackendID != "sbx-1" || bs[0].RetiredAt != nil {
			t.Fatalf("backends = %+v", bs)
		}

		sb, err := h.sandbox.Get(ctx, rec.BackendID)
		if err != nil {
			t.Fatal(err)
		}
		wantMounts := []sandbox.Mount{
			{Source: "projects", SubPath: string(r.Project), Target: r.Declaration.Mounts[0].HostPath},
			{Source: "programs", Target: exec.ProgramDir, ReadOnly: true},
		}
		if sb.IdempotencyKey != backendKey(id, 1) || sb.Image != r.Declaration.Image || !sb.Calls ||
			sb.User != (sandbox.User{UID: 1000, GID: 1000}) || !slices.Equal(sb.Mounts, wantMounts) ||
			!maps.Equal(sb.Labels, backendLabels(rec)) {
			t.Fatalf("backend sandbox = %+v", sb)
		}
	})

	t.Run("service-level sandbox without a signing helper", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		mark := h.trace.mark()

		id, err := h.svc.Create(ctx, exec.CreateRequest{
			Key: "key-1", Kind: exec.KindSession, Declaration: exec.Declaration{Image: "img"},
		})
		if err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"records.CreateSandbox",
			"CheckMounts",
			"Prepare",
			"Declare",
			"sandbox.Create " + backendKey(id, 1),
			"records.SetBackend sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 created",
			"records.Transition running",
		})
		if rec := getRecord(t, h.records, ctx, id); rec.State != StateRunning || rec.SignerCommandID != "" {
			t.Fatalf("record = %+v", rec)
		}
	})

	t.Run("signing helper not started", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.signer = port.SignerCommand{Argv: signerArgv}
		h.sandbox.FailNext(sandboxfake.MethodRun, errSpeedFailure)

		rec := h.create(ctx, h.request("key-1"))
		if rec.State != StateRunning || rec.SignerCommandID != "" {
			t.Fatalf("record = %+v, want running without a signing helper", rec)
		}
	})

	t.Run("the harness sees calls inside a transaction", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		if err := update(t, h.records, ctx, func(RecordTx) error {
			return h.paths.CheckMounts(ctx, nil)
		}); err != nil {
			t.Fatal(err)
		}
		if got := h.trace.insideTx(); !slices.Equal(got, []string{"CheckMounts"}) {
			t.Fatalf("calls inside a transaction = %q", got)
		}
		h.trace.mu.Lock()
		h.trace.inTx = nil
		h.trace.mu.Unlock()
	})
}

// TestCreateIdempotent checks what a Create with a key already recorded does: the same request
// returns the same sandbox, other content and spent keys are refused, and an existing record is
// returned, resumed or settled by its state.
func TestCreateIdempotent(t *testing.T) {
	t.Run("same key and request", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		first := h.create(ctx, r)
		mark := h.trace.mark()

		id, err := h.svc.Create(ctx, r)
		if err != nil || id != first.ID {
			t.Fatalf("Create = %q, %v, want %q", id, err, first.ID)
		}
		wantTrace(t, h.trace.since(mark), []string{"Project " + string(r.Project)})
	})

	t.Run("refused before the record", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		rec := h.create(ctx, r)

		other := r
		other.Declaration.Image = "registry.example/dev:2"
		dedicated := h.request("key-2")
		dedicated.Kind = exec.KindDedicated
		h.create(ctx, dedicated)
		secondDedicated := dedicated
		secondDedicated.Key = "key-3"
		unknown := h.request("key-4")
		unknown.Project = ids.New[ids.ProjectID]()
		invalid := r
		invalid.Kind = "vm"

		cases := []struct {
			name string
			ctx  context.Context
			r    exec.CreateRequest
			want error
		}{
			{"different content", ctx, other, exec.ErrIdempotencyConflict},
			{"dedicated exists", ctx, secondDedicated, exec.ErrDedicatedExists},
			{"unknown project", ctx, unknown, exec.ErrNoSuchProject},
			{"invalid request", ctx, invalid, exec.ErrInvalidRequest},
			{"no tenant", context.Background(), r, tenant.ErrNoTenantInContext},
		}
		for _, c := range cases {
			t.Run(c.name, func(t *testing.T) {
				mark := h.trace.mark()
				id, err := h.svc.Create(c.ctx, c.r)
				wantErr(t, err, c.want)
				if id != "" {
					t.Fatalf("id = %q, want empty", id)
				}
				for _, call := range h.trace.since(mark) {
					if !strings.HasPrefix(call, "Project ") {
						t.Fatalf("calls after the refusal: %q", h.trace.since(mark))
					}
				}
			})
		}

		t.Run("destroyed key", func(t *testing.T) {
			h.transition(ctx, rec.ID, StateRunning, StateDestroyed)
			id, err := h.svc.Create(ctx, r)
			wantErr(t, err, exec.ErrSandboxDestroyed)
			if id != "" {
				t.Fatalf("id = %q, want empty", id)
			}
		})
	})

	t.Run("existing suspended record is resumed", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		rec := h.create(ctx, r)
		rec = h.suspendAll(ctx, rec.ID)
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		id, err := h.svc.Create(ctx, r)
		if err != nil || id != rec.ID {
			t.Fatalf("Create = %q, %v, want %q", id, err, rec.ID)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"sandbox.Get sbx-1",
			"CheckMounts",
			"sandbox.Resume sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 resumed",
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, id)
		if got.State != StateRunning || got.BackendID != "sbx-1" || !got.RunningSince.Equal(h.clock.Now()) {
			t.Fatalf("record = %+v", got)
		}
	})

	t.Run("existing suspending record is settled running", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		rec := h.create(ctx, r)
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		mark := h.trace.mark()

		if id, err := h.svc.Create(ctx, r); err != nil || id != rec.ID {
			t.Fatalf("Create = %q, %v, want %q", id, err, rec.ID)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"sandbox.Get sbx-1",
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		if got.State != StateRunning || !got.RunningSince.Equal(*rec.RunningSince) {
			t.Fatalf("record = %+v, want running since %v", got, rec.RunningSince)
		}
	})

	t.Run("existing suspending record is settled suspended and resumed", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		rec := h.create(ctx, r)
		h.transition(ctx, rec.ID, StateRunning, StateSuspending)
		h.clock.Advance(time.Minute)
		suspendedAt := h.clock.Now()
		if err := h.sandbox.Suspend(ctx, rec.BackendID, sandbox.SuspendOptions{}); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if id, err := h.svc.Create(ctx, r); err != nil || id != rec.ID {
			t.Fatalf("Create = %q, %v, want %q", id, err, rec.ID)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"sandbox.Get sbx-1",
			"records.Transition suspended",
			"sandbox.Get sbx-1",
			"CheckMounts",
			"sandbox.Resume sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 resumed",
			"records.Transition running",
		})
		got := getRecord(t, h.records, ctx, rec.ID)
		if got.State != StateRunning || !got.SuspendedAt.Equal(suspendedAt) || !got.RunningSince.Equal(h.clock.Now()) {
			t.Fatalf("record = %+v", got)
		}
	})
}

// TestCreateContinues checks that a Create failing at any step is continued by the repeated call
// without a second backend sandbox, including when the backend sandbox was suspended, removed or
// declared differently in between.
func TestCreateContinues(t *testing.T) {
	steps := []struct {
		name  string
		fail  func(h *harness)
		heal  func(h *harness)
		check func(t *testing.T, err error)
	}{
		{
			name:  "CheckMounts",
			fail:  func(h *harness) { h.paths.err = &exec.MountRejectedError{Dir: testProjectsRoot} },
			heal:  func(h *harness) { h.paths.err = nil },
			check: func(t *testing.T, err error) { wantErr(t, err, exec.ErrMountRejected) },
		},
		{
			name:  "Delivery.Prepare",
			fail:  func(h *harness) { h.delivery.prepareErr = errors.New("plan refused") },
			heal:  func(h *harness) { h.delivery.prepareErr = nil },
			check: func(t *testing.T, err error) { wantPrepareStep(t, err, exec.StepDelivery) },
		},
		{
			name:  "Tools.Declare",
			fail:  func(h *harness) { h.tools.declareErr = errors.New("no preparation") },
			heal:  func(h *harness) { h.tools.declareErr = nil },
			check: func(t *testing.T, err error) { wantPrepareStep(t, err, exec.StepTools) },
		},
		{
			name:  "sandbox module Create",
			fail:  func(h *harness) { h.sandbox.FailNext(sandboxfake.MethodCreate, errSpeedFailure) },
			heal:  func(*harness) {},
			check: func(t *testing.T, err error) { wantErr(t, err, errBackendFailed) },
		},
		{
			name:  "SetBackend",
			fail:  func(h *harness) { h.records.FailNext("SetBackend", errCrash) },
			heal:  func(*harness) {},
			check: func(t *testing.T, err error) { wantErr(t, err, errCrash) },
		},
		{
			name:  "Tools.Prepare",
			fail:  func(h *harness) { h.tools.prepareErr = errors.New("links not written") },
			heal:  func(h *harness) { h.tools.prepareErr = nil },
			check: func(t *testing.T, err error) { wantPrepareStep(t, err, exec.StepTools) },
		},
		{
			name:  "Delivery.Deliver",
			fail:  func(h *harness) { h.delivery.deliverErr = errors.New("not delivered in time") },
			heal:  func(h *harness) { h.delivery.deliverErr = nil },
			check: func(t *testing.T, err error) { wantPrepareStep(t, err, exec.StepDelivery) },
		},
		{
			name:  "transition to running",
			fail:  func(h *harness) { h.records.FailNext("TransitionSandbox", errCrash) },
			heal:  func(*harness) {},
			check: func(t *testing.T, err error) { wantErr(t, err, errCrash) },
		},
	}
	for _, step := range steps {
		t.Run(step.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := h.ctx()
			h.delivery.signer = port.SignerCommand{Argv: signerArgv}
			r := h.request("key-1")
			step.fail(h)

			id, err := h.svc.Create(ctx, r)
			step.check(t, err)
			if id == "" {
				t.Fatal("no id with the error")
			}
			wantState(t, getRecord(t, h.records, ctx, id), StateCreating)
			step.heal(h)

			again, err := h.svc.Create(ctx, r)
			if err != nil || again != id {
				t.Fatalf("repeated Create = %q, %v, want %q", again, err, id)
			}
			rec := getRecord(t, h.records, ctx, id)
			wantState(t, rec, StateRunning)
			if live := h.liveBackends(ctx); !slices.Equal(live, []string{rec.BackendID}) {
				t.Fatalf("backend sandboxes = %q, want [%s]", live, rec.BackendID)
			}
			if bs := h.history(ctx, id); len(bs) != 1 {
				t.Fatalf("backends = %+v, want one", bs)
			}
			if signers := h.runningSigners(ctx, rec.BackendID); len(signers) != 1 || signers[0].ID != rec.SignerCommandID {
				t.Fatalf("running commands = %+v, signer %q", signers, rec.SignerCommandID)
			}
		})
	}

	t.Run("backend sandbox suspended in between", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		h.delivery.deliverErr = errors.New("not delivered in time")
		id, _ := h.svc.Create(ctx, r)
		h.delivery.deliverErr = nil
		if err := h.sandbox.LoseInstance("sbx-1"); err != nil {
			t.Fatal(err)
		}
		mark := h.trace.mark()

		if _, err := h.svc.Create(ctx, r); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"sandbox.Get sbx-1",
			"sandbox.Resume sbx-1",
			"ToolsPrepare sbx-1",
			"Deliver sbx-1 created",
			"records.Transition running",
		})
		wantState(t, getRecord(t, h.records, ctx, id), StateRunning)
	})

	t.Run("backend sandbox gone in between", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		h.delivery.deliverErr = errors.New("not delivered in time")
		id, _ := h.svc.Create(ctx, r)
		h.delivery.deliverErr = nil
		if err := h.sandbox.Destroy(ctx, "sbx-1"); err != nil {
			t.Fatal(err)
		}
		h.clock.Advance(time.Minute)
		mark := h.trace.mark()

		if _, err := h.svc.Create(ctx, r); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"sandbox.Get sbx-1",
			"CheckMounts",
			"Prepare",
			"Declare",
			"sandbox.Create " + backendKey(id, 2),
			"records.SetBackend sbx-2",
			"Forget sbx-1",
			"ToolsPrepare sbx-2",
			"Deliver sbx-2 created",
			"records.Transition running",
		})
		bs := h.history(ctx, id)
		if len(bs) != 2 || bs[0].RetiredAt == nil || !bs[0].RetiredAt.Equal(h.clock.Now()) || bs[1].BackendID != "sbx-2" {
			t.Fatalf("backends = %+v", bs)
		}
	})

	t.Run("backend sandbox declared differently", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		h.records.FailNext("SetBackend", errCrash)
		id, _ := h.svc.Create(ctx, r)
		h.delivery.prepared = port.Prepared{Calls: true}
		mark := h.trace.mark()

		if _, err := h.svc.Create(ctx, r); err != nil {
			t.Fatal(err)
		}
		wantTrace(t, h.trace.since(mark), []string{
			"Project " + string(r.Project),
			"CheckMounts",
			"Prepare",
			"Declare",
			"sandbox.Create " + backendKey(id, 1),
			"sandbox.List",
			"sandbox.Destroy sbx-1",
			"sandbox.Create " + backendKey(id, 1),
			"records.SetBackend sbx-2",
			"ToolsPrepare sbx-2",
			"Deliver sbx-2 created",
			"records.Transition running",
		})
		if live := h.liveBackends(ctx); !slices.Equal(live, []string{"sbx-2"}) {
			t.Fatalf("backend sandboxes = %q, want [sbx-2]", live)
		}
		if sb, err := h.sandbox.Get(ctx, "sbx-2"); err != nil || !sb.Calls {
			t.Fatalf("new backend sandbox = %+v, %v", sb, err)
		}
	})
}

// TestCreateReturnsIDWithError checks that a Create failing after the sandbox is recorded returns
// its id with exec's error and leaves the record creating.
func TestCreateReturnsIDWithError(t *testing.T) {
	refused := func(sentinel error) error {
		return fmt.Errorf("docker daemon at %s: %w", daemonPath, sentinel)
	}
	cases := []struct {
		name      string
		arrange   func(h *harness, r *exec.CreateRequest)
		want      error
		noBackend bool
	}{
		{
			name: "quota",
			arrange: func(h *harness, _ *exec.CreateRequest) {
				h.sandbox.FailNext(sandboxfake.MethodCreate, refused(sandbox.ErrQuotaExceeded))
			},
			want:      exec.ErrNoQuota,
			noBackend: true,
		},
		{
			name: "capacity",
			arrange: func(h *harness, _ *exec.CreateRequest) {
				h.sandbox.FailNext(sandboxfake.MethodCreate, refused(sandbox.ErrCapacityExceeded))
			},
			want:      exec.ErrNoQuota,
			noBackend: true,
		},
		{
			name: "image not allowed",
			arrange: func(h *harness, _ *exec.CreateRequest) {
				h.sandbox.FailNext(sandboxfake.MethodCreate, refused(sandbox.ErrImageNotAllowed))
			},
			want:      exec.ErrImageUnusable,
			noBackend: true,
		},
		{
			name: "image unusable",
			arrange: func(h *harness, _ *exec.CreateRequest) {
				h.sandbox.FailNext(sandboxfake.MethodCreate, refused(sandbox.ErrImageUnusable))
			},
			want:      exec.ErrImageUnusable,
			noBackend: true,
		},
		{
			name: "mount refused by the sandbox module",
			arrange: func(h *harness, r *exec.CreateRequest) {
				h.sandbox.FailNext(sandboxfake.MethodCreate, &sandbox.MountNotAllowedError{
					Source: "projects", Target: r.Declaration.Mounts[0].HostPath, Err: refused(sandbox.ErrMountNotAllowed),
				})
			},
			want:      exec.ErrMountRejected,
			noBackend: true,
		},
		{
			name: "mount in no mount source",
			arrange: func(_ *harness, r *exec.CreateRequest) {
				r.Declaration.Mounts = []exec.Mount{{HostPath: "/elsewhere/p"}}
			},
			want:      exec.ErrMountRejected,
			noBackend: true,
		},
		{
			name:      "backend unreachable",
			arrange:   func(h *harness, _ *exec.CreateRequest) { h.sandbox.SetUnreachable(true) },
			want:      exec.ErrBackendUnavailable,
			noBackend: true,
		},
		{
			name:    "bundled programs not prepared",
			arrange: func(h *harness, _ *exec.CreateRequest) { h.tools.prepareErr = errors.New("links not written") },
			want:    exec.ErrPrepareFailed,
		},
		{
			name:    "not delivered",
			arrange: func(h *harness, _ *exec.CreateRequest) { h.delivery.deliverErr = errors.New("not delivered in time") },
			want:    exec.ErrPrepareFailed,
		},
		{
			name: "delivery backend unreachable",
			arrange: func(h *harness, _ *exec.CreateRequest) {
				h.delivery.deliverErr = fmt.Errorf("status: %w", exec.ErrBackendUnavailable)
			},
			want: exec.ErrBackendUnavailable,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t)
			ctx := h.ctx()
			r := h.request("key-1")
			c.arrange(h, &r)

			id, err := h.svc.Create(ctx, r)
			wantErr(t, err, c.want)
			if id == "" {
				t.Fatal("no id with the error")
			}
			if strings.Contains(err.Error(), daemonPath) {
				t.Fatalf("error %q carries the sandbox module's text", err)
			}
			rec := getRecord(t, h.records, ctx, id)
			wantState(t, rec, StateCreating)
			if c.noBackend && rec.BackendID != "" {
				t.Fatalf("BackendID = %q, want none", rec.BackendID)
			}
		})
	}

	t.Run("mount refusals name the directory", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		r := h.request("key-1")
		dir := r.Declaration.Mounts[0].HostPath
		h.sandbox.FailNext(sandboxfake.MethodCreate, &sandbox.MountNotAllowedError{
			Source: "projects", Target: dir, Err: refused(sandbox.ErrMountNotAllowed),
		})
		_, err := h.svc.Create(ctx, r)
		var mr *exec.MountRejectedError
		if !errors.As(err, &mr) || mr.Dir != dir {
			t.Fatalf("error = %v, want a refused mount of %s", err, dir)
		}

		r2 := h.request("key-2")
		r2.Declaration.Mounts = []exec.Mount{{HostPath: "/elsewhere/p"}}
		calls := h.sandbox.Calls(sandboxfake.MethodCreate)
		_, err = h.svc.Create(ctx, r2)
		if !errors.As(err, &mr) || mr.Dir != "/elsewhere/p" {
			t.Fatalf("error = %v, want a refused mount of /elsewhere/p", err)
		}
		if h.sandbox.Calls(sandboxfake.MethodCreate) != calls {
			t.Fatal("the sandbox module was asked to create a sandbox with a mount in no mount source")
		}
	})

	t.Run("the delivery backend error passes as it is", func(t *testing.T) {
		h := newHarness(t)
		ctx := h.ctx()
		h.delivery.deliverErr = fmt.Errorf("status: %w", exec.ErrBackendUnavailable)
		_, err := h.svc.Create(ctx, h.request("key-1"))
		if errors.Is(err, exec.ErrPrepareFailed) {
			t.Fatalf("error = %v, want no *exec.PrepareError", err)
		}
	})
}
