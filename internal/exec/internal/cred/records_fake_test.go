package cred

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var _ Records = (*recordsFake)(nil)

// recordsMethod names a method of Records for failNext.
type recordsMethod string

const (
	methodPlan        recordsMethod = "Plan"
	methodSetPlan     recordsMethod = "SetPlan"
	methodInsertFetch recordsMethod = "InsertFetch"
)

// errDestroyedSandbox stands for the store's *StateError on a destroyed
// sandbox: it matches no exec sentinel.
var errDestroyedSandbox = errors.New("records fake: sandbox is destroyed")

type fakeSandbox struct {
	plan      []byte
	destroyed bool
}

// recordsFake is an in-memory Records that follows the rules of the landed
// store for Plan, SetPlan and InsertFetch: per tenant, exec.ErrNoSuchSandbox
// and exec.ErrNoSuchCommand for unknown records, an error for SetPlan on a
// destroyed sandbox, fetch records kept in order per command.
type recordsFake struct {
	mu        sync.Mutex
	sandboxes map[tenant.ID]map[ids.SandboxID]*fakeSandbox
	commands  map[tenant.ID]map[ids.CommandID]bool
	fetches   map[tenant.ID]map[ids.CommandID][]Fetch
	failures  map[recordsMethod][]error
}

func newRecordsFake() *recordsFake {
	return &recordsFake{
		sandboxes: make(map[tenant.ID]map[ids.SandboxID]*fakeSandbox),
		commands:  make(map[tenant.ID]map[ids.CommandID]bool),
		fetches:   make(map[tenant.ID]map[ids.CommandID][]Fetch),
		failures:  make(map[recordsMethod][]error),
	}
}

// addSandbox seeds a live sandbox without a plan.
func (r *recordsFake) addSandbox(t tenant.ID, id ids.SandboxID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sandboxes[t] == nil {
		r.sandboxes[t] = make(map[ids.SandboxID]*fakeSandbox)
	}
	r.sandboxes[t][id] = &fakeSandbox{}
}

// addCommand seeds a command.
func (r *recordsFake) addCommand(t tenant.ID, id ids.CommandID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.commands[t] == nil {
		r.commands[t] = make(map[ids.CommandID]bool)
	}
	r.commands[t][id] = true
}

// destroySandbox marks a seeded sandbox destroyed.
func (r *recordsFake) destroySandbox(t tenant.ID, id ids.SandboxID) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sandboxes[t][id].destroyed = true
}

// failNext makes the next call of m answer err before it changes anything.
func (r *recordsFake) failNext(m recordsMethod, err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures[m] = append(r.failures[m], err)
}

// storedPlan returns the plan stored for a sandbox.
func (r *recordsFake) storedPlan(t tenant.ID, id ids.SandboxID) []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return bytes.Clone(r.sandboxes[t][id].plan)
}

// storedFetches returns the fetch records of a command in insertion order.
func (r *recordsFake) storedFetches(t tenant.ID, id ids.CommandID) []Fetch {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.fetches[t][id])
}

// enter returns the tenant of ctx and the failure queued for m, if any.
// The caller holds no lock.
func (r *recordsFake) enter(ctx context.Context, m recordsMethod) (tenant.ID, error) {
	t, ok := tenant.FromContext(ctx)
	if !ok {
		return "", tenant.ErrNoTenantInContext
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if q := r.failures[m]; len(q) > 0 {
		r.failures[m] = q[1:]
		return "", q[0]
	}
	return t, nil
}

func (r *recordsFake) Plan(ctx context.Context, sandbox ids.SandboxID) ([]byte, error) {
	t, err := r.enter(ctx, methodPlan)
	if err != nil {
		return nil, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sandboxes[t][sandbox]
	if !ok {
		return nil, exec.ErrNoSuchSandbox
	}
	return bytes.Clone(s.plan), nil
}

func (r *recordsFake) SetPlan(ctx context.Context, sandbox ids.SandboxID, plan []byte) error {
	t, err := r.enter(ctx, methodSetPlan)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	s, ok := r.sandboxes[t][sandbox]
	if !ok {
		return exec.ErrNoSuchSandbox
	}
	if s.destroyed {
		return errDestroyedSandbox
	}
	s.plan = bytes.Clone(plan)
	return nil
}

func (r *recordsFake) InsertFetch(ctx context.Context, f Fetch) error {
	t, err := r.enter(ctx, methodInsertFetch)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.commands[t][f.Command] {
		return exec.ErrNoSuchCommand
	}
	f.Names = slices.Clone(f.Names)
	f.Missing = slices.Clone(f.Missing)
	if r.fetches[t] == nil {
		r.fetches[t] = make(map[ids.CommandID][]Fetch)
	}
	r.fetches[t][f.Command] = append(r.fetches[t][f.Command], f)
	return nil
}

func TestRecordsFake(t *testing.T) {
	ctxA := tenanttest.Enter(t, context.Background(), tenantA)
	ctxB := tenanttest.Enter(t, context.Background(), tenantB)
	r := newRecordsFake()
	r.addSandbox(tenantA, "sb1")
	r.addCommand(tenantA, "cmd1")
	r.addCommand(tenantA, "cmd2")

	t.Run("no tenant", func(t *testing.T) {
		ctx := context.Background()
		if _, err := r.Plan(ctx, "sb1"); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("Plan: %v, want ErrNoTenantInContext", err)
		}
		if err := r.SetPlan(ctx, "sb1", []byte("x")); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("SetPlan: %v, want ErrNoTenantInContext", err)
		}
		if err := r.InsertFetch(ctx, Fetch{Command: "cmd1"}); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("InsertFetch: %v, want ErrNoTenantInContext", err)
		}
	})

	t.Run("plan round trip", func(t *testing.T) {
		if p, err := r.Plan(ctxA, "sb1"); err != nil || len(p) != 0 {
			t.Fatalf("Plan before SetPlan = %q, %v; want empty, nil", p, err)
		}
		in := []byte(`{"version":1}`)
		if err := r.SetPlan(ctxA, "sb1", in); err != nil {
			t.Fatalf("SetPlan: %v", err)
		}
		in[0] = 'X'
		p, err := r.Plan(ctxA, "sb1")
		if err != nil || string(p) != `{"version":1}` {
			t.Fatalf("Plan = %q, %v; want the stored copy", p, err)
		}
		p[0] = 'Y'
		if got := r.storedPlan(tenantA, "sb1"); string(got) != `{"version":1}` {
			t.Errorf("stored plan changed through the returned slice: %q", got)
		}
		if err := r.SetPlan(ctxA, "sb1", []byte(`{"version":2}`)); err != nil {
			t.Fatalf("SetPlan again: %v", err)
		}
		if got := r.storedPlan(tenantA, "sb1"); string(got) != `{"version":2}` {
			t.Errorf("stored plan = %q, want the latest", got)
		}
	})

	t.Run("unknown sandbox", func(t *testing.T) {
		if _, err := r.Plan(ctxA, "nope"); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("Plan: %v, want ErrNoSuchSandbox", err)
		}
		if err := r.SetPlan(ctxA, "nope", []byte("x")); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("SetPlan: %v, want ErrNoSuchSandbox", err)
		}
	})

	t.Run("tenants are apart", func(t *testing.T) {
		if _, err := r.Plan(ctxB, "sb1"); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("Plan in another tenant: %v, want ErrNoSuchSandbox", err)
		}
		if err := r.SetPlan(ctxB, "sb1", []byte("x")); !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("SetPlan in another tenant: %v, want ErrNoSuchSandbox", err)
		}
		if err := r.InsertFetch(ctxB, Fetch{Command: "cmd1"}); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Errorf("InsertFetch in another tenant: %v, want ErrNoSuchCommand", err)
		}
	})

	t.Run("destroyed sandbox", func(t *testing.T) {
		r.addSandbox(tenantA, "sb2")
		if err := r.SetPlan(ctxA, "sb2", []byte("old")); err != nil {
			t.Fatal(err)
		}
		r.destroySandbox(tenantA, "sb2")
		err := r.SetPlan(ctxA, "sb2", []byte("new"))
		if err == nil || errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Fatalf("SetPlan on a destroyed sandbox: %v, want an error that is not ErrNoSuchSandbox", err)
		}
		if got := r.storedPlan(tenantA, "sb2"); string(got) != "old" {
			t.Errorf("plan = %q after the refused SetPlan, want old", got)
		}
		if p, err := r.Plan(ctxA, "sb2"); err != nil || string(p) != "old" {
			t.Errorf("Plan of a destroyed sandbox = %q, %v; want old, nil", p, err)
		}
	})

	t.Run("fetches", func(t *testing.T) {
		if err := r.InsertFetch(ctxA, Fetch{Command: "nope"}); !errors.Is(err, exec.ErrNoSuchCommand) {
			t.Fatalf("InsertFetch unknown command: %v, want ErrNoSuchCommand", err)
		}
		at := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
		names := []string{"A", "B"}
		first := Fetch{Command: "cmd1", Origin: "o1", At: at, Names: names, OK: true}
		second := Fetch{
			Command: "cmd1", Origin: "o2", At: at.Add(time.Second), Names: []string{"A"},
			Missing: []exec.MissingCredential{{Name: "A", Reason: exec.MissingUnavailable}},
		}
		if err := r.InsertFetch(ctxA, first); err != nil {
			t.Fatal(err)
		}
		if err := r.InsertFetch(ctxA, second); err != nil {
			t.Fatal(err)
		}
		if err := r.InsertFetch(ctxA, Fetch{Command: "cmd2", Origin: "o3", OK: true}); err != nil {
			t.Fatal(err)
		}
		names[0] = "Z"
		got := r.storedFetches(tenantA, "cmd1")
		if len(got) != 2 || got[0].Origin != "o1" || got[1].Origin != "o2" {
			t.Fatalf("cmd1 fetches = %+v, want o1 then o2", got)
		}
		if !slices.Equal(got[0].Names, []string{"A", "B"}) || !got[0].OK {
			t.Errorf("first record = %+v, want the names copied at insert", got[0])
		}
		if len(got[1].Missing) != 1 || got[1].Missing[0].Name != "A" || got[1].OK {
			t.Errorf("second record = %+v", got[1])
		}
		if n := len(r.storedFetches(tenantA, "cmd2")); n != 1 {
			t.Errorf("cmd2 has %d records, want 1", n)
		}
	})

	t.Run("failNext", func(t *testing.T) {
		boom := errors.New("boom")
		r.failNext(methodSetPlan, boom)
		if err := r.SetPlan(ctxA, "sb1", []byte(`{"version":3}`)); !errors.Is(err, boom) {
			t.Fatalf("SetPlan: %v, want boom", err)
		}
		if got := r.storedPlan(tenantA, "sb1"); string(got) != `{"version":2}` {
			t.Errorf("plan = %q after a failed call, want unchanged", got)
		}
		if err := r.SetPlan(ctxA, "sb1", []byte(`{"version":3}`)); err != nil {
			t.Errorf("the failure was not consumed: %v", err)
		}
		r.failNext(methodPlan, boom)
		if _, err := r.Plan(ctxA, "sb1"); !errors.Is(err, boom) {
			t.Errorf("Plan: %v, want boom", err)
		}
		before := len(r.storedFetches(tenantA, "cmd1"))
		r.failNext(methodInsertFetch, boom)
		if err := r.InsertFetch(ctxA, Fetch{Command: "cmd1"}); !errors.Is(err, boom) {
			t.Errorf("InsertFetch: %v, want boom", err)
		}
		if n := len(r.storedFetches(tenantA, "cmd1")); n != before {
			t.Errorf("a failed InsertFetch stored a record")
		}
	})
}
