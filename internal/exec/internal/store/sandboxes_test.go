package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var sandboxEpoch = time.Date(2027, 1, 1, 8, 0, 0, 0, time.FixedZone("UTC+8", 8*3600))

func newTestSandbox(key ids.IdempotencyKey, project ids.ProjectID, kind exec.SandboxKind) Sandbox {
	return Sandbox{
		ID:        ids.New[ids.SandboxID](),
		Key:       key,
		Project:   project,
		Kind:      kind,
		Labels:    map[string]string{"a": "b"},
		CreatedAt: sandboxEpoch,
		Declaration: exec.Declaration{
			Image:  "image:1",
			Mounts: []exec.Mount{{HostPath: "/work", ReadOnly: true}},
			Env:    map[string]string{"K": "V"},
		},
	}
}

func mustCreateSandbox(t *testing.T, ctx context.Context, tx *gorm.DB, s Sandbox) Sandbox {
	t.Helper()
	got, created, err := CreateSandbox(ctx, tx, s)
	if err != nil || !created {
		t.Fatalf("CreateSandbox(%q) = created %v, error %v", s.Key, created, err)
	}
	return got
}

func wantStateError(t *testing.T, err error, record string, state SandboxState) {
	t.Helper()
	var se *StateError
	if !errors.As(err, &se) || !errors.Is(err, ErrStateConflict) {
		t.Fatalf("error %v, want a *StateError", err)
	}
	if se.Record != record || se.State != string(state) {
		t.Fatalf("StateError{%s, %s}, want {%s, %s}", se.Record, se.State, record, state)
	}
}

func TestSandboxInsertOrGetByKey(t *testing.T) {
	tn := openTenants(t)
	s := newTestSandbox("key-1", ids.New[ids.ProjectID](), exec.KindSession)
	first := mustCreateSandbox(t, tn.first, tn.db, s)
	if first.State != SandboxCreating || first.ID != s.ID {
		t.Fatalf("new record %+v, want creating with the caller's id", first)
	}

	again := s
	again.ID = ids.New[ids.SandboxID]()
	again.Labels = map[string]string{"a": "b"}
	for _, state := range []SandboxState{SandboxCreating, SandboxRunning, SandboxSuspended} {
		switch state {
		case SandboxRunning:
			if err := TransitionSandbox(tn.first, tn.db, s.ID, []SandboxState{SandboxCreating}, SandboxRunning, sandboxEpoch); err != nil {
				t.Fatal(err)
			}
		case SandboxSuspended:
			if err := TransitionSandbox(tn.first, tn.db, s.ID, []SandboxState{SandboxRunning}, SandboxSuspended, sandboxEpoch); err != nil {
				t.Fatal(err)
			}
		}
		got, created, err := CreateSandbox(tn.first, tn.db, again)
		if err != nil || created || got.ID != s.ID || got.State != state {
			t.Fatalf("repeat in %s = %+v, created %v, error %v; want the first record", state, got, created, err)
		}
	}

	empty := newTestSandbox("key-2", "", exec.KindSession)
	empty.Labels, empty.Declaration.Mounts, empty.Declaration.Env = nil, nil, nil
	mustCreateSandbox(t, tn.first, tn.db, empty)
	empty.Labels, empty.Declaration.Mounts, empty.Declaration.Env = map[string]string{}, []exec.Mount{}, map[string]string{}
	if _, created, err := CreateSandbox(tn.first, tn.db, empty); err != nil || created {
		t.Fatalf("nil against empty: created %v, error %v, want the first record", created, err)
	}
}

func TestSandboxKeyConflict(t *testing.T) {
	tn := openTenants(t)
	s := newTestSandbox("key", ids.New[ids.ProjectID](), exec.KindSession)
	mustCreateSandbox(t, tn.first, tn.db, s)

	changes := map[string]func(*Sandbox){
		"project": func(s *Sandbox) { s.Project = ids.New[ids.ProjectID]() },
		"kind":    func(s *Sandbox) { s.Kind = exec.KindDedicated },
		"labels":  func(s *Sandbox) { s.Labels = map[string]string{"a": "c"} },
		"image":   func(s *Sandbox) { s.Declaration.Image = "image:2" },
		"mount":   func(s *Sandbox) { s.Declaration.Mounts = []exec.Mount{{HostPath: "/work"}} },
		"env":     func(s *Sandbox) { s.Declaration.Env = map[string]string{"K": "W"} },
	}
	for name, change := range changes {
		other := s
		other.ID = ids.New[ids.SandboxID]()
		change(&other)
		if _, _, err := CreateSandbox(tn.first, tn.db, other); !errors.Is(err, exec.ErrIdempotencyConflict) {
			t.Errorf("%s differs: error %v, want exec.ErrIdempotencyConflict", name, err)
		}
	}
}

func TestSandboxDestroyedKeyRefused(t *testing.T) {
	tn := openTenants(t)
	s := newTestSandbox("key", "", exec.KindSession)
	mustCreateSandbox(t, tn.first, tn.db, s)
	if err := TransitionSandbox(tn.first, tn.db, s.ID, []SandboxState{SandboxCreating}, SandboxDestroyed, sandboxEpoch); err != nil {
		t.Fatal(err)
	}
	if _, _, err := CreateSandbox(tn.first, tn.db, s); !errors.Is(err, exec.ErrSandboxDestroyed) {
		t.Fatalf("error %v, want exec.ErrSandboxDestroyed", err)
	}
	other := s
	other.Labels = nil
	if _, _, err := CreateSandbox(tn.first, tn.db, other); !errors.Is(err, exec.ErrSandboxDestroyed) {
		t.Fatalf("different content: error %v, want exec.ErrSandboxDestroyed", err)
	}
}

func TestDedicatedSandboxUnique(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	first := mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("k1", project, exec.KindDedicated))

	if _, _, err := CreateSandbox(tn.first, tn.db, newTestSandbox("k2", project, exec.KindDedicated)); !errors.Is(err, exec.ErrDedicatedExists) {
		t.Fatalf("second dedicated: error %v, want exec.ErrDedicatedExists", err)
	}
	got, err := DedicatedSandbox(tn.first, tn.db, project)
	if err != nil || got.ID != first.ID {
		t.Fatalf("DedicatedSandbox = %+v, %v; want the first", got, err)
	}
	mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("s1", project, exec.KindSession))
	mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("s2", project, exec.KindSession))

	if err := TransitionSandbox(tn.first, tn.db, first.ID, []SandboxState{SandboxCreating}, SandboxDestroyed, sandboxEpoch); err != nil {
		t.Fatal(err)
	}
	if _, err := DedicatedSandbox(tn.first, tn.db, project); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Fatalf("after destroy: error %v, want exec.ErrNoSuchSandbox", err)
	}
	mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("k3", project, exec.KindDedicated))

	raced := ids.New[ids.ProjectID]()
	const rounds = 8
	for round := range rounds {
		project := raced
		if round > 0 {
			project = ids.New[ids.ProjectID]()
		}
		errs := make([]error, 2)
		created := make([]bool, 2)
		var wg sync.WaitGroup
		for i := range errs {
			wg.Add(1)
			go func() {
				defer wg.Done()
				s := newTestSandbox(ids.IdempotencyKey("race-"+string(rune('a'+i))+string(project)), project, exec.KindDedicated)
				errs[i] = db.Transact(tn.first, tn.db, func(ctx context.Context, tx *gorm.DB) error {
					var err error
					_, created[i], err = CreateSandbox(ctx, tx, s)
					return err
				})
			}()
		}
		wg.Wait()
		wins, refused := 0, 0
		for i := range errs {
			switch {
			case errs[i] == nil && created[i]:
				wins++
			case errors.Is(errs[i], exec.ErrDedicatedExists):
				refused++
			default:
				t.Errorf("round %d goroutine %d: created %v, error %v", round, i, created[i], errs[i])
			}
		}
		if wins != 1 || refused != 1 {
			t.Fatalf("round %d: %d winners and %d refused, want one each", round, wins, refused)
		}
	}
}

// TestSandboxReusedID checks that a new sandbox under an id another sandbox
// holds is refused as an invalid request, for a dedicated sandbox too, and not
// as a second dedicated sandbox of the project.
func TestSandboxReusedID(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	taken := mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("session", project, exec.KindSession))

	for _, kind := range []exec.SandboxKind{exec.KindDedicated, exec.KindSession} {
		s := newTestSandbox(ids.IdempotencyKey("reused-"+string(kind)), project, kind)
		s.ID = taken.ID
		_, _, err := CreateSandbox(tn.first, tn.db, s)
		if !errors.Is(err, exec.ErrInvalidRequest) || errors.Is(err, exec.ErrDedicatedExists) {
			t.Errorf("%s sandbox under a taken id: error %v, want exec.ErrInvalidRequest", kind, err)
		}
	}
	if _, err := DedicatedSandbox(tn.first, tn.db, project); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("DedicatedSandbox after the refusals: error %v, want exec.ErrNoSuchSandbox", err)
	}
	mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("dedicated", project, exec.KindDedicated))
}

func TestSandboxBackendHistory(t *testing.T) {
	tn := openTenants(t)
	s := mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("key", "", exec.KindSession))
	t1, t2 := sandboxEpoch.Add(time.Minute), sandboxEpoch.Add(2*time.Minute)

	if err := SetBackend(tn.first, tn.db, s.ID, "b-1", t1); err != nil {
		t.Fatal(err)
	}
	if err := SetBackend(tn.first, tn.db, s.ID, "b-1", t2); err != nil {
		t.Fatal(err)
	}
	history, err := Backends(tn.first, tn.db, s.ID)
	if err != nil || len(history) != 1 || history[0].RetiredAt != nil {
		t.Fatalf("after repeating the id: %+v, %v; want one current id", history, err)
	}
	if err = SetBackend(tn.first, tn.db, s.ID, "b-2", t2); err != nil {
		t.Fatal(err)
	}
	history, err = Backends(tn.first, tn.db, s.ID)
	if err != nil || len(history) != 2 {
		t.Fatalf("history %+v, %v; want two ids", history, err)
	}
	if history[0].BackendID != "b-1" || history[0].Seq >= history[1].Seq ||
		history[0].RetiredAt == nil || !history[0].RetiredAt.Equal(t2) || !history[0].CreatedAt.Equal(t1) {
		t.Errorf("first entry %+v, want b-1 created at t1 and retired at t2", history[0])
	}
	if history[1].BackendID != "b-2" || history[1].RetiredAt != nil || !history[1].CreatedAt.Equal(t2) {
		t.Errorf("second entry %+v, want current b-2 created at t2", history[1])
	}
	got, err := GetSandbox(tn.first, tn.db, s.ID)
	if err != nil || got.BackendID != "b-2" {
		t.Fatalf("GetSandbox = %+v, %v; want current backend id b-2", got, err)
	}
	for _, backend := range []string{"b-1", "b-2"} {
		found, err := SandboxByBackend(tn.first, tn.db, backend)
		if err != nil || found.ID != s.ID {
			t.Errorf("SandboxByBackend(%s) = %+v, %v; want the sandbox", backend, found, err)
		}
	}
	if _, err := SandboxByBackend(tn.first, tn.db, "none"); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("unknown backend id: error %v, want exec.ErrNoSuchSandbox", err)
	}
	if err := SetBackend(tn.first, tn.db, s.ID, "", t2); !errors.Is(err, exec.ErrInvalidRequest) {
		t.Errorf("empty backend id: error %v, want exec.ErrInvalidRequest", err)
	}
}

func TestSandboxConditionalTransition(t *testing.T) {
	tn := openTenants(t)
	ctx, db := tn.first, tn.db
	s := mustCreateSandbox(t, ctx, db, newTestSandbox("key", "", exec.KindSession))
	at := func(n int) time.Time { return sandboxEpoch.Add(time.Duration(n) * time.Minute) }
	transition := func(from []SandboxState, to SandboxState, when time.Time) error {
		return TransitionSandbox(ctx, db, s.ID, from, to, when)
	}
	current := func() Sandbox {
		t.Helper()
		got, err := GetSandbox(ctx, db, s.ID)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}

	wantStateError(t, transition([]SandboxState{SandboxRunning}, SandboxSuspended, at(1)), "sandbox", SandboxCreating)
	if got := current(); got.State != SandboxCreating || got.SuspendedAt != nil {
		t.Fatalf("refused change altered the record: %+v", got)
	}

	if err := transition([]SandboxState{SandboxCreating, SandboxSuspended}, SandboxRunning, at(1)); err != nil {
		t.Fatal(err)
	}
	if got := current(); got.State != SandboxRunning || got.RunningSince == nil || !got.RunningSince.Equal(at(1)) {
		t.Fatalf("running from creating: %+v, want RunningSince at(1)", got)
	}
	if err := transition([]SandboxState{SandboxRunning}, SandboxSuspending, at(2)); err != nil {
		t.Fatal(err)
	}
	if err := transition([]SandboxState{SandboxSuspending}, SandboxRunning, at(3)); err != nil {
		t.Fatal(err)
	}
	if got := current(); got.State != SandboxRunning || !got.RunningSince.Equal(at(1)) {
		t.Fatalf("running from suspending: %+v, want RunningSince kept at at(1)", got)
	}
	if err := transition([]SandboxState{SandboxRunning}, SandboxSuspending, at(4)); err != nil {
		t.Fatal(err)
	}
	if err := transition([]SandboxState{SandboxSuspending}, SandboxSuspended, at(5)); err != nil {
		t.Fatal(err)
	}
	if got := current(); got.State != SandboxSuspended || got.SuspendedAt == nil || !got.SuspendedAt.Equal(at(5)) {
		t.Fatalf("suspended: %+v, want SuspendedAt at(5)", got)
	}
	if err := transition([]SandboxState{SandboxSuspended}, SandboxRunning, at(6)); err != nil {
		t.Fatal(err)
	}
	if got := current(); !got.RunningSince.Equal(at(6)) {
		t.Fatalf("running from suspended: %+v, want RunningSince at(6)", got)
	}
	if err := transition([]SandboxState{SandboxRunning}, SandboxDestroyed, at(7)); err != nil {
		t.Fatal(err)
	}
	if got := current(); got.State != SandboxDestroyed || got.DestroyedAt == nil || !got.DestroyedAt.Equal(at(7)) {
		t.Fatalf("destroyed: %+v, want DestroyedAt at(7)", got)
	}

	every := []SandboxState{SandboxCreating, SandboxRunning, SandboxSuspending, SandboxSuspended, SandboxDestroyed}
	wantStateError(t, transition(every, SandboxRunning, at(8)), "sandbox", SandboxDestroyed)
	wantStateError(t, SetBackend(ctx, db, s.ID, "b", at(8)), "sandbox", SandboxDestroyed)
	wantStateError(t, SetPlan(ctx, db, s.ID, []byte("plan")), "sandbox", SandboxDestroyed)
	wantStateError(t, SetSigner(ctx, db, s.ID, "cmd"), "sandbox", SandboxDestroyed)
	if got := current(); got.State != SandboxDestroyed || got.Plan != nil || got.SignerCommandID != "" || got.BackendID != "" {
		t.Fatalf("refused changes altered the record: %+v", got)
	}
}

// TestSandboxTransitionTarget checks that a move into creating or into a state
// that is not a sandbox state is refused as an invalid request and changes
// nothing.
func TestSandboxTransitionTarget(t *testing.T) {
	tn := openTenants(t)
	s := mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("key", "", exec.KindSession))
	every := []SandboxState{SandboxCreating, SandboxRunning, SandboxSuspending, SandboxSuspended, SandboxDestroyed}
	for _, to := range []SandboxState{SandboxCreating, "", "lost", "Running"} {
		if err := TransitionSandbox(tn.first, tn.db, s.ID, every, to, sandboxEpoch); !errors.Is(err, exec.ErrInvalidRequest) {
			t.Errorf("move into %q: error %v, want exec.ErrInvalidRequest", to, err)
		}
	}
	got, err := GetSandbox(tn.first, tn.db, s.ID)
	if err != nil || got.State != SandboxCreating {
		t.Fatalf("GetSandbox = %+v, %v; want the sandbox still creating", got, err)
	}
}

func TestSandboxPlanAndSigner(t *testing.T) {
	tn := openTenants(t)
	s := mustCreateSandbox(t, tn.first, tn.db, newTestSandbox("key", "", exec.KindSession))
	if err := SetPlan(tn.first, tn.db, s.ID, []byte("plan")); err != nil {
		t.Fatal(err)
	}
	if err := SetSigner(tn.first, tn.db, s.ID, "cmd-1"); err != nil {
		t.Fatal(err)
	}
	got, err := GetSandbox(tn.first, tn.db, s.ID)
	if err != nil || string(got.Plan) != "plan" || got.SignerCommandID != "cmd-1" {
		t.Fatalf("GetSandbox = %+v, %v; want the plan and the signer", got, err)
	}
}

func TestSandboxTenantScoped(t *testing.T) {
	tn := openTenants(t)
	project := ids.New[ids.ProjectID]()
	s := newTestSandbox("key", project, exec.KindDedicated)
	first := mustCreateSandbox(t, tn.first, tn.db, s)
	if err := SetBackend(tn.first, tn.db, s.ID, "b-1", sandboxEpoch); err != nil {
		t.Fatal(err)
	}

	second, ctx := s, tn.second
	second.ID = ids.New[ids.SandboxID]()
	other := mustCreateSandbox(t, ctx, tn.db, second)
	if other.ID == first.ID {
		t.Fatal("the same key in two tenants gave one sandbox")
	}

	if _, err := GetSandbox(ctx, tn.db, first.ID); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("GetSandbox: error %v, want exec.ErrNoSuchSandbox", err)
	}
	if got, err := DedicatedSandbox(ctx, tn.db, project); err != nil || got.ID != other.ID {
		t.Errorf("DedicatedSandbox = %+v, %v; want the second tenant's sandbox", got, err)
	}
	if _, err := SandboxByBackend(ctx, tn.db, "b-1"); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("SandboxByBackend: error %v, want exec.ErrNoSuchSandbox", err)
	}
	if _, err := Backends(ctx, tn.db, first.ID); !errors.Is(err, exec.ErrNoSuchSandbox) {
		t.Errorf("Backends: error %v, want exec.ErrNoSuchSandbox", err)
	}
	for name, err := range map[string]error{
		"SetBackend": SetBackend(ctx, tn.db, first.ID, "b-2", sandboxEpoch),
		"SetPlan":    SetPlan(ctx, tn.db, first.ID, []byte("x")),
		"SetSigner":  SetSigner(ctx, tn.db, first.ID, "x"),
		"Transition": TransitionSandbox(ctx, tn.db, first.ID, []SandboxState{SandboxCreating}, SandboxRunning, sandboxEpoch),
	} {
		if !errors.Is(err, exec.ErrNoSuchSandbox) {
			t.Errorf("%s: error %v, want exec.ErrNoSuchSandbox", name, err)
		}
	}
	if got, err := GetSandbox(tn.first, tn.db, first.ID); err != nil || got.State != SandboxCreating || got.BackendID != "b-1" {
		t.Errorf("first tenant's sandbox changed: %+v, %v", got, err)
	}
	if _, err := GetSandbox(t.Context(), tn.db, first.ID); err == nil {
		t.Error("GetSandbox without a tenant succeeded")
	}
}
