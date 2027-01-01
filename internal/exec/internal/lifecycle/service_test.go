package lifecycle

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
)

var t0 = time.Date(2027, 1, 1, 1, 0, 0, 0, time.UTC)

func newRecord(key string) SandboxRecord {
	return SandboxRecord{
		ID:          ids.New[ids.SandboxID](),
		Key:         ids.IdempotencyKey(key),
		Kind:        exec.KindSession,
		Labels:      map[string]string{"a": "1"},
		Declaration: exec.Declaration{Image: "img", Mounts: []exec.Mount{{HostPath: "/srv/projects/p"}}, Env: map[string]string{"E": "1"}},
		CreatedAt:   t0,
	}
}

func update(t *testing.T, r Records, ctx context.Context, fn func(tx RecordTx) error) error {
	t.Helper()
	return r.Update(ctx, func(_ context.Context, tx RecordTx) error { return fn(tx) })
}

func view(t *testing.T, r Records, ctx context.Context, fn func(tx RecordTx) error) error {
	t.Helper()
	return r.View(ctx, func(_ context.Context, tx RecordTx) error { return fn(tx) })
}

func mustCreateRecord(t *testing.T, r Records, ctx context.Context, s SandboxRecord) SandboxRecord {
	t.Helper()
	var got SandboxRecord
	err := update(t, r, ctx, func(tx RecordTx) (err error) {
		got, _, err = tx.CreateSandbox(s)
		return err
	})
	if err != nil {
		t.Fatalf("CreateSandbox: %v", err)
	}
	return got
}

func getRecord(t *testing.T, r Records, ctx context.Context, id ids.SandboxID) SandboxRecord {
	t.Helper()
	var got SandboxRecord
	err := view(t, r, ctx, func(tx RecordTx) (err error) {
		got, err = tx.GetSandbox(id)
		return err
	})
	if err != nil {
		t.Fatalf("GetSandbox: %v", err)
	}
	return got
}

func wantErr(t *testing.T, err, target error) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want %v", err, target)
	}
}

func TestRecordsFake(t *testing.T) {
	t.Run("insert or get by key", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := newRecord("k1")
		var created bool
		var first, again SandboxRecord
		if err := update(t, r, ctx, func(tx RecordTx) (err error) {
			first, created, err = tx.CreateSandbox(s)
			return err
		}); err != nil || !created || first.State != StateCreating {
			t.Fatalf("first = %+v, created %v, err %v", first, created, err)
		}
		same := s
		same.ID = ids.New[ids.SandboxID]()
		same.Labels = map[string]string{"a": "1"}
		if err := update(t, r, ctx, func(tx RecordTx) (err error) {
			again, created, err = tx.CreateSandbox(same)
			return err
		}); err != nil || created || again.ID != s.ID {
			t.Fatalf("again = %+v, created %v, err %v", again, created, err)
		}

		empty := newRecord("k2")
		empty.Labels, empty.Declaration.Env = nil, nil
		mustCreateRecord(t, r, ctx, empty)
		other := empty
		other.ID = ids.New[ids.SandboxID]()
		other.Labels, other.Declaration.Env = map[string]string{}, map[string]string{}
		err := update(t, r, ctx, func(tx RecordTx) (err error) {
			again, created, err = tx.CreateSandbox(other)
			return err
		})
		if err != nil || created || again.ID != empty.ID {
			t.Fatalf("nil and empty differ: %+v %v %v", again, created, err)
		}
	})

	t.Run("conflict and destroyed", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := mustCreateRecord(t, r, ctx, newRecord("k"))
		diff := newRecord("k")
		diff.Declaration.Image = "other"
		err := update(t, r, ctx, func(tx RecordTx) error { _, _, e := tx.CreateSandbox(diff); return e })
		wantErr(t, err, exec.ErrIdempotencyConflict)

		err = update(t, r, ctx, func(tx RecordTx) error {
			return tx.TransitionSandbox(s.ID, []RecordState{StateCreating}, StateDestroyed, t0)
		})
		if err != nil {
			t.Fatal(err)
		}
		again := s
		err = update(t, r, ctx, func(tx RecordTx) error { _, _, e := tx.CreateSandbox(again); return e })
		wantErr(t, err, exec.ErrSandboxDestroyed)
	})

	t.Run("one dedicated sandbox per project", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		d := newRecord("d1")
		d.Kind, d.Project = exec.KindDedicated, "p1"
		d = mustCreateRecord(t, r, ctx, d)
		d2 := newRecord("d2")
		d2.Kind, d2.Project = exec.KindDedicated, "p1"
		err := update(t, r, ctx, func(tx RecordTx) error { _, _, e := tx.CreateSandbox(d2); return e })
		wantErr(t, err, exec.ErrDedicatedExists)

		err = view(t, r, ctx, func(tx RecordTx) error {
			got, e := tx.DedicatedSandbox("p1")
			if e == nil && got.ID != d.ID {
				t.Errorf("DedicatedSandbox = %v, want %v", got.ID, d.ID)
			}
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
		err = update(t, r, ctx, func(tx RecordTx) error {
			return tx.TransitionSandbox(d.ID, []RecordState{StateCreating}, StateDestroyed, t0)
		})
		if err != nil {
			t.Fatal(err)
		}
		err = view(t, r, ctx, func(tx RecordTx) error { _, e := tx.DedicatedSandbox("p1"); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		err = update(t, r, ctx, func(tx RecordTx) error { _, _, e := tx.CreateSandbox(d2); return e })
		if err != nil {
			t.Fatalf("a new dedicated sandbox after the old one was destroyed: %v", err)
		}
	})

	t.Run("not found", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		id := ids.New[ids.SandboxID]()
		err := view(t, r, ctx, func(tx RecordTx) error { _, e := tx.GetSandbox(id); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		err = view(t, r, ctx, func(tx RecordTx) error { _, e := tx.SandboxByBackend("b"); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		err = view(t, r, ctx, func(tx RecordTx) error { _, e := tx.Backends(id); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		err = update(t, r, ctx, func(tx RecordTx) error { return tx.SetSigner(id, "c") })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		err = update(t, r, ctx, func(tx RecordTx) error { return tx.BeginSuspend(id) })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		err = update(t, r, ctx, func(tx RecordTx) error { _, e := tx.EndUnfinishedCommands(id, t0); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
	})

	t.Run("backend history", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := mustCreateRecord(t, r, ctx, newRecord("k"))
		t1, t2 := t0.Add(time.Minute), t0.Add(2*time.Minute)
		err := update(t, r, ctx, func(tx RecordTx) error {
			for _, step := range []struct {
				id string
				at time.Time
			}{{"b1", t0}, {"b1", t1}, {"b2", t2}} {
				if err := tx.SetBackend(s.ID, step.id, step.at); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		var bs []BackendRecord
		var byOld SandboxRecord
		err = view(t, r, ctx, func(tx RecordTx) (e error) {
			if bs, e = tx.Backends(s.ID); e != nil {
				return e
			}
			byOld, e = tx.SandboxByBackend("b1")
			return e
		})
		if err != nil {
			t.Fatal(err)
		}
		if len(bs) != 2 || bs[0].BackendID != "b1" || bs[0].Seq != 1 || bs[1].Seq != 2 ||
			bs[0].RetiredAt == nil || !bs[0].RetiredAt.Equal(t2) || bs[1].RetiredAt != nil || !bs[1].CreatedAt.Equal(t2) {
			t.Fatalf("history = %+v", bs)
		}
		if byOld.ID != s.ID || byOld.BackendID != "b2" {
			t.Fatalf("SandboxByBackend(retired id) = %+v", byOld)
		}
		err = update(t, r, ctx, func(tx RecordTx) error { return tx.SetBackend(s.ID, "", t2) })
		wantErr(t, err, exec.ErrInvalidRequest)
	})

	t.Run("transitions and their times", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := mustCreateRecord(t, r, ctx, newRecord("k"))
		tr := func(from []RecordState, to RecordState, at time.Time) error {
			return update(t, r, ctx, func(tx RecordTx) error { return tx.TransitionSandbox(s.ID, from, to, at) })
		}
		t1, t2, t3 := t0.Add(time.Minute), t0.Add(2*time.Minute), t0.Add(3*time.Minute)

		wantErr(t, tr([]RecordState{StateCreating}, StateCreating, t0), exec.ErrInvalidRequest)
		wantErr(t, tr([]RecordState{StateCreating}, "bogus", t0), exec.ErrInvalidRequest)
		err := tr([]RecordState{StateRunning}, StateSuspended, t0)
		wantErr(t, err, ErrStateConflict)
		var se *StateError
		if !errors.As(err, &se) || se.Record != "sandbox" || se.State != "creating" {
			t.Fatalf("StateError = %#v", se)
		}

		if err := tr([]RecordState{StateCreating, StateSuspended}, StateRunning, t1); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); got.State != StateRunning || !got.RunningSince.Equal(t1) {
			t.Fatalf("running: %+v", got)
		}
		if err := update(t, r, ctx, func(tx RecordTx) error { return tx.BeginSuspend(s.ID) }); err != nil {
			t.Fatal(err)
		}
		if err := tr([]RecordState{StateSuspending}, StateRunning, t2); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); !got.RunningSince.Equal(t1) {
			t.Fatalf("running from suspending changed RunningSince: %v", got.RunningSince)
		}
		if err := tr([]RecordState{StateRunning}, StateSuspended, t2); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); got.State != StateSuspended || !got.SuspendedAt.Equal(t2) {
			t.Fatalf("suspended: %+v", got)
		}
		if err := tr([]RecordState{StateSuspended}, StateRunning, t3); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); !got.RunningSince.Equal(t3) {
			t.Fatalf("running from suspended: %v", got.RunningSince)
		}
		if err := tr([]RecordState{StateRunning}, StateDestroyed, t3); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); got.State != StateDestroyed || !got.DestroyedAt.Equal(t3) {
			t.Fatalf("destroyed: %+v", got)
		}
		all := []RecordState{StateCreating, StateRunning, StateSuspending, StateSuspended, StateDestroyed}
		wantErr(t, tr(all, StateRunning, t3), ErrStateConflict)
		wantErr(t, tr(all, StateDestroyed, t3), ErrStateConflict)
		wantErr(t, update(t, r, ctx, func(tx RecordTx) error { return tx.SetSigner(s.ID, "c") }), ErrStateConflict)
		wantErr(t, update(t, r, ctx, func(tx RecordTx) error { return tx.SetBackend(s.ID, "b", t3) }), ErrStateConflict)
	})

	t.Run("signer", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := mustCreateRecord(t, r, ctx, newRecord("k"))
		if err := update(t, r, ctx, func(tx RecordTx) error { return tx.SetSigner(s.ID, "cmd-1") }); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); got.SignerCommandID != "cmd-1" {
			t.Fatalf("signer = %q", got.SignerCommandID)
		}
	})

	t.Run("begin suspend and ending commands", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := mustCreateRecord(t, r, ctx, newRecord("k"))
		begin := func() error { return update(t, r, ctx, func(tx RecordTx) error { return tx.BeginSuspend(s.ID) }) }
		wantErr(t, begin(), ErrStateConflict)
		if err := update(t, r, ctx, func(tx RecordTx) error {
			return tx.TransitionSandbox(s.ID, []RecordState{StateCreating}, StateRunning, t0)
		}); err != nil {
			t.Fatal(err)
		}
		r.AddCommand(ctx, "c1", s.ID, false)
		r.AddCommand(ctx, "c2", s.ID, true)
		r.AddCommand(ctx, "c3", ids.New[ids.SandboxID](), false)
		wantErr(t, begin(), exec.ErrCommandsRunning)

		var n int
		at := t0.Add(time.Hour)
		if err := update(t, r, ctx, func(tx RecordTx) (err error) {
			n, err = tx.EndUnfinishedCommands(s.ID, at)
			return err
		}); err != nil || n != 1 {
			t.Fatalf("EndUnfinishedCommands = %d, %v", n, err)
		}
		for _, c := range r.Commands(ctx, s.ID) {
			if !c.finished {
				t.Fatalf("command %s not finished", c.id)
			}
			if c.id == "c1" && (c.reason != exec.EndSandboxDestroyed || !c.endedAt.Equal(at)) {
				t.Fatalf("c1 = %+v", c)
			}
			if c.id == "c2" && !c.endedAt.IsZero() {
				t.Fatalf("finished command touched: %+v", c)
			}
		}
		if err := begin(); err != nil {
			t.Fatal(err)
		}
		if got := getRecord(t, r, ctx, s.ID); got.State != StateSuspending {
			t.Fatalf("state = %s", got.State)
		}
	})

	t.Run("tenants", func(t *testing.T) {
		h := newHarness(t)
		r := newRecordsFake()
		a, b := h.enter("tenant-a"), h.enter("tenant-b")
		s := mustCreateRecord(t, r, a, newRecord("k"))
		err := view(t, r, b, func(tx RecordTx) error { _, e := tx.GetSandbox(s.ID); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
		mustCreateRecord(t, r, b, newRecord("k"))

		noTenant := context.Background()
		wantErr(t, update(t, r, noTenant, func(RecordTx) error { return nil }), tenant.ErrNoTenantInContext)
		wantErr(t, view(t, r, noTenant, func(RecordTx) error { return nil }), tenant.ErrNoTenantInContext)
	})

	t.Run("update is all or nothing", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		boom := errors.New("boom")
		s := newRecord("k")
		err := update(t, r, ctx, func(tx RecordTx) error {
			if _, _, err := tx.CreateSandbox(s); err != nil {
				return err
			}
			return boom
		})
		if !errors.Is(err, boom) {
			t.Fatalf("error = %v, want the function's own", err)
		}
		err = view(t, r, ctx, func(tx RecordTx) error { _, e := tx.GetSandbox(s.ID); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
	})

	t.Run("view is read only and results are copies", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		s := mustCreateRecord(t, r, ctx, newRecord("k"))
		if err := view(t, r, ctx, func(tx RecordTx) error { return tx.SetSigner(s.ID, "c") }); err == nil {
			t.Fatal("a write in a view succeeded")
		}
		s.Labels["a"] = "changed"
		if got := getRecord(t, r, ctx, s.ID); got.Labels["a"] != "1" {
			t.Fatalf("a returned record aliases the stored one: %v", got.Labels)
		}
	})

	t.Run("injected failures", func(t *testing.T) {
		r, ctx := newRecordsFake(), newHarness(t).ctx()
		boom := errors.New("boom")
		r.FailNext("Update", boom)
		wantErr(t, update(t, r, ctx, func(RecordTx) error { return nil }), boom)
		r.FailNext("GetSandbox", boom)
		err := view(t, r, ctx, func(tx RecordTx) error { _, e := tx.GetSandbox("x"); return e })
		wantErr(t, err, boom)
		err = view(t, r, ctx, func(tx RecordTx) error { _, e := tx.GetSandbox("x"); return e })
		wantErr(t, err, exec.ErrNoSuchSandbox)
	})
}

func TestNewRefusesConfig(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(c *Config)
		want   string
	}{
		{"sandboxes", func(c *Config) { c.Sandboxes = nil }, "Sandboxes"},
		{"pinger", func(c *Config) { c.Pinger = nil }, "Pinger"},
		{"records", func(c *Config) { c.Records = nil }, "Records"},
		{"paths", func(c *Config) { c.Paths = nil }, "Paths"},
		{"delivery", func(c *Config) { c.Delivery = nil }, "Delivery"},
		{"tools", func(c *Config) { c.Tools = nil }, "Tools"},
		{"external", func(c *Config) { c.External = nil }, "External"},
		{"clock", func(c *Config) { c.Clock = nil }, "Clock"},
		{"uid", func(c *Config) { c.UID = 0 }, "UID"},
		{"gid", func(c *Config) { c.GID = 0 }, "GID"},
		{"no program dir", func(c *Config) { c.ProgramDir = "" }, "ProgramDir"},
		{"program dir not a source", func(c *Config) { c.ProgramDir = "/elsewhere" }, "ProgramDir"},
		{"program dir is a project source", func(c *Config) { c.ProgramDir = testProjectsRoot }, "ProgramDir"},
		{"no sources", func(c *Config) { c.MountSources = nil }, "ProgramDir"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newHarness(t).cfg
			tc.mutate(&c)
			svc, err := New(c)
			if err == nil || svc != nil {
				t.Fatalf("New = %v, %v; want an error", svc, err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error %q does not name %s", err, tc.want)
			}
		})
	}

	t.Run("every problem at once", func(t *testing.T) {
		c := newHarness(t).cfg
		c.UID, c.GID, c.Clock = 0, 0, nil
		_, err := New(c)
		if err == nil {
			t.Fatal("New succeeded")
		}
		for _, name := range []string{"UID", "GID", "Clock"} {
			if !strings.Contains(err.Error(), name) {
				t.Errorf("error %q does not name %s", err, name)
			}
		}
	})
}

func TestServiceReadsItsClock(t *testing.T) {
	h := newHarness(t)
	h.clock.Advance(time.Hour)
	if got, want := h.svc.now(), time.Date(2027, 1, 1, 1, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("now = %v, want %v", got, want)
	}
	if calls := h.delivery.all(); len(calls) != 0 {
		t.Fatalf("New called the delivery stub: %v", calls)
	}
}

func TestResolveRef(t *testing.T) {
	h := newHarness(t)
	ctx := h.ctx()
	p1, p2 := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	d := newRecord("d")
	d.Kind, d.Project = exec.KindDedicated, p1
	d = mustCreateRecord(t, h.records, ctx, d)

	got, err := h.svc.resolve(ctx, exec.ByID(d.ID))
	if err != nil || got.ID != d.ID {
		t.Fatalf("by id = %+v, %v", got, err)
	}
	got, err = h.svc.resolve(ctx, exec.DedicatedOf(p1))
	if err != nil || got.ID != d.ID {
		t.Fatalf("dedicated = %+v, %v", got, err)
	}
	_, err = h.svc.resolve(ctx, exec.DedicatedOf(p2))
	wantErr(t, err, exec.ErrNoSuchSandbox)
	_, err = h.svc.resolve(ctx, exec.ByID(ids.New[ids.SandboxID]()))
	wantErr(t, err, exec.ErrNoSuchSandbox)
	_, err = h.svc.resolve(ctx, exec.SandboxRef{})
	wantErr(t, err, exec.ErrInvalidRequest)
	_, err = h.svc.resolve(context.Background(), exec.ByID(d.ID))
	wantErr(t, err, tenant.ErrNoTenantInContext)
}

func TestSandboxTurns(t *testing.T) {
	h := newHarness(t)
	tt := &h.svc.turns
	ctx := context.Background()
	a, b := ids.New[ids.SandboxID](), ids.New[ids.SandboxID]()

	refs := func(id ids.SandboxID) int {
		tt.mu.Lock()
		defer tt.mu.Unlock()
		if e := tt.m[id]; e != nil {
			return e.refs
		}
		return 0
	}
	waitRefs := func(id ids.SandboxID, n int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for refs(id) != n {
			if time.Now().After(deadline) {
				t.Fatalf("refs of %s = %d, want %d", id, refs(id), n)
			}
			time.Sleep(time.Millisecond)
		}
	}

	t.Run("one sandbox one at a time", func(t *testing.T) {
		release, err := tt.acquire(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan func(), 1)
		go func() {
			rel, err := tt.acquire(ctx, a)
			if err != nil {
				t.Error(err)
				close(got)
				return
			}
			got <- rel
		}()
		waitRefs(a, 2)
		select {
		case <-got:
			t.Fatal("the second operation ran while the first held the turn")
		default:
		}
		release()
		rel, ok := <-got
		if !ok {
			t.Fatal("the second operation failed")
		}
		rel()
		if refs(a) != 0 {
			t.Fatalf("refs after release = %d", refs(a))
		}
	})

	t.Run("different sandboxes in parallel", func(t *testing.T) {
		ra, err := tt.acquire(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		defer ra()
		rb, err := tt.acquire(ctx, b)
		if err != nil {
			t.Fatal(err)
		}
		rb()
	})

	t.Run("a wait ends with its context", func(t *testing.T) {
		release, err := tt.acquire(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		wctx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, e := tt.acquire(wctx, a)
			done <- e
		}()
		waitRefs(a, 2)
		cancel()
		wantErr(t, <-done, context.Canceled)
		waitRefs(a, 1)

		release()
		rel, err := tt.acquire(ctx, a)
		if err != nil {
			t.Fatalf("acquire after the abandoned wait: %v", err)
		}
		rel()
		if refs(a) != 0 {
			t.Fatalf("refs = %d", refs(a))
		}
	})

	t.Run("an ended context never takes the turn", func(t *testing.T) {
		ended, cancel := context.WithCancel(ctx)
		cancel()
		_, err := tt.acquire(ended, b)
		wantErr(t, err, context.Canceled)
		if refs(b) != 0 {
			t.Fatalf("refs = %d", refs(b))
		}
	})
}
