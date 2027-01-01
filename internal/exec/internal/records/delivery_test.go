package records

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/cred"
	"github.com/wangzw/deepflow/internal/exec/internal/lifecycle"
	"github.com/wangzw/deepflow/internal/exec/internal/store"
)

var execSentinels = []error{
	exec.ErrInvalidRequest, exec.ErrNoSuchSandbox, exec.ErrSandboxDestroyed, exec.ErrDedicatedExists,
	exec.ErrNoSuchCommand, exec.ErrIdempotencyConflict, exec.ErrBackendUnavailable, exec.ErrCommandsRunning,
	exec.ErrNotRunning, exec.ErrNotStarted,
}

// TestDeliveryRecordsAdapter checks the plan and fetch records of cred.Records
// over the store.
func TestDeliveryRecordsAdapter(t *testing.T) {
	f := newFixture(t)
	ctx := f.first
	sb := f.runningSandbox(t, ctx, "backend-1")

	t.Run("plan", func(t *testing.T) {
		if got, err := f.delivery.Plan(ctx, sb.ID); err != nil || len(got) != 0 {
			t.Errorf("Plan before any = %q, %v; want none", got, err)
		}
		plan := []byte(`{"platforms":["forge-a","forge-b"]}`)
		if err := f.delivery.SetPlan(ctx, sb.ID, plan); err != nil {
			t.Fatalf("SetPlan: %v", err)
		}
		if got, err := f.delivery.Plan(ctx, sb.ID); err != nil || !reflect.DeepEqual(got, plan) {
			t.Errorf("Plan = %q, %v; want %q", got, err, plan)
		}
		unknown := ids.New[ids.SandboxID]()
		_, err := f.delivery.Plan(ctx, unknown)
		wantIs(t, "plan of an unknown sandbox", err, exec.ErrNoSuchSandbox)
		wantIs(t, "set the plan of an unknown sandbox", f.delivery.SetPlan(ctx, unknown, plan), exec.ErrNoSuchSandbox)

		f.in(t, ctx, func(tx lifecycle.RecordTx) error {
			return tx.TransitionSandbox(sb.ID, []lifecycle.RecordState{lifecycle.StateRunning}, lifecycle.StateDestroyed, t0)
		})
		err = f.delivery.SetPlan(ctx, sb.ID, []byte(`{}`))
		if err == nil {
			t.Fatal("SetPlan of a destroyed sandbox succeeded")
		}
		for _, sentinel := range execSentinels {
			if errors.Is(err, sentinel) {
				t.Errorf("SetPlan of a destroyed sandbox: error %v matches %v", err, sentinel)
			}
		}
	})

	t.Run("fetch", func(t *testing.T) {
		live := f.runningSandbox(t, ctx, "backend-2")
		r := f.insert(t, ctx, live.ID, exec.CommandStarting)
		missing := []exec.MissingCredential{{Name: "OTHER_TOKEN", Reason: exec.MissingUnavailable}}
		in := cred.Fetch{Command: r.ID, Origin: "origin-2", At: t0.Add(time.Second), Names: []string{"NAMED_TOKEN", "OTHER_TOKEN"}, Missing: missing}
		if err := f.delivery.InsertFetch(ctx, in); err != nil {
			t.Fatalf("InsertFetch: %v", err)
		}
		var got map[ids.CommandID][]store.Fetch
		err := dbtx.ReadOnly(ctx, f.commands.h, nil, func(tx *gorm.DB) error {
			var err error
			got, err = store.Fetches(ctx, tx, []ids.CommandID{r.ID})
			return err
		})
		if err != nil || len(got[r.ID]) != 1 {
			t.Fatalf("store.Fetches = %+v, %v; want one record", got, err)
		}
		want := store.Fetch{Command: r.ID, Seq: 1, Project: live.Project, Origin: in.Origin, At: in.At, Names: in.Names, Missing: missing}
		if fe := got[r.ID][0]; !reflect.DeepEqual(fe, want) {
			t.Errorf("stored fetch = %+v, want %+v", fe, want)
		}
		err = f.delivery.InsertFetch(ctx, cred.Fetch{Command: ids.New[ids.CommandID](), At: t0, Names: []string{"NAMED_TOKEN"}, OK: true})
		wantIs(t, "fetch of an unknown command", err, exec.ErrNoSuchCommand)
	})
}
