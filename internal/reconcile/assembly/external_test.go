package assembly

import (
	"context"
	"errors"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// failedRound is an observation whose last success was at(1) and whose round
// at(5) failed for cause.
func failedRound(cause external.Cause) *external.State {
	return &external.State{
		Since: at(0), LastSuccess: at(1),
		LastRound: external.Round{Started: at(5), Failure: &external.RoundFailure{Cause: cause, Text: "forge refused"}},
	}
}

// failedFact is the fact of failedRound with failure f.
func failedFact(f reconcile.PlatformFailure) reconcile.ExternalProjectFact {
	return reconcile.ExternalProjectFact{Project: projA, LastSuccessAt: ptr(at(1)), Failure: f}
}

// TestExternalFacts checks the fact of each confirmed project: the last
// success (nil when there was none), whether the last round succeeded, the
// failure its cause gives, and a project with no round yet as succeeding.
func TestExternalFacts(t *testing.T) {
	cases := []struct {
		name string
		// state is the observation of projA; nil sets none.
		state *external.State
		want  reconcile.ExternalProjectFact
	}{
		{
			name:  "success",
			state: &external.State{Since: at(0), LastSuccess: at(5), LastRound: external.Round{Started: at(5), Succeeded: true}},
			want:  reconcile.ExternalProjectFact{Project: projA, LastSuccessAt: ptr(at(5)), LastRoundOK: true},
		},
		{name: "token invalid", state: failedRound(external.CauseTokenInvalid), want: failedFact(reconcile.PlatformTokenInvalid)},
		{name: "rate limited", state: failedRound(external.CauseRateLimited), want: failedFact(reconcile.PlatformRateLimit)},
		{name: "unreachable", state: failedRound(external.CauseUnreachable), want: failedFact(reconcile.PlatformUnreadable)},
		{name: "unknown", state: failedRound(external.CauseUnknown), want: failedFact(reconcile.PlatformUnreadable)},
		{name: "not found", state: failedRound(external.CauseNotFound), want: failedFact(reconcile.PlatformUnreadable)},
		{name: "rejected", state: failedRound(external.CauseRejected), want: failedFact(reconcile.PlatformUnreadable)},
		{name: "other", state: failedRound(external.CauseOther), want: failedFact(reconcile.PlatformUnreadable)},
		{
			name:  "failed without a failure",
			state: &external.State{Since: at(0), LastSuccess: at(1), LastRound: external.Round{Started: at(5)}},
			want:  failedFact(reconcile.PlatformUnreadable),
		},
		{
			name: "never succeeded",
			state: &external.State{Since: at(0), LastRound: external.Round{
				Started: at(5), Failure: &external.RoundFailure{Cause: external.CauseRateLimited, ResumeAt: at(9)},
			}},
			want: reconcile.ExternalProjectFact{Project: projA, Failure: reconcile.PlatformRateLimit},
		},
		{
			name:  "no round yet",
			state: &external.State{Since: at(0)},
			want:  reconcile.ExternalProjectFact{Project: projA, LastRoundOK: true},
		},
		{
			name: "no observation recorded",
			want: reconcile.ExternalProjectFact{Project: projA, LastRoundOK: true},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := newExternalRig(t)
			r.confirm(projA, "alpha")
			if c.state != nil {
				s := *c.state
				s.Project = projA
				r.ext.SetState(projA, s)
			}
			got, err := r.src.Facts(r.ctx, r.tx, nil)
			if err != nil {
				t.Fatalf("Facts: %v", err)
			}
			if want := (reconcile.ExternalFacts{Projects: []reconcile.ExternalProjectFact{c.want}}); !reflect.DeepEqual(got, want) {
				t.Errorf("Facts = %+v, want %+v", got, want)
			}
		})
	}

	t.Run("one fact per confirmed project", func(t *testing.T) {
		r := newExternalRig(t)
		r.confirm(projA, "beta")
		r.confirm(projB, "alpha")
		r.pend(projC, "gamma")
		got, err := r.src.Facts(r.ctx, r.tx, nil)
		if err != nil {
			t.Fatalf("Facts: %v", err)
		}
		var projects []ids.ProjectID
		for _, f := range got.Projects {
			projects = append(projects, f.Project)
		}
		if want := []ids.ProjectID{projB, projA}; !reflect.DeepEqual(projects, want) {
			t.Errorf("facts for %q, want %q", projects, want)
		}
	})

	for _, m := range []externaltest.Method{externaltest.MethodListProjects, externaltest.MethodState, externaltest.MethodChanges} {
		t.Run(string(m)+" error unchanged", func(t *testing.T) {
			r := newExternalRig(t)
			r.confirm(projA, "alpha")
			boom := errors.New("external failed")
			r.ext.FailAlways(m, boom)
			if _, err := r.src.Facts(r.ctx, r.tx, nil); !errors.Is(err, boom) {
				t.Errorf("Facts: %v, want %v", err, boom)
			}
		})
	}
}

// TestExternalChangesPending checks that a project has changes pending when
// external holds a change of it after its position, a project missing from
// the positions reading from 0, and that a position external cannot number
// fails the read naming the project.
func TestExternalChangesPending(t *testing.T) {
	r := newExternalRig(t)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	r.confirm(projC, "gamma")
	a1 := r.ext.AppendChange(external.Change{Project: projA, Kind: external.ChangeIssueReopened, At: at(1)})
	b1 := r.ext.AppendChange(external.Change{Project: projB, Kind: external.ChangeBranchMoved, At: at(2)})
	a2 := r.ext.AppendChange(external.Change{Project: projA, Kind: external.ChangeIssueClosed, At: at(3)})

	cases := []struct {
		name  string
		after reconcile.Positions
		want  map[ids.ProjectID]bool
		// reads are the after argument of each project's Changes call.
		reads map[ids.ProjectID]int64
	}{
		{
			name:  "changes after the position",
			after: reconcile.Positions{projA: uint64(a1)},
			want:  map[ids.ProjectID]bool{projA: true, projB: true, projC: false},
			reads: map[ids.ProjectID]int64{projA: a1, projB: 0, projC: 0},
		},
		{
			name:  "none after the position",
			after: reconcile.Positions{projA: uint64(a2), projB: uint64(b1), projC: math.MaxInt64},
			want:  map[ids.ProjectID]bool{projA: false, projB: false, projC: false},
			reads: map[ids.ProjectID]int64{projA: a2, projB: b1, projC: math.MaxInt64},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			before := len(r.ext.Calls())
			got, err := r.src.Facts(r.ctx, r.tx, c.after)
			if err != nil {
				t.Fatalf("Facts: %v", err)
			}
			pending := map[ids.ProjectID]bool{}
			for _, f := range got.Projects {
				pending[f.Project] = f.ChangesPending
			}
			if !reflect.DeepEqual(pending, c.want) {
				t.Errorf("pending = %v, want %v", pending, c.want)
			}
			reads := map[ids.ProjectID]int64{}
			for _, call := range r.ext.Calls()[before:] {
				if call.Method != externaltest.MethodChanges {
					continue
				}
				reads[call.Project] = call.Args[0].(int64)
				if limit := call.Args[1].(int); limit != 1 {
					t.Errorf("Changes of %s read %d changes, want 1", call.Project, limit)
				}
			}
			if !reflect.DeepEqual(reads, c.reads) {
				t.Errorf("Changes read after %v, want %v", reads, c.reads)
			}
		})
	}

	t.Run("position past external's numbers", func(t *testing.T) {
		_, err := r.src.Facts(r.ctx, r.tx, reconcile.Positions{projB: math.MaxInt64 + 1})
		if err == nil || !strings.Contains(err.Error(), string(projB)) {
			t.Errorf("Facts: %v, want an error naming %s", err, projB)
		}
	})
}

// externalTenants is an externaltest.Fake that notes the tenant of the ctx of
// each query the external adapters call.
type externalTenants struct {
	*externaltest.Fake
	tenants []tenant.ID
}

func (f *externalTenants) note(ctx context.Context) {
	id, _ := tenant.FromContext(ctx)
	f.tenants = append(f.tenants, id)
}

func (f *externalTenants) ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	f.note(ctx)
	return f.Fake.ListProjects(ctx, tx)
}

func (f *externalTenants) State(ctx context.Context, tx *gorm.DB, p ids.ProjectID) (external.State, error) {
	f.note(ctx)
	return f.Fake.State(ctx, tx, p)
}

func (f *externalTenants) Changes(ctx context.Context, tx *gorm.DB, p ids.ProjectID, after int64, limit int) ([]external.Change, error) {
	f.note(ctx)
	return f.Fake.Changes(ctx, tx, p, after, limit)
}

// TestExternalUsesCallerTx checks that the lister and the external source run
// every query of external in the caller's tx and tenant.
func TestExternalUsesCallerTx(t *testing.T) {
	r := newExternalRig(t)
	rec := &externalTenants{Fake: r.ext}
	r.src = newExternalSource(newProjectLister(rec), rec)
	r.confirm(projA, "alpha")
	r.confirm(projB, "beta")
	if _, err := r.src.Facts(r.ctx, r.tx, reconcile.Positions{projA: 1}); err != nil {
		t.Fatalf("Facts: %v", err)
	}

	calls := r.ext.Calls()
	var methods []string
	for _, c := range calls {
		if c.Tx != r.tx {
			t.Errorf("%s of %q ran in tx %p, want the caller's %p", c.Method, c.Project, c.Tx, r.tx)
		}
		methods = append(methods, string(c.Method))
	}
	slices.Sort(methods)
	if want := []string{"Changes", "Changes", "ListProjects", "State", "State"}; !reflect.DeepEqual(methods, want) {
		t.Errorf("external calls %q, want %q", methods, want)
	}
	if len(rec.tenants) != len(calls) {
		t.Errorf("%d external calls noted, want %d", len(rec.tenants), len(calls))
	}
	for i, id := range rec.tenants {
		if id != "tenant-a" {
			t.Errorf("external call %d ran in tenant %q, want tenant-a", i, id)
		}
	}
}
