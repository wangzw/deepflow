//go:build flowbench

package flowe2e_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/assembly"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// benchStateMixL is how many of the 150 open units of a project of size L are
// in each state.
var benchStateMixL = map[benchState]int{
	benchAwaitingPlan: 7, benchPlanPending: 7, benchReady: 30, benchImplementing: 46,
	benchInReview: 31, benchApproved: 12, benchOnTrain: 13, benchTrainIssue: 4,
}

// TestBenchSeedSizeL opens a copy of the shared seed of size L, reports how
// long writing the seed took, and checks the seed's shape from the ledger's
// reads through flow's adapter: per project the open units and tasks, the
// ended tasks, the ended units by how they ended, the state of every open
// unit against the state mix, the urgent units, the dependencies, waits and
// holds, and that the urgent units of the project whose target branch is in
// fault are on that branch.
func TestBenchSeedSizeL(t *testing.T) {
	r, seed := benchRig(t)
	t.Logf("seeding size %s took %v for %d ledger writes", seed.size.name, seed.elapsed.Round(time.Millisecond), seed.writes)
	ctx := tenanttest.Enter(t, t.Context(), tenantID)
	l := assembly.NewLedger(r.DB, r.Ledger)
	for _, p := range seed.projects {
		t.Run(string(p.id), func(t *testing.T) {
			branches := checkBenchTasks(t, ctx, l, seed.size, p)
			checkBenchOpenUnits(t, ctx, r, l, p)
			if p.id != seed.faultProject {
				return
			}
			urgent := 0
			for _, u := range p.open {
				if u.urgent {
					urgent++
					if branches[u.task.id] != benchFaultBranch {
						t.Errorf("urgent unit %s targets %q, not the branch in fault %q", u.ref, branches[u.task.id], benchFaultBranch)
					}
				}
			}
			if urgent == 0 {
				t.Errorf("the project with the branch in fault has no urgent unit")
			}
		})
	}
}

// checkBenchTasks checks p's open items, its tasks and its ended units, and
// returns each task's target branch.
func checkBenchTasks(t *testing.T, ctx context.Context, l port.Ledger, size benchSize, p *benchProject) map[ids.ItemID]string {
	t.Helper()
	open, err := l.OpenItems(ctx, nil, p.id)
	if err != nil {
		t.Fatalf("reading the open items: %v", err)
	}
	kinds := map[port.ItemKind]int{}
	for _, it := range open {
		kinds[it.Kind]++
	}
	if kinds[port.ItemKindUnit] != size.openUnits || kinds[port.ItemKindTask] != size.openTasks {
		t.Errorf("open items: %d units and %d tasks, want %d and %d",
			kinds[port.ItemKindUnit], kinds[port.ItemKindTask], size.openUnits, size.openTasks)
	}
	tasks := slices.Concat(p.openTasks, p.endedTasks)
	values, err := l.Tasks(ctx, nil, benchIDs(tasks, func(task *benchTask) ids.ItemID { return task.id }))
	if err != nil {
		t.Fatalf("reading the tasks: %v", err)
	}
	branches := map[ids.ItemID]string{}
	ended, completed := map[port.Status]int{}, 0
	for i, v := range values {
		branches[v.ID] = v.TargetBranch
		if v.TargetBranch != tasks[i].branch {
			t.Errorf("task %s targets %q, want %q", tasks[i].ref, v.TargetBranch, tasks[i].branch)
		}
		if v.Status == port.StatusCompleted {
			completed++
		}
		for _, u := range v.Units {
			if u.Status != port.StatusRegistered && u.Status != port.StatusStarted {
				ended[u.Status]++
			}
		}
	}
	if want := (size.endedUnits + benchUnitsPerEndedTask - 1) / benchUnitsPerEndedTask; completed != want {
		t.Errorf("%d tasks completed, want %d", completed, want)
	}
	want := map[port.Status]int{}
	for _, u := range p.ended {
		want[u.end]++
	}
	if total := ended[port.StatusLanded] + ended[port.StatusCompleted] + ended[port.StatusCancelled]; total != size.endedUnits ||
		!maps.Equal(ended, want) {
		t.Errorf("ended units by status: %v, want %v, %d in all", ended, want, size.endedUnits)
	}
	return branches
}

// checkBenchOpenUnits checks the state of each open unit of p, the state mix,
// the urgent units, the open work items, and the dependencies, waits and holds
// against those the seed placed.
func checkBenchOpenUnits(t *testing.T, ctx context.Context, r rig, l port.Ledger, p *benchProject) {
	t.Helper()
	values, err := l.Units(ctx, nil, benchIDs(p.open, func(u *benchUnit) ids.ItemID { return u.id }))
	if err != nil {
		t.Fatalf("reading the open units: %v", err)
	}
	voided, err := benchVoided(ctx, r, values)
	if err != nil {
		t.Fatalf("reading the events of the approved units off the train: %v", err)
	}
	mix, state := map[benchState]int{}, map[ids.ItemID]benchState{}
	urgent, openWork := 0, 0
	var deps, waits, holds []string
	for i, v := range values {
		state[v.ID] = benchStateOf(v, voided[v.ID])
		mix[state[v.ID]]++
		if state[v.ID] != p.open[i].state {
			t.Errorf("unit %s is %s, the seed made it %s", p.open[i].ref, state[v.ID], p.open[i].state)
		}
		if v.Urgent {
			urgent++
		}
		openWork += len(v.OpenWorkItems)
		for _, d := range v.Dependencies {
			deps = append(deps, benchKey(d.Dependency.Waiting, d.Dependency.Counterpart, d.Dependency.Until, d.Dependency.Blocks))
			if d.CounterpartProject != p.id && d.ArrangedAt == nil {
				t.Errorf("unit %s's dependency on %s of project %s is not arranged", p.open[i].ref, d.Dependency.Counterpart, d.CounterpartProject)
			}
		}
		for _, w := range v.Waits {
			waits = append(waits, benchKey(w.Dependency.Waiting, w.Dependency.Counterpart, "", ""))
		}
		for _, h := range v.Holds {
			if h.ReleasedAt == nil {
				holds = append(holds, benchKey(h.Item, h.Counterpart, "", ""))
			}
		}
	}
	if !maps.Equal(mix, benchStateMixL) {
		t.Errorf("open units by state: %v, want %v", mix, benchStateMixL)
	}
	if want := max(1, len(p.open)*benchUrgent/100); urgent != want {
		t.Errorf("%d urgent units, want %d", urgent, want)
	}
	if openWork != mix[benchImplementing] {
		t.Errorf("%d open work items, want one per unit being implemented, %d", openWork, mix[benchImplementing])
	}
	checkBenchUrgentWaits(t, p, values, state)
	var wantDeps, wantWaits, wantHolds []string
	for _, d := range slices.Concat(p.deps, p.cross) {
		wantDeps = append(wantDeps, benchKey(d.waiting.id, d.on.id, d.until, d.blocks))
	}
	for _, d := range p.waits {
		wantWaits = append(wantWaits, benchKey(d.waiting.id, d.on.id, "", ""))
	}
	for _, h := range p.holds {
		var counterpart ids.ItemID
		if h.counterpart != nil {
			counterpart = h.counterpart.id
		}
		wantHolds = append(wantHolds, benchKey(h.unit.id, counterpart, "", ""))
	}
	for _, c := range []struct {
		name      string
		got, want []string
	}{{"dependencies", deps, wantDeps}, {"waits", waits, wantWaits}, {"holds", holds, wantHolds}} {
		slices.Sort(c.got)
		slices.Sort(c.want)
		if !slices.Equal(c.got, c.want) {
			t.Errorf("%s: %d in the ledger, %d placed by the seed, not the same", c.name, len(c.got), len(c.want))
		}
	}
	t.Logf("%d dependencies (%d across projects), %d waits, %d holds", len(deps), len(p.cross), len(waits), len(holds))
}

// checkBenchUrgentWaits checks that every urgent unit not started waits for
// the approval of a normal unit being implemented.
func checkBenchUrgentWaits(t *testing.T, p *benchProject, values []port.UnitValues, state map[ids.ItemID]benchState) {
	t.Helper()
	urgent := map[ids.ItemID]bool{}
	for _, v := range values {
		urgent[v.ID] = v.Urgent
	}
	for i, v := range values {
		if !v.Urgent || v.Status != port.StatusRegistered {
			continue
		}
		if !slices.ContainsFunc(v.Dependencies, func(d port.DependencyValue) bool {
			c := d.Dependency.Counterpart
			return state[c] == benchImplementing && !urgent[c] && d.Dependency.Until == port.UntilApproved &&
				d.Dependency.Blocks == port.BlocksStart
		}) {
			t.Errorf("urgent unit %s does not wait for a normal unit being implemented", p.open[i].ref)
		}
	}
}

// benchStateOf returns where an open unit stands by its values; voided
// reports whether a segment of it was voided.
func benchStateOf(v port.UnitValues, voided bool) benchState {
	switch {
	case v.Status == port.StatusRegistered && len(v.Versions) == 0:
		return benchAwaitingPlan
	case v.Status == port.StatusRegistered && v.Current == 0:
		return benchPlanPending
	case v.Status == port.StatusRegistered:
		return benchReady
	case v.Status != port.StatusStarted:
		return benchState(v.Status)
	case v.ValidApproval == nil && v.ValidSubmission == "":
		return benchImplementing
	case v.ValidApproval == nil:
		return benchInReview
	case v.OnTrain:
		return benchOnTrain
	case voided:
		return benchTrainIssue
	}
	return benchApproved
}

// benchVoided returns the units among values that are approved, not on the
// train and have a voided event.
func benchVoided(ctx context.Context, r rig, values []port.UnitValues) (map[ids.ItemID]bool, error) {
	var off []ids.ItemID
	for _, v := range values {
		if v.ValidApproval != nil && !v.OnTrain {
			off = append(off, v.ID)
		}
	}
	if len(off) == 0 {
		return nil, nil
	}
	events, err := r.Ledger.Events(ctx, nil, off)
	if err != nil {
		return nil, err
	}
	voided := map[ids.ItemID]bool{}
	for _, e := range events {
		if e.Kind == ledger.EventVoided && e.Deleted == nil {
			voided[e.Item] = true
		}
	}
	return voided, nil
}

func benchKey(waiting, on ids.ItemID, until port.Until, blocks port.Blocks) string {
	return fmt.Sprintf("%s>%s %s %s", waiting, on, until, blocks)
}

func benchIDs[T any](items []T, id func(T) ids.ItemID) []ids.ItemID {
	out := make([]ids.ItemID, 0, len(items))
	for _, it := range items {
		out = append(out, id(it))
	}
	return out
}
