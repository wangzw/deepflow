//go:build flowbench

package flowe2e_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/assembly"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// benchGrowthOpen is the number of open items, of every kind, at the larger
// size of the dependency write: the seed of size L with units added until the
// tenant has that many items that have not ended.
const benchGrowthOpen = 10000

// benchReads is how many times TestBenchGrowthUnitsTasks repeats each read.
const benchReads = 5

// TestBenchGrowthDependencyWrite reports the time of a ledger write that adds
// a dependency, in a transaction of its own, at the seed of size L and at
// benchGrowthOpen open items.
func TestBenchGrowthDependencyWrite(t *testing.T) {
	for _, c := range []struct {
		name   string
		open   int // 0 keeps the seed as written
		writes int
	}{{"size-L", 0, 20}, {fmt.Sprintf("open-%d", benchGrowthOpen), benchGrowthOpen, 10}} {
		t.Run(c.name, func(t *testing.T) {
			r, seed := benchRig(t)
			w := &benchWriter{
				ctx: tenanttest.Enter(t, t.Context(), tenantID), r: r, l: assembly.NewLedger(r.DB, r.Ledger), now: seed.now,
			}
			p := seed.projects[0]
			var res port.WriteResult
			err := w.batch(func(b *benchTx) {
				res = b.write(port.CreateItems{Project: p.id, By: engine, Units: []port.NewUnit{{
					Ref: "growth-counterpart", Task: port.ItemRef{ID: p.openTasks[0].id}, Title: "Growth counterpart",
					Priority: port.PriorityNormal,
				}}})
			})
			if err != nil {
				t.Fatalf("creating the counterpart: %v", err)
			}
			on := res.Items["growth-counterpart"]
			if c.open > 0 {
				growBench(t, w, seed, c.open)
			}
			var waiting []*benchUnit
			for _, u := range p.open {
				if !u.started() {
					waiting = append(waiting, u)
				}
			}
			if len(waiting) < c.writes {
				t.Fatalf("%d units not started in %s, want at least %d", len(waiting), p.id, c.writes)
			}
			open, all := benchItemCount(t, w.ctx, r, benchOpen), benchItemCount(t, w.ctx, r, ledger.ItemFilter{})
			mean, most, err := benchTimed(c.writes, func(i int) error {
				return w.batch(func(b *benchTx) {
					b.write(port.UpdateItem{Item: waiting[i].id, By: engine, AddDependencies: []port.DependencySpec{{
						On: on, Until: port.UntilStarted, Blocks: port.BlocksStart, Reason: "growth case",
					}}})
				})
			})
			if err != nil {
				t.Fatalf("adding a dependency: %v", err)
			}
			t.Logf("a write adding a dependency at %d open items of %d: %v per write on average, %v at most, over %d writes",
				open, all, mean, most, c.writes)
		})
	}
}

// TestBenchGrowthUnitsTasks reports the time of flow's ledger adapter's Units
// and Tasks over the open units and tasks of one project of the seed of size L
// and over those of all its projects.
func TestBenchGrowthUnitsTasks(t *testing.T) {
	r, seed := benchRig(t)
	ctx := tenanttest.Enter(t, t.Context(), tenantID)
	l := assembly.NewLedger(r.DB, r.Ledger)
	for _, projects := range [][]*benchProject{seed.projects[:1], seed.projects} {
		var units, tasks []ids.ItemID
		for _, p := range projects {
			units = append(units, benchIDs(p.open, func(u *benchUnit) ids.ItemID { return u.id })...)
			tasks = append(tasks, benchIDs(p.openTasks, func(task *benchTask) ids.ItemID { return task.id })...)
		}
		unitsMean, _, err := benchTimed(benchReads, func(int) error {
			v, readErr := l.Units(ctx, nil, units)
			if readErr == nil && len(v) != len(units) {
				readErr = fmt.Errorf("%d values for %d units", len(v), len(units))
			}
			return readErr
		})
		if err != nil {
			t.Fatalf("reading the units of %d projects: %v", len(projects), err)
		}
		tasksMean, _, err := benchTimed(benchReads, func(int) error {
			v, readErr := l.Tasks(ctx, nil, tasks)
			if readErr == nil && len(v) != len(tasks) {
				readErr = fmt.Errorf("%d values for %d tasks", len(v), len(tasks))
			}
			return readErr
		})
		if err != nil {
			t.Fatalf("reading the tasks of %d projects: %v", len(projects), err)
		}
		t.Logf("%d projects: Units over %d units %v per call, Tasks over %d tasks %v per call, mean of %d calls",
			len(projects), len(units), unitsMean, len(tasks), tasksMean, benchReads)
	}
}

// growBench adds units under the open tasks of the seed's projects, one
// CreateItems per project, until the tenant has open items that have not
// ended, and logs how long that took. It fails t when the tenant already has
// that many or a write fails.
func growBench(t *testing.T, w *benchWriter, seed *benchSeed, open int) {
	t.Helper()
	need := open - benchItemCount(t, w.ctx, w.r, benchOpen)
	if need <= 0 {
		t.Fatalf("the seed has %d open items, want fewer than %d", open-need, open)
	}
	start, writes := time.Now(), w.writes
	for i, p := range seed.projects {
		share := need / len(seed.projects)
		if i < need%len(seed.projects) {
			share++
		}
		c := port.CreateItems{Project: p.id, By: engine}
		for n := range share {
			ref := fmt.Sprintf("growth-unit-%d", n+1)
			c.Units = append(c.Units, port.NewUnit{
				Ref: ref, Task: port.ItemRef{ID: p.openTasks[n%len(p.openTasks)].id}, Title: "Unit " + ref,
				Priority: port.PriorityNormal,
			})
		}
		if err := w.batch(func(b *benchTx) { b.write(c) }); err != nil {
			t.Fatalf("adding units to %s: %v", p.id, err)
		}
	}
	if got := benchItemCount(t, w.ctx, w.r, benchOpen); got != open {
		t.Fatalf("open items after adding units: %d, want %d", got, open)
	}
	t.Logf("adding %d units in %d ledger writes took %v", need, w.writes-writes, time.Since(start).Round(time.Millisecond))
}

// benchOpen selects the items of every kind that have not ended, the items the
// cycle check reads.
var benchOpen = ledger.ItemFilter{Ended: ptr(false)}

// benchItemCount returns how many items of the tenant f selects.
func benchItemCount(t *testing.T, ctx context.Context, r rig, f ledger.ItemFilter) int {
	t.Helper()
	f.Limit = 1
	page, err := r.Ledger.ListItems(ctx, nil, f)
	if err != nil {
		t.Fatalf("counting the items: %v", err)
	}
	return page.Total
}

// benchTimed runs op n times, with 0 to n-1, and returns the mean and the
// longest time of a run, or the first error.
func benchTimed(n int, op func(i int) error) (mean, most time.Duration, err error) {
	var total time.Duration
	for i := range n {
		start := time.Now()
		if err = op(i); err != nil {
			return 0, 0, err
		}
		d := time.Since(start)
		total, most = total+d, max(most, d)
	}
	return (total / time.Duration(n)).Round(time.Microsecond), most.Round(time.Microsecond), nil
}
