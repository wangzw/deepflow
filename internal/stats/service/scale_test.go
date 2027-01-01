//go:build deepcheck

package service_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

// allHistory scripts 50 projects with 4 tasks of 4 units each, 1,000 items in
// all, and 10,000 runs over a year, every 100th still running. It returns the
// number of finished runs.
func allHistory(tb testing.TB) (*rig, int64) {
	tb.Helper()
	const projects, tasks, units, runs = 50, 4, 4, 10_000
	r := newRig(tb, today)
	type owner struct {
		project    ids.ProjectID
		task, unit ids.ItemID
	}
	var owners []owner
	for p := range projects {
		pid := ids.ProjectID(fmt.Sprintf("p%02d", p))
		r.AddProject(tally.ProjectFact{ID: pid, Name: fmt.Sprintf("project %d", p)})
		for t := range tasks {
			tid := ids.ItemID(fmt.Sprintf("%s-t%d", pid, t))
			r.AddItem(tally.ItemFact{ID: tid, Kind: tally.ItemTask, Project: pid})
			for u := range units {
				uid := ids.ItemID(fmt.Sprintf("%s-u%d", tid, u))
				r.AddItem(tally.ItemFact{ID: uid, Kind: tally.ItemUnit, Project: pid, Task: tid})
				owners = append(owners, owner{pid, tid, uid})
			}
		}
	}
	var done int64
	for i := range runs {
		o := owners[i%len(owners)]
		id := ids.RunID(fmt.Sprintf("r%05d", i))
		if i%100 == 99 {
			r.AddRun(live(id, tally.KindEngineer, o.project, o.unit, today.Add(-time.Hour)))
			continue
		}
		ended := today.AddDate(0, 0, -(i % 365))
		var f tally.RunFact
		switch i % 6 {
		case 0:
			f = finished(id, tally.KindEngineer, o.project, o.unit, ended, 5)
		case 1:
			f = finished(id, tally.KindReviewer, o.project, o.unit, ended, 3)
		case 2:
			f = finished(id, tally.KindArchitect, o.project, o.task, ended, 2)
		case 3:
			f = finished(id, tally.KindDispatcher, o.project, "", ended, 1)
		case 4:
			f = finished(id, tally.KindAssistant, o.project, "", ended, 1)
		default:
			f = finished(id, tally.KindAssistant, "", "", ended, 1)
		}
		r.AddRun(f)
		done++
	}
	return r, done
}

// TestServiceAllHistoryScale checks that the service scope over all history of
// the large fixture counts every finished run within 5 seconds.
func TestServiceAllHistoryScale(t *testing.T) {
	r, done := allHistory(t)
	ctx := tenantCtx(t)
	start := time.Now()
	res, err := r.svc.Usage(ctx, nil, stats.ServiceScope(), nil)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	if res.Summary.Total.Runs != done {
		t.Errorf("total runs = %d, want %d", res.Summary.Total.Runs, done)
	}
	if elapsed > 5*time.Second {
		t.Errorf("the call took %v, want at most 5s", elapsed)
	}
	t.Logf("service scope over %d runs took %v", done, elapsed)
}

// BenchmarkServiceAllHistory measures the service scope over all history of
// the large fixture.
func BenchmarkServiceAllHistory(b *testing.B) {
	r, _ := allHistory(b)
	ctx := tenantCtx(b)
	for b.Loop() {
		if _, err := r.svc.Usage(ctx, nil, stats.ServiceScope(), nil); err != nil {
			b.Fatal(err)
		}
	}
}
