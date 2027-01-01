package query

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// TestUnavailablePeriodsOverlap checks that UnavailablePeriods selects open
// and closed periods by overlap with the half-open range, that a period
// touching an edge from outside is left out, and that only an empty target
// selects the project-level pauses.
func TestUnavailablePeriodsOverlap(t *testing.T) {
	f := newFixture(t)
	period := func(target string, reason train.UnavailableReason, start, end int) train.UnavailablePeriod {
		p := train.UnavailablePeriod{Project: projA, Target: target, Reason: reason, Start: minutes(start)}
		if end >= 0 {
			p.End = minutes(end)
		}
		return p
	}
	brokenEarly := period("main", train.UnavailableBroken, 10, 20)
	full := period("main", train.UnavailableFull, 20, 30)
	missing := period("dev", train.UnavailableMissing, 5, -1)
	paused := period("", train.UnavailablePaused, 25, 35)
	brokenLate := period("main", train.UnavailableBroken, 40, -1)
	var records []any
	for _, p := range []train.UnavailablePeriod{brokenEarly, full, missing, paused, brokenLate} {
		records = append(records, store.PeriodRecord{Project: p.Project, Target: p.Target, Reason: p.Reason, StartedAt: p.Start, EndedAt: p.End})
	}
	records = append(records, store.PeriodRecord{Project: projB, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(0)})
	f.put(f.first, records...)

	none := time.Time{}
	for _, c := range []struct {
		name         string
		target       string
		since, until time.Time
		want         []train.UnavailablePeriod
	}{
		{"everything", "", none, none, []train.UnavailablePeriod{missing, brokenEarly, full, paused, brokenLate}},
		{"range", "", minutes(20), minutes(40), []train.UnavailablePeriod{missing, full, paused}},
		{"target", "main", none, none, []train.UnavailablePeriod{brokenEarly, full, brokenLate}},
		{"since only", "", minutes(30), none, []train.UnavailablePeriod{missing, paused, brokenLate}},
		{"until only", "", none, minutes(10), []train.UnavailablePeriod{missing}},
	} {
		got, err := f.queries.UnavailablePeriods(f.first, nil, train.Filter{Project: projA, Target: c.target, Since: c.since, Until: c.until})
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		checkEqual(t, c.name, got, c.want)
	}
	if got, err := f.queries.UnavailablePeriods(f.second, nil, train.Filter{Project: projA}); err != nil || len(got) != 0 {
		t.Errorf("other tenant: UnavailablePeriods = %v, %v; want none", got, err)
	}
}
