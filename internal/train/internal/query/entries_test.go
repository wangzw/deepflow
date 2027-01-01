package query

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// ofUnit gives e the unit of entry seq.
func ofUnit(seq int64, e store.EntryRecord) store.EntryRecord {
	e.Unit = unitOf(seq)
	return e
}

// endedAs is e ended in state s at minute at.
func endedAs(e store.EntryRecord, s train.EntryState, at int) store.EntryRecord {
	e.State, e.EndedAt = s, minutes(at)
	return e
}

// TestItemView checks Entry: the unit's latest entry with its open report,
// its segments oldest first and their waits, the base wait with its held
// units, unmet dependencies with their steps, the queue position, and
// ErrUnitNotSubmitted for a unit without an entry.
func TestItemView(t *testing.T) {
	f := newFixture(t)
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main")},
		entries: []store.EntryRecord{
			with(endedAs(queued(projA, 1), train.EntryLanded, 1), func(e *store.EntryRecord) { e.LandedTipUpdate = 1 }),
			with(state(projA, 2, train.EntryOnTrain), func(e *store.EntryRecord) { e.Held, e.HeldAt = true, minutes(2) }),
			ofUnit(1, with(state(projA, 5, train.EntryAwaitingAnswer), func(e *store.EntryRecord) { e.Report = 3 })),
			with(queued(projA, 6), func(e *store.EntryRecord) { e.LandAsLandedBase = commit('3') }),
			with(queued(projA, 7), func(e *store.EntryRecord) {
				e.Dependencies = []train.Dependency{{Unit: unitOf(60), Until: train.StepBoarded}}
			}),
		},
		segments: []store.SegmentRecord{
			onTrain(projA, 1, 1, 0, train.SegmentLanded, 1),
			with(onTrain(projA, 2, 5, 0, train.SegmentVoided, 4), func(g *store.SegmentRecord) { g.VoidReason = train.VoidCascaded }),
			onTrain(projA, 3, 2, 1, train.SegmentPassed, 3),
			onTrain(projA, 4, 5, 2, train.SegmentFailed, 5),
		},
		reports: []store.ReportRecord{{
			Project: projA, Number: 3, Entry: 5, Segment: 4, Kind: train.ReportNeedsAuthor,
			Reason: train.ReasonCheckFailedRelated, IssuedAt: minutes(8),
		}},
	})
	latest, err := f.queries.Entry(f.first, nil, projA, unitOf(1))
	if err != nil || latest.OpenReport == nil || len(latest.Segments) != 2 {
		t.Fatalf("Entry(unit 1) = %+v, %v; want an open report and two segments", latest, err)
	}
	checkEqual(t, "latest entry", []any{latest.ID, latest.OpenReport.Number, latest.Waiting, latest.Segment, segmentIDs(latest.Segments)},
		[]any{
			train.EntryID("5"), train.ReportNumber(3), &train.Waiting{Kind: train.WaitingAnswer, Since: minutes(8)},
			train.SegmentID("4"),
			[]train.SegmentID{"2", "4"},
		})
	checkWaits(t, "entry awaiting an answer", latest.Waits, []train.Wait{{On: train.WaitOnOwnUnit, Unit: unitOf(1), Since: minutes(8)}})
	checkWaits(t, "voided segment", latest.Segments[0].Waits, nil)
	checkWaits(t, "failed segment", latest.Segments[1].Waits, []train.Wait{{On: train.WaitOnOwnUnit, Unit: unitOf(1), Since: minutes(8)}})

	base, err := f.queries.Entry(f.first, nil, projA, unitOf(6))
	if err != nil {
		t.Fatalf("Entry(unit 6): %v", err)
	}
	checkEqual(t, "entry waiting for its base", []any{base.QueuePosition, base.BaseWait, base.UnmetDependencies, base.Waits},
		[]any{1, &train.BaseWait{Base: commit('3'), HeldUnits: []ids.ItemID{unitOf(2)}}, []train.Dependency(nil), []train.Wait{
			{On: train.WaitOnSegment, Segment: "3", Since: minutes(6)},
			{On: train.WaitOnHeldInBase, Unit: unitOf(2), Since: minutes(6)},
		}})
	dependent, err := f.queries.Entry(f.first, nil, projA, unitOf(7))
	if err != nil {
		t.Fatalf("Entry(unit 7): %v", err)
	}
	checkEqual(t, "entry with an unmet dependency", []any{dependent.QueuePosition, dependent.UnmetDependencies, dependent.Waiting},
		[]any{2, []train.Dependency{{Unit: unitOf(60), Until: train.StepBoarded}}, &train.Waiting{Kind: train.WaitingDependency, Since: minutes(7)}})
	if _, err := f.queries.Entry(f.first, nil, projA, unitOf(99)); !errors.Is(err, train.ErrUnitNotSubmitted) {
		t.Errorf("Entry of a unit without an entry: err = %v, want ErrUnitNotSubmitted", err)
	}
}

// TestRecentEntries checks that RecentEntries gives the unfinished entries,
// an alighted one whose step still runs with that action as its wait, and
// each unit's latest ended entry from endedSince on, each once in Seq order.
func TestRecentEntries(t *testing.T) {
	f := newFixture(t)
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main")},
		entries: []store.EntryRecord{
			queued(projA, 1),
			with(state(projA, 2, train.EntryAlighted), func(e *store.EntryRecord) {
				e.Build = &store.Build{Segment: 4, Step: train.ActionReplay, StepKey: "replay/2/4"}
			}),
			endedAs(queued(projA, 3), train.EntryLanded, 3),
			endedAs(queued(projA, 4), train.EntryLanded, 2),
			ofUnit(3, endedAs(queued(projA, 5), train.EntryAlighted, 6)),
		},
		actions: []store.ActionRecord{action(projA, "replay/2/4", train.ActionReplay, "main", 2, 2)},
	})
	for _, c := range []struct {
		since time.Time
		want  []train.EntryID
	}{
		{time.Time{}, []train.EntryID{"1", "2", "4", "5"}},
		{minutes(2), []train.EntryID{"1", "2", "4", "5"}},
		{minutes(3), []train.EntryID{"1", "2", "5"}},
		{minutes(7), []train.EntryID{"1", "2"}},
	} {
		got, err := f.queries.RecentEntries(f.first, nil, projA, c.since)
		if err != nil {
			t.Fatalf("RecentEntries(%v): %v", c.since, err)
		}
		checkEqual(t, fmt.Sprintf("RecentEntries(%v)", c.since), entryIDs(got), c.want)
		if len(got) > 1 {
			checkWaits(t, "alighted with a step in flight", got[1].Waits, []train.Wait{
				{On: train.WaitOnAction, Action: "replay/2/4", ActionKind: train.ActionReplay, Since: minutes(2)},
			})
		}
	}
}

// TestLookupsByID checks EntriesByID and Segments: unknown identifiers
// omitted, results in Seq and number order with the same content as the
// view, and a malformed identifier or more than 1000 refused.
func TestLookupsByID(t *testing.T) {
	f := newFixture(t)
	f.seed(f.first, landingScenario())
	view, err := f.queries.TrainView(f.first, nil, projA)
	if err != nil || len(view.Branches) != 1 || len(view.Branches[0].Train) != 3 {
		t.Fatalf("TrainView = %+v, %v; want main with three segments", view, err)
	}
	entries, err := f.queries.EntriesByID(f.first, nil, projA, []train.EntryID{"6", "1", "99"})
	if err != nil {
		t.Fatalf("EntriesByID: %v", err)
	}
	checkEqual(t, "EntriesByID", entries, []train.EntryView{entryIn(t, view.Branches[0], "1"), entryIn(t, view.Branches[0], "6")})
	segments, err := f.queries.Segments(f.first, nil, projA, []train.SegmentID{"4", "1", "99"})
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	checkEqual(t, "Segments", segments, []train.SegmentView{view.Branches[0].Train[0], view.Branches[0].Train[2]})

	many := make([]train.EntryID, 1001)
	for i := range many {
		many[i] = store.EntryIDOf(int64(i + 1))
	}
	manySegments := make([]train.SegmentID, 1001)
	for i := range manySegments {
		manySegments[i] = store.SegmentIDOf(int64(i + 1))
	}
	for name, run := range map[string]func() error{
		"entry 01":      func() error { _, err := f.queries.EntriesByID(f.first, nil, projA, []train.EntryID{"01"}); return err },
		"1001 entries":  func() error { _, err := f.queries.EntriesByID(f.first, nil, projA, many); return err },
		"segment x":     func() error { _, err := f.queries.Segments(f.first, nil, projA, []train.SegmentID{"x"}); return err },
		"1001 segments": func() error { _, err := f.queries.Segments(f.first, nil, projA, manySegments); return err },
	} {
		if err := run(); !errors.Is(err, train.ErrInvalidRequest) {
			t.Errorf("%s: err = %v, want ErrInvalidRequest", name, err)
		}
	}
}
