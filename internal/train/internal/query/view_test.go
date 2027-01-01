package query

import (
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// TestNewRequiresSnapshots checks that New refuses a Config without
// snapshots and names each missing field.
func TestNewRequiresSnapshots(t *testing.T) {
	s := newFixture(t).store
	if q, err := New(Config{Store: s}); q != nil || !errors.Is(err, errNilSnapshots) || errors.Is(err, errNilStore) {
		t.Errorf("New without Snapshots = %v, %v; want nil and an error naming Config.Snapshots only", q, err)
	}
	if _, err := New(Config{}); !errors.Is(err, errNilStore) || !errors.Is(err, errNilSnapshots) {
		t.Errorf("New(Config{}) error = %v, want one naming both fields", err)
	}
}

// landingScenario is main with a passed head whose landing is in flight, a
// checking segment, a failed one whose entry awaits an answer, a building
// entry and two queued ones, the later of priority.
func landingScenario() scenario {
	return scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main")},
		entries: []store.EntryRecord{
			state(projA, 1, train.EntryOnTrain),
			state(projA, 2, train.EntryOnTrain),
			with(state(projA, 3, train.EntryBuilding), func(e *store.EntryRecord) {
				e.Build = &store.Build{Segment: 5, Base: commit('4'), Step: train.ActionReplay, StepKey: "replay/3/5"}
			}),
			queued(projA, 4),
			with(queued(projA, 5), func(e *store.EntryRecord) { e.Priority = train.PriorityHigh }),
			with(state(projA, 6, train.EntryAwaitingAnswer), func(e *store.EntryRecord) { e.Report = 1 }),
		},
		segments: []store.SegmentRecord{
			with(onTrain(projA, 1, 1, 1, train.SegmentPassed, 2), func(g *store.SegmentRecord) { g.LandingKey = "ff/1" }),
			onTrain(projA, 2, 2, 2, train.SegmentChecking, 3),
			onTrain(projA, 4, 6, 3, train.SegmentFailed, 6),
		},
		reports: []store.ReportRecord{{
			Project: projA, Number: 1, Entry: 6, Segment: 4, Kind: train.ReportNeedsAuthor,
			Reason: train.ReasonCheckFailedRelated, IssuedAt: minutes(7),
		}},
		actions: []store.ActionRecord{action(projA, "ff/1", train.ActionFastForward, "main", 1, 8)},
	}
}

// failureScenario is main with a failed head whose entry awaits an answer,
// a passed segment behind it and a queued entry, and rel broken since minute
// 9 with a queued entry.
func failureScenario() scenario {
	return scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main"), with(target(projA, "rel"), func(r *store.TargetRecord) {
			r.Broken, r.FailingCommit = true, commit('9')
		})},
		entries: []store.EntryRecord{
			with(state(projA, 1, train.EntryAwaitingAnswer), func(e *store.EntryRecord) { e.Report = 1 }),
			state(projA, 2, train.EntryOnTrain),
			queued(projA, 3),
			on("rel", queued(projA, 7)),
		},
		segments: []store.SegmentRecord{
			onTrain(projA, 1, 1, 1, train.SegmentFailed, 1),
			onTrain(projA, 2, 2, 2, train.SegmentPassed, 2),
		},
		reports: []store.ReportRecord{{
			Project: projA, Number: 1, Entry: 1, Segment: 1, Kind: train.ReportNeedsAuthor,
			Reason: train.ReasonCheckFailedRelated, IssuedAt: minutes(4),
		}},
		periods: []store.PeriodRecord{{Project: projA, Target: "rel", Reason: train.UnavailableBroken, StartedAt: minutes(9)}},
	}
}

// entryIn returns the entry of b with the given id.
func entryIn(t *testing.T, b train.BranchView, id train.EntryID) train.EntryView {
	t.Helper()
	i := slices.IndexFunc(b.Entries, func(e train.EntryView) bool { return e.ID == id })
	if i < 0 {
		t.Fatalf("branch %s has no entry %s", b.Target, id)
	}
	return b.Entries[i]
}

// TestTrainView checks the branch fields, the order of the train and of the
// entries, the next base and the waits of a landing and of a failure.
func TestTrainView(t *testing.T) {
	t.Run("landing", func(t *testing.T) {
		f := newFixture(t)
		f.seed(f.first, landingScenario())
		v, err := f.queries.TrainView(f.first, nil, projA)
		if err != nil || len(v.Branches) != 1 {
			t.Fatalf("TrainView = %+v, %v; want one branch", v, err)
		}
		b := v.Branches[0]
		checkEqual(t, "branch fields", []any{v.Project, v.Paused, v.Sandbox, b.Target, b.Tip, b.Exists, b.Broken, b.LastPassed, b.NextBase},
			[]any{projA, false, (*train.SandboxCondition)(nil), "main", commit('0'), true, false, commit('0'), commit('4')})
		checkEqual(t, "train", segmentIDs(b.Train), []train.SegmentID{"1", "2", "4"})
		checkEqual(t, "entries", entryIDs(b.Entries), []train.EntryID{"1", "2", "3", "5", "4", "6"})
		checkWaits(t, "head segment", b.Train[0].Waits, []train.Wait{
			{On: train.WaitOnAction, Action: "ff/1", ActionKind: train.ActionFastForward, Since: minutes(8)},
		})
		checkWaits(t, "checking segment", b.Train[1].Waits, []train.Wait{{On: train.WaitOnCheck, Since: minutes(3)}})
		checkWaits(t, "failed segment", b.Train[2].Waits, []train.Wait{{On: train.WaitOnOwnUnit, Unit: unitOf(6), Since: minutes(7)}})
		checkWaits(t, "on the train", entryIn(t, b, "1").Waits, []train.Wait{{On: train.WaitOnSegment, Segment: "1", Since: minutes(1)}})
		checkWaits(t, "building", entryIn(t, b, "3").Waits, []train.Wait{{On: train.WaitOnBuild, Since: minutes(3)}})
		head := entryIn(t, b, "5")
		checkWaits(t, "queue head", head.Waits, []train.Wait{
			{On: train.WaitOnUnitAhead, Unit: unitOf(3), Since: minutes(5)},
			{On: train.WaitOnSegment, Segment: "4", Since: minutes(5)},
		})
		checkEqual(t, "queue head", []any{head.QueuePosition, head.Waiting},
			[]any{1, &train.Waiting{Kind: train.WaitingHead, Behind: unitOf(3), Since: minutes(5)}})
		second := entryIn(t, b, "4")
		checkEqual(t, "second in the queue", []any{second.QueuePosition, second.Waiting, second.Waits},
			[]any{
				2, &train.Waiting{Kind: train.WaitingHead, Behind: unitOf(5), Since: minutes(4)},
				[]train.Wait{{On: train.WaitOnUnitAhead, Unit: unitOf(5), Since: minutes(4)}},
			})
		answering := entryIn(t, b, "6")
		checkEqual(t, "awaiting an answer", []any{answering.Waiting, answering.OpenReport != nil},
			[]any{&train.Waiting{Kind: train.WaitingAnswer, Since: minutes(7)}, true})
	})
	t.Run("failure", func(t *testing.T) {
		f := newFixture(t)
		f.seed(f.first, failureScenario())
		v, err := f.queries.TrainView(f.first, nil, projA)
		if err != nil || len(v.Branches) != 2 {
			t.Fatalf("TrainView = %+v, %v; want two branches", v, err)
		}
		main, rel := v.Branches[0], v.Branches[1]
		checkEqual(t, "entries of main", entryIDs(main.Entries), []train.EntryID{"2", "3", "1"})
		checkWaits(t, "passed behind the failed", main.Train[1].Waits, []train.Wait{{On: train.WaitOnSegment, Segment: "1", Since: minutes(2)}})
		checkEqual(t, "head behind the failed", entryIn(t, main, "3").Waiting,
			&train.Waiting{Kind: train.WaitingFailedSegment, Since: minutes(3)})
		checkEqual(t, "rel", []any{rel.Target, rel.Broken, rel.FailedCommit, rel.BrokenSince, rel.NextBase, rel.Train},
			[]any{"rel", true, commit('9'), minutes(9), commit('0'), []train.SegmentView(nil)})
		checkEqual(t, "queued on rel", entryIn(t, rel, "7").Waits, []train.Wait{{On: train.WaitOnTargetBroken, Since: minutes(9)}})
	})
}

// TestBlockerCounts checks the three places a held entry blocks from, the
// segments and entries behind it, land-as-landed entries waiting on its
// segment counted, and since as stored.
func TestBlockerCounts(t *testing.T) {
	f := newFixture(t)
	held := func(e store.EntryRecord, at int) store.EntryRecord {
		e.Held, e.HeldAt, e.BlockingSince = true, minutes(at), minutes(at+1)
		return e
	}
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main"), target(projA, "rel"), target(projA, "dev")},
		entries: []store.EntryRecord{
			held(state(projA, 1, train.EntryOnTrain), 10),
			state(projA, 2, train.EntryOnTrain),
			state(projA, 3, train.EntryOnTrain),
			with(queued(projA, 4), func(e *store.EntryRecord) { e.LandAsLandedBase = commit('1') }),
			queued(projA, 5),
			on("rel", held(with(state(projA, 6, train.EntryBuilding), func(e *store.EntryRecord) {
				e.Build = &store.Build{Segment: 9, Step: train.ActionReplay, StepKey: "replay/6/9"}
			}), 20)),
			on("rel", queued(projA, 7)),
			on("dev", held(queued(projA, 8), 30)),
			on("dev", queued(projA, 9)),
		},
		segments: []store.SegmentRecord{
			onTrain(projA, 1, 1, 1, train.SegmentPassed, 1),
			onTrain(projA, 2, 2, 2, train.SegmentAwaitingCheck, 2),
			onTrain(projA, 3, 3, 3, train.SegmentChecking, 3),
		},
	})
	v, err := f.queries.TrainView(f.first, nil, projA)
	if err != nil || len(v.Branches) != 3 {
		t.Fatalf("TrainView = %+v, %v; want three branches", v, err)
	}
	want := map[string][]train.Blocker{
		"dev":  {{Unit: unitOf(8), Place: train.BlockerQueueHead, Since: minutes(31), EntriesBehind: 1}},
		"main": {{Unit: unitOf(1), Place: train.BlockerOnTrain, Since: minutes(11), SegmentsBehind: 2, EntriesBehind: 2}},
		"rel":  {{Unit: unitOf(6), Place: train.BlockerBuildSlot, Since: minutes(21), EntriesBehind: 1}},
	}
	for _, b := range v.Branches {
		checkEqual(t, b.Target+" blockers", b.Blockers, want[b.Target])
	}
}

// TestLastLandedPerBranch checks that each branch names the entry recorded
// landed at the newest update of its tip, with its landed segment or as
// landed, and none when no entry landed.
func TestLastLandedPerBranch(t *testing.T) {
	f := newFixture(t)
	landed := func(e store.EntryRecord, at int, update int64) store.EntryRecord {
		e.State, e.EndedAt, e.LandedTipUpdate = train.EntryLanded, minutes(at), update
		return e
	}
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "dev"), target(projA, "main"), target(projA, "rel")},
		entries: []store.EntryRecord{
			landed(queued(projA, 1), 9, 2),
			landed(queued(projA, 2), 5, 1),
			on("rel", landed(with(queued(projA, 3), func(e *store.EntryRecord) { e.LandAsLandedBase = commit('7') }), 4, 1)),
		},
		segments: []store.SegmentRecord{
			onTrain(projA, 1, 1, 0, train.SegmentLanded, 9),
			onTrain(projA, 2, 2, 0, train.SegmentLanded, 5),
			with(onTrain(projA, 3, 3, 0, train.SegmentVoided, 3), func(g *store.SegmentRecord) {
				g.Target, g.VoidReason = "rel", train.VoidAnswered
			}),
		},
	})
	v, err := f.queries.TrainView(f.first, nil, projA)
	if err != nil || len(v.Branches) != 3 {
		t.Fatalf("TrainView = %+v, %v; want three branches", v, err)
	}
	checkEqual(t, "last landed", []*train.Landing{v.Branches[0].LastLanded, v.Branches[1].LastLanded, v.Branches[2].LastLanded},
		[]*train.Landing{
			nil,
			{Unit: unitOf(1), Approval: approvalOf(1), Segment: "1", At: minutes(9)},
			{Unit: unitOf(3), Approval: approvalOf(3), At: minutes(4), AsLanded: true},
		})
}

// TestUnknownProjectEmpty checks that a project the train has never seen
// gives empty views, and Entry ErrUnitNotSubmitted.
func TestUnknownProjectEmpty(t *testing.T) {
	f := newFixture(t)
	f.seed(f.first, landingScenario())
	v, err := f.queries.TrainView(f.first, nil, projB)
	checkEqual(t, "TrainView", []any{v, err}, []any{train.TrainView{Project: projB}, nil})
	if _, err = f.queries.Entry(f.first, nil, projB, unitOf(1)); !errors.Is(err, train.ErrUnitNotSubmitted) {
		t.Errorf("Entry error = %v, want ErrUnitNotSubmitted", err)
	}
	history, err := f.queries.SegmentHistory(f.first, nil, projB, unitOf(1))
	checkEqual(t, "SegmentHistory", []any{len(history), err}, []any{0, nil})
	recent, err := f.queries.RecentEntries(f.first, nil, projB, minutes(0))
	checkEqual(t, "RecentEntries", []any{len(recent), err}, []any{0, nil})
	entries, err := f.queries.EntriesByID(f.first, nil, projB, []train.EntryID{"1"})
	checkEqual(t, "EntriesByID", []any{len(entries), err}, []any{0, nil})
	segments, err := f.queries.Segments(f.first, nil, projB, []train.SegmentID{"1"})
	checkEqual(t, "Segments", []any{len(segments), err}, []any{0, nil})
}

// TestTrainViewIdleProject checks that a project with no entry and no
// segment still gives each branch its next base and, for a broken one, the
// start of its open broken period.
func TestTrainViewIdleProject(t *testing.T) {
	f := newFixture(t)
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{with(target(projA, "main"), func(r *store.TargetRecord) {
			r.Tip, r.Broken, r.FailingCommit = commit('7'), true, commit('9')
		})},
		periods: []store.PeriodRecord{{Project: projA, Target: "main", Reason: train.UnavailableBroken, StartedAt: minutes(9)}},
	})
	v, err := f.queries.TrainView(f.first, nil, projA)
	if err != nil || len(v.Branches) != 1 {
		t.Fatalf("TrainView = %+v, %v; want one branch", v, err)
	}
	b := v.Branches[0]
	checkEqual(t, "idle branch", []any{b.Broken, b.BrokenSince, b.NextBase}, []any{true, minutes(9), commit('7')})
}
