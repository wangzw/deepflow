package query

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// waitsScenarios are two projects whose entries and segments between them
// wait for every kind of thing: projA with main, rel broken since minute 10
// and new missing since minute 11; projB paused with its sandbox refused.
func waitsScenarios() (scenario, scenario) {
	held := func(e store.EntryRecord) store.EntryRecord {
		e.Held, e.HeldAt = true, e.StateSince
		return e
	}
	building := func(e store.EntryRecord, segment int64, step train.ActionKind, key ids.IdempotencyKey) store.EntryRecord {
		e.Build = &store.Build{Segment: segment, Step: step, StepKey: key}
		return e
	}
	a := scenario{
		project: projA,
		targets: []store.TargetRecord{
			target(projA, "main"),
			with(target(projA, "new"), func(r *store.TargetRecord) { r.Tip, r.TargetExists = "", false }),
			with(target(projA, "rel"), func(r *store.TargetRecord) { r.Broken = true }),
		},
		entries: []store.EntryRecord{
			held(state(projA, 1, train.EntryOnTrain)),
			state(projA, 2, train.EntryOnTrain),
			state(projA, 3, train.EntryOnTrain),
			building(state(projA, 4, train.EntryBuilding), 8, train.ActionReplay, "replay/4/8"),
			with(queued(projA, 5), func(e *store.EntryRecord) {
				e.Dependencies = []train.Dependency{{Unit: unitOf(50), Until: train.StepLanded}}
			}),
			with(queued(projA, 6), func(e *store.EntryRecord) { e.LandAsLandedBase = commit('1') }),
			queued(projA, 7),
			with(state(projA, 8, train.EntryAwaitingAnswer), func(e *store.EntryRecord) { e.Report = 2 }),
			on("rel", held(building(state(projA, 9, train.EntryBuilding), 9, train.ActionBasicCheck, "basic/9"))),
			on("rel", queued(projA, 10)),
			on("new", queued(projA, 11)),
		},
		segments: []store.SegmentRecord{
			onTrain(projA, 1, 1, 1, train.SegmentPassed, 1),
			onTrain(projA, 2, 2, 2, train.SegmentChecking, 2),
			onTrain(projA, 3, 3, 3, train.SegmentAwaitingCheck, 3),
		},
		reports: []store.ReportRecord{{
			Project: projA, Number: 2, Entry: 8, Kind: train.ReportNeedsJudgement,
			Reason: train.ReasonLocalStepFailures, IssuedAt: minutes(8),
		}},
		actions: []store.ActionRecord{
			with(action(projA, "push/4/8", train.ActionPush, "main", 4, 4), func(r *store.ActionRecord) {
				r.Attempts, r.FirstFailedAt, r.BlockedClass, r.LastError = 1, minutes(5), train.BlockedOther, "failed"
			}),
			action(projA, "basic/9", train.ActionBasicCheck, "rel", 9, 9),
		},
		periods: []store.PeriodRecord{
			{Project: projA, Target: "rel", Reason: train.UnavailableBroken, StartedAt: minutes(10)},
			{Project: projA, Target: "new", Reason: train.UnavailableMissing, StartedAt: minutes(11)},
		},
		adjust: func(states []core.State) {
			for i := range states {
				states[i].Branch.Missing = states[i].Branch.Name == "new"
			}
		},
	}
	b := scenario{
		project: projB,
		paused:  minutes(12),
		sandbox: &store.SandboxRecord{Cause: train.SandboxMountRejected, Directory: "/work/p"},
		targets: []store.TargetRecord{target(projB, "main")},
		entries: []store.EntryRecord{queued(projB, 21)},
		adjust:  func(states []core.State) { states[0].YieldPreparation = &core.YieldPreparation{} },
	}
	return a, b
}

// TestEntryWaitsMapping checks the waits converted from the core's: every
// WaitOn produced, own-unit edges on held and answering entries and on their
// segments, an action's since and kind from its record, a building entry's
// blocked action with its id in BlockedActions, the unmet dependencies and
// the held units of a base.
func TestEntryWaitsMapping(t *testing.T) {
	f := newFixture(t)
	a, b := waitsScenarios()
	f.seed(f.first, a)
	f.seed(f.first, b)
	entries := map[train.EntryID]train.EntryView{}
	produced := map[train.WaitOn]bool{}
	for project, prefix := range map[ids.ProjectID]string{projA: "a", projB: "b"} {
		v, err := f.queries.TrainView(f.first, nil, project)
		if err != nil {
			t.Fatalf("TrainView(%s): %v", project, err)
		}
		for _, br := range v.Branches {
			for _, e := range br.Entries {
				entries[train.EntryID(prefix+string(e.ID))] = e
				for _, w := range e.Waits {
					produced[w.On] = true
				}
			}
			for _, g := range br.Train {
				for _, w := range g.Waits {
					produced[w.On] = true
				}
				if g.ID == "1" {
					checkWaits(t, "held segment", g.Waits, []train.Wait{{On: train.WaitOnOwnUnit, Unit: unitOf(1), Since: minutes(1)}})
				}
			}
		}
	}
	blocked, err := f.queries.BlockedActions(f.first, nil, projA)
	if err != nil || len(blocked) != 1 {
		t.Fatalf("BlockedActions = %+v, %v; want one", blocked, err)
	}
	want := map[train.EntryID][]train.Wait{
		"a1":  {{On: train.WaitOnOwnUnit, Unit: unitOf(1), Since: minutes(1)}, {On: train.WaitOnSegment, Segment: "1", Since: minutes(1)}},
		"a4":  {{On: train.WaitOnBuild, Since: minutes(4)}, {On: train.WaitOnAction, Action: blocked[0].ID, ActionKind: train.ActionPush, Since: minutes(4)}},
		"a5":  {{On: train.WaitOnDependency, Unit: unitOf(50), Until: train.StepLanded, Since: minutes(5)}},
		"a6":  {{On: train.WaitOnSegment, Segment: "1", Since: minutes(6)}, {On: train.WaitOnHeldInBase, Unit: unitOf(1), Since: minutes(6)}},
		"a7":  {{On: train.WaitOnUnitAhead, Unit: unitOf(4), Since: minutes(7)}},
		"a8":  {{On: train.WaitOnOwnUnit, Unit: unitOf(8), Since: minutes(8)}},
		"a9":  {{On: train.WaitOnOwnUnit, Unit: unitOf(9), Since: minutes(9)}, {On: train.WaitOnAction, Action: "basic/9", ActionKind: train.ActionBasicCheck, Since: minutes(9)}},
		"a10": {{On: train.WaitOnTargetBroken, Since: minutes(10)}},
		"a11": {{On: train.WaitOnTargetMissing, Since: minutes(11)}},
		"b21": {{On: train.WaitOnPaused, Since: minutes(12)}, {On: train.WaitOnProjectSandbox}},
	}
	for id, w := range want {
		checkWaits(t, "entry "+string(id), entries[id].Waits, w)
	}
	checkEqual(t, "unmet dependencies", entries["a5"].UnmetDependencies, []train.Dependency{{Unit: unitOf(50), Until: train.StepLanded}})
	checkEqual(t, "base wait", entries["a6"].BaseWait, &train.BaseWait{Base: commit('1'), HeldUnits: []ids.ItemID{unitOf(1)}})
	checkEqual(t, "display reasons", []*train.Waiting{entries["a9"].Waiting, entries["a11"].Waiting, entries["b21"].Waiting, entries["a6"].Waiting}, []*train.Waiting{
		{Kind: train.WaitingHeld, Since: minutes(9)},
		{Kind: train.WaitingTargetMissing, Since: minutes(11)},
		{Kind: train.WaitingPaused, Since: minutes(12)},
		{Kind: train.WaitingBaseLanding, Since: minutes(6)},
	})
	all := []train.WaitOn{
		train.WaitOnUnitAhead, train.WaitOnDependency, train.WaitOnHeldInBase, train.WaitOnOwnUnit,
		train.WaitOnSegment, train.WaitOnAction, train.WaitOnBuild, train.WaitOnCheck, train.WaitOnCheckCapacity,
		train.WaitOnTargetBroken, train.WaitOnTargetMissing, train.WaitOnPaused, train.WaitOnProjectSandbox,
	}
	for _, on := range all {
		if !produced[on] {
			t.Errorf("no wait on %s produced", on)
		}
	}
	if len(produced) != len(all) {
		t.Errorf("produced %v, want exactly %v", produced, all)
	}
}

// TestCapacityOrderAcrossBranches checks that the claims of two branches are
// merged in the order CompareClaims gives, the first waiting for the check
// capacity and each other for the claim just ahead, with their positions.
func TestCapacityOrderAcrossBranches(t *testing.T) {
	f := newFixture(t)
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main"), target(projA, "rel")},
		entries: []store.EntryRecord{
			state(projA, 1, train.EntryOnTrain),
			on("rel", with(state(projA, 2, train.EntryOnTrain), func(e *store.EntryRecord) { e.Urgent = true })),
			on("rel", state(projA, 3, train.EntryOnTrain)),
			with(state(projA, 4, train.EntryOnTrain), func(e *store.EntryRecord) { e.Priority = train.PriorityHigh }),
			on("rel", state(projA, 5, train.EntryOnTrain)),
			state(projA, 6, train.EntryOnTrain),
		},
		segments: []store.SegmentRecord{
			onTrain(projA, 1, 1, 1, train.SegmentAwaitingCheck, 1),
			onTrain(projA, 2, 4, 2, train.SegmentAwaitingCheck, 2),
			onTrain(projA, 3, 6, 3, train.SegmentChecking, 3),
			with(onTrain(projA, 4, 2, 1, train.SegmentAwaitingCheck, 4), func(g *store.SegmentRecord) { g.Target, g.Urgent = "rel", true }),
			with(onTrain(projA, 5, 3, 2, train.SegmentAwaitingCheck, 5), func(g *store.SegmentRecord) { g.Target = "rel" }),
			with(onTrain(projA, 7, 5, 3, train.SegmentFailed, 7), func(g *store.SegmentRecord) { g.Target = "rel" }),
		},
		adjust: func(states []core.State) {
			for i := range states {
				for j := range states[i].Segments {
					states[i].Segments[j].RetryDue = states[i].Segments[j].ID == 7
				}
			}
		},
	})
	v, err := f.queries.TrainView(f.first, nil, projA)
	if err != nil {
		t.Fatalf("TrainView: %v", err)
	}
	type place struct {
		Position int
		Waits    []train.Wait
	}
	got := map[train.SegmentID]place{}
	for _, b := range v.Branches {
		for _, g := range b.Train {
			got[g.ID] = place{g.CheckQueuePosition, g.Waits}
		}
	}
	behind := func(id train.SegmentID, at int) []train.Wait {
		return []train.Wait{{On: train.WaitOnSegment, Segment: id, Since: minutes(at)}}
	}
	checkEqual(t, "capacity order", got, map[train.SegmentID]place{
		"4": {1, []train.Wait{{On: train.WaitOnCheckCapacity, Since: minutes(4)}}},
		"2": {2, behind("4", 2)},
		"1": {3, behind("2", 1)},
		"5": {4, behind("1", 5)},
		"7": {5, behind("5", 7)},
		"3": {0, []train.Wait{{On: train.WaitOnCheck, Since: minutes(3)}}},
	})
	looked, err := f.queries.Segments(f.first, nil, projA, []train.SegmentID{"7"})
	if err != nil || len(looked) != 1 || looked[0].CheckQueuePosition != 5 {
		t.Errorf("Segments(7) = %+v, %v; want position 5 as in the view", looked, err)
	}
	if !slices.Equal(segmentIDs(v.Branches[1].Train), []train.SegmentID{"4", "5", "7"}) {
		t.Errorf("rel train = %v, want 4, 5, 7", segmentIDs(v.Branches[1].Train))
	}
}
