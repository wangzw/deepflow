package plans

import (
	"fmt"
	"os"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/tablecheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// decideQueue returns the plan of the dispatcher queue's row input for in
// on s.
func decideQueue(t *testing.T, s *core.Snapshot, input core.TableInput, in core.Input) core.Plan {
	t.Helper()
	p, err := rules(t).Register(s, in, core.Route{Table: core.TableDispatcher, Input: input, Object: projectObject})
	if err != nil {
		t.Fatalf("row %s: %v", input, err)
	}
	return p
}

// conclusions returns the input of the dispatcher's plan check with the
// conclusions and the answers to the collation's constraint checks.
func conclusions(checks []core.ConstraintCheck, cs ...kinds.UnitConclusion) core.Input {
	in := coretest.Run(project, now, dispatcherRun, dispatcher, "", &kinds.DispatcherPlanCheck{Units: cs})
	in.Prepared = &core.Prepared{Checks: checks}
	return in
}

func conclude(unit ids.ItemID, v int, c kinds.PlanConclusion, explanation string, on ...ids.ItemID) kinds.UnitConclusion {
	return kinds.UnitConclusion{Unit: unit, Version: v, Conclusion: c, On: on, Explanation: explanation}
}

func runningEntry(batches ...int64) coretest.Option {
	return coretest.WithDispatcherEntry(core.DispatcherEntry{
		No: 5, Kind: flow.DispatcherCollation, Batches: batches, Since: hour(1), Running: true, Session: dispatcher,
	})
}

func endSession() []core.Action { return []core.Action{core.EndSessionAction(project, dispatcher)} }

// runDone is the write that records run's outcome as processed.
func runDone(run ids.RunID) core.FlowWrite { return core.DispatcherRunWrite{Run: run, Processed: true} }

func settledEntry(batches ...int64) core.FlowWrite {
	return core.DispatcherWrite{Entry: core.DispatcherEntry{
		No: 5, Kind: flow.DispatcherCollation, Batches: batches, Since: hour(1), Running: true, Session: dispatcher,
	}, Settled: true}
}

func wantActions(t *testing.T, got, want []core.Action) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("actions %+v, want %+v", got, want)
	}
}

// TestCollationConclusions checks how the dispatcher's conclusions are
// executed batch by batch: a batch whose adopted members all start or wait
// takes effect, any other fails.
func TestCollationConclusions(t *testing.T) {
	pending := func(registered int) coretest.UnitEdit {
		return versions(version(1, port.PlanVersionStatePending, hour(registered)))
	}
	units := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task), pending(1)),
		coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(task),
			versions(version(1, port.PlanVersionStateCurrent, hour(0)), version(2, port.PlanVersionStatePending, hour(2)))),
		coretest.WithUnit(unitC, flow.UnitPlanPending, coretest.OfTask(task), pending(1)),
		coretest.WithUnit(unitD, flow.UnitPlanPending, coretest.OfTask(task), pending(1)),
		coretest.WithUnit(unitE, flow.UnitPlanPending, coretest.OfTask(task), pending(3)),
	}
	batch1 := core.Batch{
		No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 2)},
		Notes: []core.MemberNote{depth(unitA, 1), depth(unitB, 2)},
	}
	batch2 := core.Batch{
		No: 2, Task: task, Stage: flow.BatchCollating,
		Members: []flow.BatchUnit{member(unitC, 1), member(unitD, 1), member(unitE, 1)},
		Notes:   []core.MemberNote{depth(unitC, 3), depth(unitD, 1), depth(unitE, 1)},
	}
	s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(batch1), coretest.WithBatch(batch2), runningEntry(1, 2))...)
	in := conclusions([]core.ConstraintCheck{{Key: core.CheckBatch(1)}},
		conclude(unitA, 1, kinds.PlanConclusionStart, ""),
		conclude(unitB, 2, kinds.PlanConclusionWait, "", unitC),
		kinds.UnitConclusion{Unit: unitC, Version: 1, Conclusion: kinds.PlanConclusionInsufficient, Missing: []string{"the API"}},
		conclude(unitD, 1, kinds.PlanConclusionMissingDependency, "needs the store"),
		conclude(unitE, 1, kinds.PlanConclusionConflict, "both define Foo", unitA),
	)
	got := decideQueue(t, s, inputCollated, in)
	passed := batch1
	passed.Stage = flow.BatchPassed
	passed.Notes = []core.MemberNote{
		{Unit: unitA, Depth: 1, Conclusion: kinds.PlanConclusionStart},
		{Unit: unitB, Depth: 2, Conclusion: kinds.PlanConclusionWait, On: []ids.ItemID{unitC}},
	}
	failedBatch := batch2
	failedBatch.Stage, failedBatch.Failed = flow.BatchFailed, []ids.ItemID{unitC, unitD, unitE}
	failedBatch.Notes = []core.MemberNote{
		{Unit: unitC, Depth: 3, Conclusion: kinds.PlanConclusionInsufficient, Missing: []string{"the API"}},
		{Unit: unitD, Depth: 1, Conclusion: kinds.PlanConclusionMissingDependency, Explanation: "needs the store"},
		{Unit: unitE, Depth: 1, Conclusion: kinds.PlanConclusionConflict, On: []ids.ItemID{unitA}, Explanation: "both define Foo"},
	}
	wantWrites(t, got.Ledger, got.Flow, []port.LedgerWrite{
		activate(unitA, 1),
		activate(unitB, 2),
		port.StartWait{Unit: unitB, On: unitC, By: engine(reasonWait)},
		failedEvent(unitC, 1, port.PlanFailureComparison, "insufficient"),
		failedEvent(unitD, 1, port.PlanFailureComparison, "missing_dependency: needs the store"),
		failedEvent(unitE, 1, port.PlanFailureComparison, "conflict: both define Foo"),
		port.PlaceHold{Item: unitE, Reason: string(flow.HoldDefinitionConflict), Counterpart: unitA, By: engine(reasonConflict)},
	}, []core.FlowWrite{
		runDone(dispatcherRun),
		core.BatchWrite{Batch: passed, Settled: true},
		planCheckFailed(task, unitC, unitD, unitE),
		core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: flow.OriginDefinitionConflict, Units: []ids.ItemID{unitE, unitA}, Since: now}},
		core.BatchWrite{Batch: failedBatch},
		settledEntry(1, 2),
	})
	wantActions(t, got.Actions, endSession())

	t.Run("not adopted", func(t *testing.T) {
		b := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitC, 1)}}
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending), coretest.WithUnit(unitC, flow.UnitEnded),
			coretest.WithUnit(unitD, flow.UnitPlanPending), coretest.WithBatch(b), runningEntry(1))
		got := decideQueue(t, s, inputCollated, conclusions(nil,
			conclude(unitA, 1, kinds.PlanConclusionStart, ""),
			conclude(unitC, 1, kinds.PlanConclusionConflict, "", unitA),
			conclude(unitD, 1, kinds.PlanConclusionConflict, "", unitA)))
		b.Stage, b.Notes = flow.BatchPassed, []core.MemberNote{{Unit: unitA, Conclusion: kinds.PlanConclusionStart}}
		wantWrites(t, got.Ledger, got.Flow, []port.LedgerWrite{activate(unitA, 1)},
			[]core.FlowWrite{runDone(dispatcherRun), core.BatchWrite{Batch: b, Settled: true}, settledEntry(1)})
		wantActions(t, got.Actions, endSession())
	})
	t.Run("missing", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(batch1), runningEntry(1))...)
		got := decideQueue(t, s, inputCollated, conclusions(nil, conclude(unitA, 1, kinds.PlanConclusionStart, "")))
		noted := batch1
		noted.Notes = []core.MemberNote{{Unit: unitA, Depth: 1, Conclusion: kinds.PlanConclusionStart}, depth(unitB, 2)}
		wantWrites(t, got.Ledger, got.Flow, nil, []core.FlowWrite{runDone(dispatcherRun), core.BatchWrite{Batch: noted}})
		wantActions(t, got.Actions, nil)
		if len(got.Ledger) > 0 {
			t.Errorf("ledger writes %v, want none", got.Ledger)
		}
	})
	// The resumed session answers only for the member the earlier result
	// left without a conclusion; the earlier conclusion still counts.
	t.Run("rest of a partial result", func(t *testing.T) {
		b := batch1
		b.Notes = []core.MemberNote{{Unit: unitA, Depth: 1, Conclusion: kinds.PlanConclusionStart}, depth(unitB, 2)}
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(b), runningEntry(1))...)
		got := decideQueue(t, s, inputCollated, conclusions(nil, conclude(unitB, 2, kinds.PlanConclusionStart, "")))
		passed := batch1
		passed.Stage = flow.BatchPassed
		passed.Notes = []core.MemberNote{
			{Unit: unitA, Depth: 1, Conclusion: kinds.PlanConclusionStart}, {Unit: unitB, Depth: 2, Conclusion: kinds.PlanConclusionStart},
		}
		wantWrites(t, got.Ledger, got.Flow, []port.LedgerWrite{activate(unitA, 1), activate(unitB, 2)},
			[]core.FlowWrite{runDone(dispatcherRun), core.BatchWrite{Batch: passed, Settled: true}, settledEntry(1)})
		wantActions(t, got.Actions, endSession())
	})
	t.Run("cycle", func(t *testing.T) {
		b := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitC, 1)}}
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(b), runningEntry(1))...)
		got := decideQueue(t, s, inputCollated, conclusions(
			[]core.ConstraintCheck{{Key: core.CheckBatch(1), Cycle: true, CycleItems: []ids.ItemID{unitA, unitC}}},
			conclude(unitA, 1, kinds.PlanConclusionWait, "", unitC),
			conclude(unitC, 1, kinds.PlanConclusionWait, "", unitA)))
		reason := fmt.Sprintf("the dependencies make a cycle through %s, %s", unitA, unitC)
		wantWrites(t, got.Ledger, nil, []port.LedgerWrite{
			failedEvent(unitA, 1, port.PlanFailureComparison, reason),
			failedEvent(unitC, 1, port.PlanFailureComparison, reason),
		}, nil)
		bs := batchWrites(got.Flow)
		if len(bs) != 1 || bs[0].Batch.Stage != flow.BatchFailed || !reflect.DeepEqual(bs[0].Batch.Reasons, []string{reason}) ||
			!reflect.DeepEqual(bs[0].Batch.Failed, []ids.ItemID{unitA, unitC}) {
			t.Errorf("batch writes %+v, want batch 1 failed on the cycle", bs)
		}
	})
	t.Run("no running entry", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(units, coretest.WithBatch(batch1))...)
		got := decideQueue(t, s, inputCollated, conclusions(nil, conclude(unitA, 1, kinds.PlanConclusionStart, "")))
		wantWrites(t, got.Ledger, got.Flow, nil, []core.FlowWrite{runDone(dispatcherRun)})
		wantActions(t, got.Actions, endSession())
	})
}

// TestDefinitionConflictHoldsLaterUnit checks that a definition conflict
// holds the unit whose plan was written later and queues the conflict to
// that unit's architect, once for a pair.
func TestDefinitionConflictHoldsLaterUnit(t *testing.T) {
	conflictEntry := func(t ids.ItemID, holder, other ids.ItemID) core.FlowWrite {
		return core.QueueWrite{Task: t, Entry: core.QueueEntry{Origin: flow.OriginDefinitionConflict, Units: []ids.ItemID{holder, other}, Since: now}}
	}
	hold := func(holder, other ids.ItemID) port.LedgerWrite {
		return port.PlaceHold{Item: holder, Reason: string(flow.HoldDefinitionConflict), Counterpart: other, By: engine(reasonConflict)}
	}
	t.Run("counterpart of another task", func(t *testing.T) {
		b := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task), versions(version(1, port.PlanVersionStatePending, hour(1)))),
			coretest.WithUnit(unitB, flow.UnitImplementing, coretest.OfTask(otherTask), versions(version(1, port.PlanVersionStateCurrent, hour(2)))),
			coretest.WithBatch(b), runningEntry(1))
		got := decideQueue(t, s, inputCollated, conclusions(nil, conclude(unitA, 1, kinds.PlanConclusionConflict, "", unitB)))
		if !containsWrite(got.Ledger, hold(unitB, unitA)) || !containsWrite(got.Flow, conflictEntry(otherTask, unitB, unitA)) {
			t.Errorf("writes %+v %+v, want the hold on %s and the entry for %s", got.Ledger, got.Flow, unitB, otherTask)
		}
	})
	t.Run("both members", func(t *testing.T) {
		b := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}}
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending, coretest.OfTask(task), versions(version(1, port.PlanVersionStatePending, hour(1)))),
			coretest.WithUnit(unitB, flow.UnitPlanPending, coretest.OfTask(task), versions(version(1, port.PlanVersionStatePending, hour(2)))),
			coretest.WithBatch(b), runningEntry(1))
		got := decideQueue(t, s, inputCollated, conclusions(nil,
			conclude(unitA, 1, kinds.PlanConclusionConflict, "", unitB),
			conclude(unitB, 1, kinds.PlanConclusionConflict, "", unitA)))
		var holds, entries int
		for _, l := range got.Ledger {
			if _, ok := l.(port.PlaceHold); ok {
				holds++
			}
		}
		for _, f := range got.Flow {
			if q, ok := f.(core.QueueWrite); ok && q.Entry.Origin == flow.OriginDefinitionConflict {
				entries++
			}
		}
		if holds != 1 || entries != 1 || !containsWrite(got.Ledger, hold(unitB, unitA)) || !containsWrite(got.Flow, conflictEntry(task, unitB, unitA)) {
			t.Errorf("writes %+v %+v, want one hold and one entry for %s", got.Ledger, got.Flow, unitB)
		}
	})
}

// TestCollationStopped checks that a stopped dispatcher run ends its session
// and leaves its entry at the front, no longer running.
func TestCollationStopped(t *testing.T) {
	s := coretest.NewSnapshot(project, now, coretest.WithUnit(unitA, flow.UnitPlanPending),
		coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}),
		runningEntry(1))
	got := decideQueue(t, s, inputStopped, coretest.Run(project, now, dispatcherRun, dispatcher, "", nil))
	wantWrites(t, got.Ledger, got.Flow, nil, append(core.RunStallsCleared(projectObject, dispatcherRun), runDone(dispatcherRun),
		core.DispatcherWrite{Entry: core.DispatcherEntry{No: 5, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: hour(1)}}))
	wantActions(t, got.Actions, endSession())
}

// TestDispatcherOutcomeBeforeStartResult checks a dispatcher run whose
// outcome is processed before the result of the start that began it, so the
// running entry names no session yet: the run, with no other dispatcher run
// in flight, matches the only running entry, whose conclusions are executed
// or whose stop takes it out of running; a missing conclusion or no valid
// result leaves the entry running with the run's session recorded, so the
// start's result finds the entry marked; the outcome of an older dispatcher
// session while the entry's run is in flight matches no entry.
func TestDispatcherOutcomeBeforeStartResult(t *testing.T) {
	const older, olderRun = ids.SessionID("0190a0b2-0000-7000-8000-0000000000e8"), ids.RunID("0190a0b2-0000-7000-8000-0000000000e9")
	entry := core.DispatcherEntry{No: 5, Kind: flow.DispatcherCollation, Batches: []int64{1}, Since: hour(1), Running: true}
	b := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}
	ended := func(r *core.RunView) { r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeValidResult} }
	base := []coretest.Option{
		coretest.WithUnit(unitA, flow.UnitPlanPending), coretest.WithBatch(b), coretest.WithDispatcherEntry(entry),
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
	}
	endedRun := append(slices.Clone(base), coretest.WithSessionRun(dispatcher, dispatcherRun, ended))
	start := &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{conclude(unitA, 1, kinds.PlanConclusionStart, "")}}
	t.Run("collated", func(t *testing.T) {
		got := decideQueue(t, coretest.NewSnapshot(project, now, endedRun...), inputCollated,
			coretest.Run(project, now, dispatcherRun, dispatcher, "", start))
		passed := b
		passed.Stage, passed.Notes = flow.BatchPassed, []core.MemberNote{{Unit: unitA, Conclusion: kinds.PlanConclusionStart}}
		wantWrites(t, got.Ledger, got.Flow, []port.LedgerWrite{activate(unitA, 1)},
			[]core.FlowWrite{runDone(dispatcherRun), core.BatchWrite{Batch: passed, Settled: true}, core.DispatcherWrite{Entry: entry, Settled: true}})
		wantActions(t, got.Actions, endSession())
	})
	t.Run("stopped", func(t *testing.T) {
		got := decideQueue(t, coretest.NewSnapshot(project, now, endedRun...), inputStopped,
			coretest.Run(project, now, dispatcherRun, dispatcher, "", nil))
		idle := entry
		idle.Running = false
		wantWrites(t, got.Ledger, got.Flow, nil, append(core.RunStallsCleared(projectObject, dispatcherRun), runDone(dispatcherRun), core.DispatcherWrite{Entry: idle}))
		wantActions(t, got.Actions, endSession())
	})
	marked := entry
	marked.Session = dispatcher
	t.Run("no valid result", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(slices.Clone(base), coretest.WithSessionRun(dispatcher, dispatcherRun, func(r *core.RunView) {
			r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeNoResult}
		}))...)
		in := coretest.Run(project, now, dispatcherRun, dispatcher, "", nil)
		p := in.Payload.(core.RunInput)
		p.Outcome = port.Outcome{Kind: port.OutcomeNoResult}
		in.Payload = p
		got := decideQueue(t, s, inputInvalid, in)
		wantWrites(t, got.Ledger, got.Flow, nil, append(core.RunStallsCleared(projectObject, dispatcherRun), runDone(dispatcherRun), core.DispatcherWrite{Entry: marked}))
		wantActions(t, got.Actions, nil)
	})
	t.Run("conclusions missing", func(t *testing.T) {
		two := b
		two.Members = []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}
		s := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitPlanPending), coretest.WithUnit(unitB, flow.UnitPlanPending), coretest.WithBatch(two),
			coretest.WithDispatcherEntry(entry), coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
			coretest.WithSessionRun(dispatcher, dispatcherRun, ended))
		got := decideQueue(t, s, inputCollated, coretest.Run(project, now, dispatcherRun, dispatcher, "", start))
		noted := two
		noted.Notes = []core.MemberNote{{Unit: unitA, Conclusion: kinds.PlanConclusionStart}, {Unit: unitB}}
		wantWrites(t, got.Ledger, got.Flow, nil, []core.FlowWrite{runDone(dispatcherRun), core.BatchWrite{Batch: noted}, core.DispatcherWrite{Entry: marked}})
		wantActions(t, got.Actions, nil)
	})
	t.Run("older session", func(t *testing.T) {
		s := coretest.NewSnapshot(project, now, append(slices.Clone(base), coretest.WithSessionRun(dispatcher, dispatcherRun),
			coretest.WithSession(older, port.SessionKindDispatcher, projectObject),
			coretest.WithSessionRun(older, olderRun, func(r *core.RunView) { ended(r); r.StartedAt = hour(0) }))...)
		for _, c := range []struct {
			input  core.TableInput
			result kinds.Result
		}{{inputCollated, start}, {inputStopped, nil}} {
			got := decideQueue(t, s, c.input, coretest.Run(project, now, olderRun, older, "", c.result))
			if len(got.Ledger) > 0 || len(entryWrites(got.Flow)) > 0 || len(batchWrites(got.Flow)) > 0 {
				t.Errorf("row %s: writes %+v %+v, want no ledger, entry or batch write", c.input, got.Ledger, got.Flow)
			}
			wantActions(t, got.Actions, []core.Action{core.EndSessionAction(project, older)})
		}
	})
}

// The state of a deep model trace in which the queue started a new
// dispatcher session for entry 7 of batch 2 while the end of the previous
// session was still to be executed.
const (
	previousSession = ids.SessionID("0190a0b2-0000-7000-8000-0000000000ec")
	previousRun     = ids.RunID("0190a0b2-0000-7000-8000-0000000000ed")
)

var (
	newEntry = core.DispatcherEntry{No: 7, Kind: flow.DispatcherCollation, Batches: []int64{2}, Since: hour(2), Running: true}
	newBatch = core.Batch{No: 2, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}
)

// previousSessionEnding returns that state with entry e: the previous
// session's end is recorded and not yet executed and its run's outcome was
// processed; the new session's run has ended with outcome; both runs started
// at the same time, so SessionOf names the previous session, whose
// identifier is the greater. edit changes the project's view.
func previousSessionEnding(t *testing.T, e core.DispatcherEntry, outcome port.OutcomeKind, edit func(*core.ProjectView)) *core.Snapshot {
	t.Helper()
	ended := func(k port.OutcomeKind) func(*core.RunView) {
		return func(r *core.RunView) { r.Ended, r.Outcome = true, &port.Outcome{Kind: k} }
	}
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitA, flow.UnitPlanPending), coretest.WithBatch(newBatch), coretest.WithDispatcherEntry(e),
		coretest.WithSession(previousSession, port.SessionKindDispatcher, projectObject),
		coretest.WithSessionRun(previousSession, previousRun, ended(port.OutcomeValidResult)),
		coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
		coretest.WithSessionRun(dispatcher, dispatcherRun, ended(outcome)),
		coretest.WithProjectView(edit))
	if id, _, _ := s.SessionOf(projectObject, port.SessionKindDispatcher); id != previousSession {
		t.Fatalf("SessionOf names %s, want the previous session %s", id, previousSession)
	}
	return s
}

// startPending marks the start of the new session as not finished, its
// result not processed yet.
func startPending(p *core.ProjectView) {
	p.ProcessedDispatcherRun = previousRun
	p.Advancing = &core.ActionRef{Kind: core.ActionStartDispatcher, Key: "start-2", Object: projectObject}
}

// TestDispatcherOutcomeWhilePreviousSessionEnds replays step 11 of the deep
// model trace: the new session's run ends and its outcome is processed
// before the start's result, so the running entry names no session yet,
// while SessionOf names the previous session. The run matches the only
// running entry all the same: its conclusions are executed, its stop takes
// the entry out of running, and without a valid result its session is
// recorded on the entry.
func TestDispatcherOutcomeWhilePreviousSessionEnds(t *testing.T) {
	start := &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{conclude(unitA, 1, kinds.PlanConclusionStart, "")}}
	idle, marked, passed := newEntry, newEntry, newBatch
	idle.Running, marked.Session = false, dispatcher
	passed.Stage, passed.Notes = flow.BatchPassed, []core.MemberNote{{Unit: unitA, Conclusion: kinds.PlanConclusionStart}}
	for _, c := range []struct {
		name    string
		input   core.TableInput
		outcome port.OutcomeKind
		result  kinds.Result
		ledger  []port.LedgerWrite
		flow    []core.FlowWrite
		actions []core.Action
	}{
		{
			"stopped", inputStopped, port.OutcomeStopped, nil, nil,
			append(core.RunStallsCleared(projectObject, dispatcherRun), runDone(dispatcherRun), core.DispatcherWrite{Entry: idle}), endSession(),
		},
		{
			"collated", inputCollated, port.OutcomeValidResult, start,
			[]port.LedgerWrite{activate(unitA, 1)},
			[]core.FlowWrite{runDone(dispatcherRun), core.BatchWrite{Batch: passed, Settled: true}, core.DispatcherWrite{Entry: newEntry, Settled: true}},
			endSession(),
		},
		{
			"no valid result", inputInvalid, port.OutcomeNoResult, nil, nil,
			append(core.RunStallsCleared(projectObject, dispatcherRun), runDone(dispatcherRun), core.DispatcherWrite{Entry: marked}), nil,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			in := coretest.Run(project, now, dispatcherRun, dispatcher, "", c.result)
			p := in.Payload.(core.RunInput)
			p.Outcome.Kind = c.outcome
			in.Payload = p
			got := decideQueue(t, previousSessionEnding(t, newEntry, c.outcome, startPending), c.input, in)
			wantWrites(t, got.Ledger, got.Flow, c.ledger, c.flow)
			wantActions(t, got.Actions, c.actions)
		})
	}
}

// TestDispatcherStoppedRunNotResumed replays the deep model trace on from
// its step 11, the stop of the new session's run processed before the
// start's result. The start's result is then processed as the start's rule
// processes it: its session is recorded on the running entry that names
// none, and its run as the dispatcher run unless that run's outcome was
// processed. The stop took the entry out of running and recorded the run as
// processed, so the stopped run's session is not recorded on the entry and
// the run is not taken as in flight; the queue's next step starts a new
// session for the entry instead of resuming the one whose end is recorded.
func TestDispatcherStoppedRunNotResumed(t *testing.T) {
	stop := decideQueue(t, previousSessionEnding(t, newEntry, port.OutcomeStopped, startPending), inputStopped,
		coretest.Run(project, now, dispatcherRun, dispatcher, "", nil))
	e := newEntry
	for _, w := range entryWrites(stop.Flow) {
		if w.Entry.No == e.No {
			e = w.Entry
		}
	}
	var processed, inFlight ids.RunID
	for _, w := range stop.Flow {
		if r, ok := w.(core.DispatcherRunWrite); ok && r.Processed {
			processed = r.Run
		}
	}
	if e.Running && e.Session == "" {
		e.Session = dispatcher
	}
	if dispatcherRun != processed {
		inFlight = dispatcherRun
	}
	n := queueNext(t, previousSessionEnding(t, e, port.OutcomeStopped, func(p *core.ProjectView) {
		p.ProcessedDispatcherRun, p.DispatcherRun = processed, inFlight
	}))
	if n.Action == nil {
		t.Fatalf("no action (wait %q), want a new dispatcher session started", n.Wait)
	}
	if b, err := core.DecodeSessionBrief(*n.Action); err != nil || b.Session != "" {
		t.Errorf("brief %+v (%v), want the start of a new session, not a resume", b, err)
	}
	if es := entryWrites(n.Flow); !reflect.DeepEqual(es, []core.DispatcherWrite{{Entry: newEntry}}) {
		t.Errorf("entry writes %+v, want entry 7 running with no session", es)
	}
}

// TestDispatcherInvalidResult checks that a dispatcher run without a valid
// result records the stall once its session reaches the limit.
func TestDispatcherInvalidResult(t *testing.T) {
	for _, c := range []struct {
		name    string
		invalid int
		outcome port.Outcome
		stall   bool
	}{
		{"below the limit", 2, port.Outcome{Kind: port.OutcomeNoResult}, false},
		{"at the limit", 3, port.Outcome{Kind: port.OutcomeInvalidResult}, true},
		{"lost before it started", 3, port.Outcome{Kind: port.OutcomeLost, NeverConfirmedStarted: true}, false},
		{"server error", 3, port.Outcome{Kind: port.OutcomeServerError}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, now,
				coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.InvalidResults = 3 }),
				coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject,
					func(v *core.SessionView) { v.InvalidRuns = c.invalid }),
				runningEntry(1))
			in := coretest.Run(project, now, dispatcherRun, dispatcher, "", nil)
			p := in.Payload.(core.RunInput)
			p.Outcome = c.outcome
			in.Payload = p
			got := decideQueue(t, s, inputInvalid, in)
			want := append(core.RunStallsCleared(projectObject, dispatcherRun), runDone(dispatcherRun))
			if c.stall {
				want = append(want, core.StallWrite{Kind: flow.StallNoValidResult, Object: projectObject, Run: dispatcherRun})
			}
			wantWrites(t, got.Ledger, got.Flow, nil, want)
			wantActions(t, got.Actions, nil)
		})
	}
}

// TestDispatcherOutcomeProcessesRun checks that each rule of a dispatcher
// run's outcome records that run as processed, once, whether the
// conclusions are executed or missing, the run has no entry, stopped or gave
// no valid result, and whether the dispatcher run recorded is that run,
// another or none, the start's result not processed yet.
func TestDispatcherOutcomeProcessesRun(t *testing.T) {
	const other = ids.RunID("0190a0b2-0000-7000-8000-0000000000ea")
	b := core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1), member(unitB, 1)}}
	startA, startB := conclude(unitA, 1, kinds.PlanConclusionStart, ""), conclude(unitB, 1, kinds.PlanConclusionStart, "")
	pending := versions(version(1, port.PlanVersionStatePending, hour(1)))
	for _, c := range []struct {
		name    string
		input   core.TableInput
		entry   bool
		result  kinds.Result
		outcome port.OutcomeKind
	}{
		{"conclusions executed", inputCollated, true, &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{startA, startB}}, ""},
		{"conclusions missing", inputCollated, true, &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{startA}}, ""},
		{"no running entry", inputCollated, false, &kinds.DispatcherPlanCheck{Units: []kinds.UnitConclusion{startA}}, ""},
		{"stopped", inputStopped, true, nil, ""},
		{"no valid result", inputInvalid, true, nil, port.OutcomeNoResult},
	} {
		t.Run(c.name, func(t *testing.T) {
			opts := []coretest.Option{
				coretest.WithUnit(unitA, flow.UnitPlanPending, pending), coretest.WithUnit(unitB, flow.UnitPlanPending, pending),
				coretest.WithBatch(b), coretest.WithSession(dispatcher, port.SessionKindDispatcher, projectObject),
			}
			if c.entry {
				opts = append(opts, runningEntry(1))
			}
			in := coretest.Run(project, now, dispatcherRun, dispatcher, "", c.result)
			if c.outcome != "" {
				p := in.Payload.(core.RunInput)
				p.Outcome = port.Outcome{Kind: c.outcome}
				in.Payload = p
			}
			for _, recorded := range []ids.RunID{dispatcherRun, other, ""} {
				s := coretest.NewSnapshot(project, now, append(slices.Clone(opts), coretest.WithProjectView(func(p *core.ProjectView) {
					p.DispatcherRun = recorded
				}))...)
				got := decideQueue(t, s, c.input, in)
				var runs []core.DispatcherRunWrite
				for _, w := range got.Flow {
					if r, ok := w.(core.DispatcherRunWrite); ok {
						runs = append(runs, r)
					}
				}
				if want := []core.DispatcherRunWrite{{Run: dispatcherRun, Processed: true}}; !reflect.DeepEqual(runs, want) {
					t.Errorf("dispatcher run %q recorded: dispatcher run writes %+v, want %+v", recorded, runs, want)
				}
			}
		})
	}
}

// TestCollationDuringChangesRegistersNothing checks that a withdrawal,
// cancellation or kept plan during a collation leaves the collation alone.
func TestCollationDuringChangesRegistersNothing(t *testing.T) {
	s := coretest.NewSnapshot(project, now, coretest.WithUnit(unitA, flow.UnitPlanPending),
		coretest.WithBatch(core.Batch{No: 1, Task: task, Stage: flow.BatchCollating, Members: []flow.BatchUnit{member(unitA, 1)}}),
		runningEntry(1))
	got := decideQueue(t, s, inputDuring, coretest.Run(project, now, run, session, "", &kinds.ArchitectResult{KeepPlans: []ids.ItemID{unitA}}))
	if got.Verdict != core.VerdictApply || len(got.Ledger)+len(got.Flow)+len(got.Actions)+len(got.Bound) > 0 {
		t.Errorf("plan %+v, want an apply plan with nothing", got)
	}
}

// TestConcludeMatter checks the conclusion on a plan-check-failed or
// definition-conflict entry: the batch's reasons handled, the kept units
// continuing as planned.
func TestConcludeMatter(t *testing.T) {
	failedBatch := core.Batch{
		No: 2, Task: task, Stage: flow.BatchFailed,
		Members: []flow.BatchUnit{member(unitC, 1), member(unitD, 1), member(unitE, 2)}, Failed: []ids.ItemID{unitC, unitD, unitE},
		Notes: []core.MemberNote{
			{Unit: unitC, Depth: 1, Conclusion: kinds.PlanConclusionInsufficient},
			{Unit: unitD, Conclusion: kinds.PlanConclusionMissingDependency},
			{Unit: unitE, Conclusion: kinds.PlanConclusionConflict, On: []ids.ItemID{unitA}},
		},
	}
	s := coretest.NewSnapshot(project, now,
		coretest.WithUnit(unitC, flow.UnitPlanPending, versions(version(1, port.PlanVersionStateFailed, hour(1)))),
		coretest.WithUnit(unitD, flow.UnitPlanPending, versions(version(1, port.PlanVersionStateFailed, hour(1)))),
		coretest.WithUnit(unitE, flow.UnitImplementing,
			versions(version(1, port.PlanVersionStateCurrent, hour(0)), version(2, port.PlanVersionStateFailed, hour(1))),
			held("h-halt", flow.HoldHalted, "", hour(1), ""),
			held("h-conflict", flow.HoldDefinitionConflict, "", hour(2), unitA)),
		coretest.WithBatch(failedBatch),
	)
	in := coretest.Run(project, now, run, session, "", &kinds.ArchitectResult{KeepPlans: []ids.ItemID{unitE}})
	ledger, flows, ok := ConcludeMatter(s, in, core.QueueEntry{No: 9, Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitC, unitE}})
	if !ok {
		t.Fatal("ConcludeMatter refused a plan-check-failed entry")
	}
	handled := failedBatch
	handled.Members, handled.Failed = []flow.BatchUnit{member(unitC, 1), member(unitD, 1)}, []ids.ItemID{unitC, unitD}
	handled.Notes = []core.MemberNote{
		{Unit: unitC, Depth: 1, Conclusion: kinds.PlanConclusionInsufficient, Handled: true},
		{Unit: unitD, Conclusion: kinds.PlanConclusionMissingDependency},
	}
	wantWrites(t, ledger, flows, []port.LedgerWrite{
		port.RecordEvent{Item: unitE, Payload: port.PlanInvalidated{Version: 2, Invalidation: port.PlanInvalidationContinueAsPlanned}, By: engine(reasonContinue)},
		release("h-halt", reasonContinue),
		release("h-conflict", reasonContinue),
	}, []core.FlowWrite{core.BatchWrite{Batch: handled}})

	t.Run("definition conflict", func(t *testing.T) {
		_, flows, ok := ConcludeMatter(s, in, core.QueueEntry{No: 9, Origin: flow.OriginDefinitionConflict, Units: []ids.ItemID{unitD, unitA}})
		noted := failedBatch
		noted.Notes = slicesWith(failedBatch.Notes, 1, core.MemberNote{Unit: unitD, Conclusion: kinds.PlanConclusionMissingDependency, Handled: true})
		if !ok || !reflect.DeepEqual(flows, []core.FlowWrite{core.BatchWrite{Batch: noted}}) {
			t.Errorf("ConcludeMatter: %v %+v, want the note of %s handled", ok, flows, unitD)
		}
	})
	t.Run("kept units sharing a batch", func(t *testing.T) {
		kept := func(v *core.UnitView) {
			v.Ledger.Versions = []port.PlanVersion{version(1, port.PlanVersionStateCurrent, hour(0)), version(2, port.PlanVersionStatePending, hour(1))}
			v.Ledger.Current = 1
		}
		b := core.Batch{
			No: 3, Task: task, Stage: flow.BatchCollating,
			Members: []flow.BatchUnit{member(unitA, 2), member(unitB, 2), member(unitC, 1)},
			Notes:   []core.MemberNote{depth(unitA, 1), depth(unitB, 1), depth(unitC, 1)},
		}
		sharing := coretest.NewSnapshot(project, now,
			coretest.WithUnit(unitA, flow.UnitImplementing, kept), coretest.WithUnit(unitB, flow.UnitImplementing, kept),
			coretest.WithUnit(unitC, flow.UnitPlanPending), coretest.WithBatch(b))
		keep := coretest.Run(project, now, run, session, "", &kinds.ArchitectResult{KeepPlans: []ids.ItemID{unitA, unitB}})
		_, flows, _ := ConcludeMatter(sharing, keep, core.QueueEntry{No: 9, Origin: flow.OriginPlanCheckFailed, Units: []ids.ItemID{unitA, unitB}})
		left := b
		left.Members, left.Notes = []flow.BatchUnit{member(unitC, 1)}, []core.MemberNote{depth(unitC, 1)}
		if bs := batchWrites(flows); !reflect.DeepEqual(bs, []core.BatchWrite{{Batch: left}}) {
			t.Errorf("batch writes\n got  %+v\n want %+v", bs, []core.BatchWrite{{Batch: left}})
		}
	})
	t.Run("other origin", func(t *testing.T) {
		if l, f, ok := ConcludeMatter(s, in, core.QueueEntry{No: 9, Origin: flow.OriginWritePlan, Units: []ids.ItemID{unitC}}); ok || len(l)+len(f) > 0 {
			t.Errorf("ConcludeMatter: %v %v %v, want false and nothing", l, f, ok)
		}
	})
}

// slicesWith returns a copy of list with v at i.
func slicesWith[T any](list []T, i int, v T) []T {
	out := append([]T(nil), list...)
	out[i] = v
	return out
}

// TestDispatcherRowsCovered checks that Register registers the dispatcher
// queue's rows, the general row 定义冲突的对方结束, the late row of changes
// to an ended unit and the next-step rows of 计划待生效 whole.
func TestDispatcherRowsCovered(t *testing.T) {
	data, err := os.ReadFile(designFlow)
	if err != nil {
		t.Fatalf("read design-flow: %v", err)
	}
	tables, err := tablecheck.Parse(data)
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	r := rules(t)
	report := tablecheck.Coverage(tables, r, nil)
	for _, p := range report.Problems {
		t.Errorf("coverage: %+v", p)
	}
	for _, w := range []struct{ table, row string }{
		{"各状态通用的规定", "定义冲突的对方结束"},
		{"迟到或重复的输入", "改优先级、修改单元、交回新计划、收回计划"},
		{"任务的判定表", "对照计划的结论"},
		{"任务的判定表", "已经停下"},
		{"任务的判定表", "没有合法的结果"},
		{"任务的判定表", "对照期间批里的单元撤销、计划收回，或写明按原计划继续"},
		{"单元的下一步", "所在的一批还没有对照"},
		{"单元的下一步", "所在的一批没有通过"},
	} {
		for _, p := range report.Pending {
			if p.Table == w.table && p.Row == w.row {
				t.Errorf("row %s|%s is pending", w.table, w.row)
			}
		}
	}
	if _, ok := r.DispatcherNext(); !ok {
		t.Error("no next step of the dispatcher queue")
	}
}
