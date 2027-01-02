package modelcheck_test

import (
	"bytes"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/agent/results/kinds/kindstest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const submission = ids.SubmissionID("0190a0b2-0000-7000-8000-0000000000c4")

// runID returns the identifier of the session's nth run.
func runID(n int) ids.RunID {
	return ids.RunID(fmt.Sprintf("0190a0b2-0000-7000-8000-0000000001%02x", n))
}

// validOutcome returns an outcome with a valid result a kinds sample gives.
func validOutcome(t *testing.T) port.Outcome {
	t.Helper()
	for _, s := range kindstest.All() {
		if strings.HasPrefix(string(s.Kind), "engineer.") {
			return port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: string(s.Kind), Raw: s.Data}}
		}
	}
	t.Fatal("no sample of an engineer's result")
	return port.Outcome{}
}

func begin(t *testing.T, w *modelcheck.World, s ids.SessionID, of modelcheck.Session, id ids.RunID) {
	t.Helper()
	if err := w.BeginRun(s, of, id, ""); err != nil {
		t.Fatalf("begin %s: %v", id, err)
	}
}

func end(t *testing.T, w *modelcheck.World, id ids.RunID, o port.Outcome) core.Input {
	t.Helper()
	in, err := w.EndRun(id, o)
	if err != nil {
		t.Fatalf("end %s: %v", id, err)
	}
	return in
}

// TestWorldSessionsFromRuns begins and ends the runs of one session with
// each kind of outcome, a stop with a result included, all at the world's
// one time and with identifiers falling, so only the order of the ends can
// give the answers: after each end the session shows the newest run that
// confirmed its start as its latest and the count core.CountInvalidRuns
// gives over every run ended so far, each at its own time, as agent records
// them; the run's input carries the outcome, the decoded result and the
// submission. Ending the session shows it ended, a stop asked shows on the
// run, and an outcome the processing line refuses is not recorded.
func TestWorldSessionsFromRuns(t *testing.T) {
	w := newWorld(t)
	stopped := validOutcome(t)
	stopped.Kind = port.OutcomeStopped
	outcomes := []port.Outcome{
		{Kind: port.OutcomeNoResult},
		{Kind: port.OutcomeInvalidResult},
		{Kind: port.OutcomeLost},
		{Kind: port.OutcomeLost, NeverConfirmedStarted: true},
		{Kind: port.OutcomeServerError},
		{Kind: port.OutcomeStopped},
		{Kind: port.OutcomeLoginExpired},
		{Kind: port.OutcomeRateLimited},
		{Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedNoCapacity},
		validOutcome(t),
		{Kind: port.OutcomeNoResult},
		stopped,
		validOutcome(t),
		{Kind: port.OutcomeInvalidResult},
	}
	var agentRuns []port.RunInfo
	latest := ids.RunID("")
	for i, o := range outcomes {
		id := runID(len(outcomes) - i)
		if err := w.BeginRun(session, engineer, id, submission); err != nil {
			t.Fatalf("begin %s: %v", id, err)
		}
		equal(t, fmt.Sprintf("latest while run %d runs", i), w.Snapshot.Sessions[session].Latest, id)
		in := end(t, w, id, o)
		p, _ := in.Payload.(core.RunInput)
		equal(t, fmt.Sprintf("input of run %d", i), []any{in.Kind, p.Run, p.Session, p.Submission, p.Outcome.Kind, p.Result != nil},
			[]any{core.InputRunOutcome, id, session, submission, o.Kind, o.Result != nil})

		agentRuns = append(agentRuns, port.RunInfo{ID: id, EndedAt: t0.Add(time.Duration(i+1) * time.Second), Outcome: &o})
		if o.Kind != port.OutcomeNotStarted && (o.Kind != port.OutcomeLost || !o.NeverConfirmedStarted) {
			latest = id
		}
		v := w.Snapshot.Sessions[session]
		equal(t, fmt.Sprintf("after run %d: role, object, latest, count", i),
			[]any{v.Role, v.Object, v.Latest, v.InvalidRuns},
			[]any{port.SessionKindEngineer, unitRef, latest, core.CountInvalidRuns(agentRuns, time.Time{}, nil)})
		if r := w.Snapshot.Runs[id]; r == nil || !r.Ended || r.Outcome == nil || r.Outcome.Kind != o.Kind {
			t.Errorf("run %d shows as %+v, want ended with %s", i, r, o.Kind)
		}
	}

	last := runID(1)
	if err := w.StopAsked(last); err != nil {
		t.Fatalf("stop asked: %v", err)
	}
	equal(t, "stop asked", w.Snapshot.Runs[last].StopAsked, true)
	if err := w.EndSession(session); err != nil {
		t.Fatalf("end session: %v", err)
	}
	equal(t, "ended", w.Snapshot.Sessions[session].Ended, true)

	refused := map[string]error{
		"a run of an ended session":         w.BeginRun(session, engineer, runID(99), ""),
		"another role":                      w.BeginRun(session, modelcheck.Session{Role: modelcheck.RoleReview, Object: unitRef}, runID(99), ""),
		"a run in use":                      w.BeginRun("0190a0b2-0000-7000-8000-0000000000c5", engineer, last, ""),
		"a role the engine does not manage": w.BeginRun("0190a0b2-0000-7000-8000-0000000000c6", modelcheck.Session{Role: "assistant", Object: unitRef}, runID(98), ""),
		"an unknown session to end":         w.EndSession("0190a0b2-0000-7000-8000-0000000000c7"),
		"an unknown run to stop":            w.StopAsked(runID(97)),
	}
	_, endedTwice := w.EndRun(last, port.Outcome{Kind: port.OutcomeNoResult})
	_, unknownEnd := w.EndRun(runID(96), port.Outcome{Kind: port.OutcomeNoResult})
	refused["a run ended twice"], refused["an unknown run to end"] = endedTwice, unknownEnd
	other := newWorld(t)
	begin(t, other, session, engineer, run)
	lost := validOutcome(t)
	lost.Kind = port.OutcomeLost
	_, refused["a lost run carrying a result, which the processing line refuses"] = other.EndRun(run, lost)
	equal(t, "run after a refused end", other.Snapshot.Runs[run].Ended, false)
	for what, err := range refused {
		if err == nil {
			t.Errorf("%s was recorded", what)
		}
	}

	kinds := map[modelcheck.Role]port.SessionKind{
		modelcheck.RoleEngineer: port.SessionKindEngineer, modelcheck.RoleReview: port.SessionKindReviewer,
		modelcheck.RoleArchitect: port.SessionKindArchitect, modelcheck.RoleDispatcher: port.SessionKindDispatcher,
		modelcheck.RoleTriage: port.SessionKindTriager,
	}
	for role, kind := range kinds {
		equal(t, "kind of "+string(role), role.SessionKind(), kind)
	}
}

// TestWorldRunEndsBeforeInput checks that a run shows as ended, with its
// outcome counted, from the moment agent ends it, while w.Runs and the
// unit's run state show it until its input is processed; afterwards the
// snapshot still shows it as the session's latest run.
func TestWorldRunEndsBeforeInput(t *testing.T) {
	s := coretest.NewSnapshot(project, t0,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), coretest.WithRun(flow.RunRunning)),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	begin(t, w, session, engineer, run)
	in := end(t, w, run, port.Outcome{Kind: port.OutcomeNoResult})
	r, v := w.Snapshot.Runs[run], w.Snapshot.Sessions[session]
	equal(t, "before the input: ended, count, in progress, run state",
		[]any{r.Ended, v.InvalidRuns, w.Runs[engineer], w.Snapshot.Units[unit].Flow.Run},
		[]any{true, 1, run, flow.RunRunning})

	w.Pending = append(w.Pending, in)
	after := take(t, moves(t, quiet(), w), delivery(in)).To
	v = after.Snapshot.Sessions[session]
	equal(t, "after the input: in progress, run state, latest, count, shown",
		[]any{len(after.Runs), after.Snapshot.Units[unit].Flow.Run, v.Latest, v.InvalidRuns, after.Snapshot.Runs[run] != nil},
		[]any{0, flow.RunNone, run, 1, true})
}

// TestWorldKeepsNewestRun checks that a session's newest run stays in the
// snapshot after its input is processed though nothing else keeps it: a run
// lost before confirming its start is neither the session's latest run nor
// counted, yet the start that began it may still end done naming it.
func TestWorldKeepsNewestRun(t *testing.T) {
	w := newWorld(t)
	begin(t, w, session, engineer, run)
	in := end(t, w, run, port.Outcome{Kind: port.OutcomeLost, NeverConfirmedStarted: true})
	w.Pending = append(w.Pending, in)
	after := take(t, moves(t, quiet(), w), delivery(in)).To
	v := after.Snapshot.Sessions[session]
	equal(t, "after the input: in progress, latest, count, shown",
		[]any{len(after.Runs), v.Latest, v.InvalidRuns, after.Snapshot.Runs[run] != nil},
		[]any{0, ids.RunID(""), 0, true})
}

// TestWorldCountsUnconcludedRuns checks that a run of a task's architect
// that returned a valid result counts as a run without one once the task's
// record marks it as not concluding its matter, though the mark is written
// after the run ended, and stops counting when the mark is cleared.
func TestWorldCountsUnconcludedRuns(t *testing.T) {
	const architect = ids.SessionID("0190a0b2-0000-7000-8000-0000000000c3")
	samples := kindstest.Samples(kinds.KindArchitectResult)
	if len(samples) == 0 {
		t.Fatal("no sample of an architect's result")
	}
	valid := port.Outcome{Kind: port.OutcomeValidResult, Result: &port.Result{Kind: string(samples[0].Kind), Raw: samples[0].Data}}
	w := newWorld(t)
	begin(t, w, architect, modelcheck.Session{Role: modelcheck.RoleArchitect, Object: taskRef}, run)
	in := end(t, w, run, valid)
	w.Pending = append(w.Pending, in)
	w = take(t, moves(t, quiet(), w), delivery(in)).To
	count := func() int { return w.Snapshot.Sessions[architect].InvalidRuns }
	equal(t, "count before the mark", count(), 0)
	apply(t, w, core.TaskRecordWrite{Task: task, ArchitectReturned: true, Unconcluded: []ids.RunID{run}})
	equal(t, "count of the marked run", count(), 1)
	apply(t, w, core.TaskRecordWrite{Task: task, ArchitectReturned: true})
	equal(t, "count after the mark is cleared", count(), 0)
}

// TestWorldResumesEndedArchitect checks that an ended session of a task's
// architect takes a run, as agent resumes the architect of an ended task
// only to answer, and shows as ended while the run runs and after it. An
// ended session of another role takes none (TestWorldSessionsFromRuns).
func TestWorldResumesEndedArchitect(t *testing.T) {
	const architect = ids.SessionID("0190a0b2-0000-7000-8000-0000000000c3")
	of := modelcheck.Session{Role: modelcheck.RoleArchitect, Object: taskRef}
	w := newWorld(t)
	begin(t, w, architect, of, runID(1))
	in := end(t, w, runID(1), port.Outcome{Kind: port.OutcomeNoResult})
	w.Pending = append(w.Pending, in)
	w = take(t, moves(t, quiet(), w), delivery(in)).To
	if err := w.EndSession(architect); err != nil {
		t.Fatalf("end session: %v", err)
	}
	begin(t, w, architect, of, runID(2))
	v := w.Snapshot.Sessions[architect]
	equal(t, "while the run runs: ended, latest, in progress", []any{v.Ended, v.Latest, w.Runs[of]}, []any{true, runID(2), runID(2)})
	end(t, w, runID(2), port.Outcome{Kind: port.OutcomeNoResult})
	equal(t, "after the run: ended", w.Snapshot.Sessions[architect].Ended, true)
}

// TestWorldStallViews checks that the project view lists the open stall
// records in the order written, each with its run's session: a record
// written again while open stays as it was, a clearing takes out the record
// of its key among those that look alike, and clearing a no-valid-result
// record starts its session's count again, runs ended at the same time
// afterwards counting.
func TestWorldStallViews(t *testing.T) {
	w := newWorld(t)
	for i := range 2 {
		begin(t, w, session, engineer, runID(i))
		end(t, w, runID(i), port.Outcome{Kind: port.OutcomeNoResult})
	}
	equal(t, "count before the stall", w.Snapshot.Sessions[session].InvalidRuns, 2)
	limit := core.StallWrite{Kind: flow.StallNoValidResult, Object: unitRef, Run: runID(1), Detail: "at the limit"}
	stop := func(r flow.DispatchStopReason) core.StallWrite {
		return core.StallWrite{Kind: flow.StallDispatchStop, Object: projectRef, StopsDispatch: true, Reason: r}
	}
	apply(t, w, limit)
	w.Snapshot.Now = t1
	again := limit
	again.Detail = "written again"
	apply(t, w, again, stop(flow.DispatchStopLoginExpired),
		core.StallWrite{Kind: flow.StallImpossible, Object: taskRef, Detail: "cannot"},
		stop(flow.DispatchStopUsageLimit))
	limitView := core.StallView{Kind: flow.StallNoValidResult, Object: unitRef, Run: runID(1), Session: session, Since: t0}
	stopView := core.StallView{Kind: flow.StallDispatchStop, Object: projectRef, Since: t1}
	impossible := core.StallView{Kind: flow.StallImpossible, Object: taskRef, Since: t1}
	equal(t, "stalls", w.Snapshot.ProjectView.Stalls, []core.StallView{limitView, stopView, impossible, stopView})
	for _, x := range w.Records.Stalls {
		if x.Kind == flow.StallNoValidResult {
			equal(t, "record written again", x, limit)
		}
	}

	cleared := stop(flow.DispatchStopLoginExpired)
	cleared.Cleared = true
	apply(t, w, cleared)
	equal(t, "stalls after clearing a dispatch stop", w.Snapshot.ProjectView.Stalls, []core.StallView{limitView, impossible, stopView})

	limit.Cleared = true
	apply(t, w, limit)
	equal(t, "stalls after clearing the limit", w.Snapshot.ProjectView.Stalls, []core.StallView{impossible, stopView})
	equal(t, "count after clearing", w.Snapshot.Sessions[session].InvalidRuns, 0)
	begin(t, w, session, engineer, runID(2))
	end(t, w, runID(2), port.Outcome{Kind: port.OutcomeInvalidResult})
	equal(t, "count of a run ended after clearing", w.Snapshot.Sessions[session].InvalidRuns, 1)
	equal(t, "stall records kept", len(w.Records.Stalls), 2)
}

// TestWorldSeedsSessions checks that the sessions, runs and stall views a
// coretest snapshot seeds are the world's records: the snapshot shows them
// as given, after a change too, the running run is in progress and ends as
// any other, and a seed the loader cannot give is refused.
func TestWorldSeedsSessions(t *testing.T) {
	const architect = ids.SessionID("0190a0b2-0000-7000-8000-0000000000c3")
	ended := func(r *core.RunView) { r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeNoResult} }
	seeds := []coretest.Option{
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), coretest.WithRun(flow.RunRunning)),
		coretest.WithSession(session, port.SessionKindEngineer, unitRef, func(v *core.SessionView) {
			v.InvalidRuns, v.PlanVersion, v.StartingPlanVersion = 1, 2, 3
		}),
		coretest.WithSessionRun(session, runID(0), ended),
		coretest.WithSessionRun(session, runID(1), func(r *core.RunView) { r.StopAsked = true }),
		coretest.WithSession(architect, port.SessionKindArchitect, taskRef, func(v *core.SessionView) { v.Ended = true }),
		coretest.WithStall(core.StallView{Kind: flow.StallRunSilent, Object: unitRef, Run: runID(1), Since: t0}),
	}
	s := coretest.NewSnapshot(project, t0, seeds...)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	shown := func(what string) {
		t.Helper()
		equal(t, what+": sessions", w.Snapshot.Sessions, s.Sessions)
		equal(t, what+": runs", w.Snapshot.Runs, s.Runs)
		equal(t, what+": stalls", w.Snapshot.ProjectView.Stalls, s.ProjectView.Stalls)
	}
	shown("seeded")
	equal(t, "sessions started, runs in progress", []any{w.Sessions, w.Runs}, []any{
		map[ids.SessionID]modelcheck.Session{session: engineer, architect: {Role: modelcheck.RoleArchitect, Object: taskRef}},
		map[modelcheck.Session]ids.RunID{engineer: runID(1)},
	})
	apply(t, w, core.PolicyWrite{Policy: flow.Policy{Engineers: 2}})
	shown("after a change")
	end(t, w, runID(1), port.Outcome{Kind: port.OutcomeInvalidResult})
	equal(t, "count after the seeded run ends", w.Snapshot.Sessions[session].InvalidRuns, 2)

	refused := map[string]coretest.Option{
		"an assistant's session": coretest.WithSession("0190a0b2-0000-7000-8000-0000000000c8", port.SessionKindAssistant, unitRef),
		"a count its runs do not give": coretest.WithSession(session, port.SessionKindEngineer, unitRef, func(v *core.SessionView) {
			v.InvalidRuns = 3
		}),
	}
	for what, opt := range refused {
		bad := coretest.NewSnapshot(project, t0, append(seeds, opt)...)
		if _, err := modelcheck.NewWorld(bad, &fixtureLedger{}); err == nil {
			t.Errorf("%s was seeded", what)
		}
	}
}

// TestWorldKeyDropsSpentRuns checks that runs which can no longer change a
// session's latest run or count are dropped: two histories of one session
// with the same latest run and count give equal keys, and one with another
// count does not.
func TestWorldKeyDropsSpentRuns(t *testing.T) {
	history := func(outcomes ...port.Outcome) *modelcheck.World {
		w := newWorld(t)
		for i, o := range outcomes {
			id := runID(len(outcomes) - i)
			begin(t, w, session, engineer, id)
			end(t, w, id, o)
		}
		return w
	}
	invalid := port.Outcome{Kind: port.OutcomeInvalidResult}
	long := history(invalid, port.Outcome{Kind: port.OutcomeServerError}, validOutcome(t), invalid)
	short := history(validOutcome(t), invalid)
	if !bytes.Equal(long.AppendKey(nil), short.AppendKey(nil)) {
		t.Errorf("histories with equal latest runs and counts give different keys: runs %v and %v",
			reflect.ValueOf(long.Snapshot.Runs).MapKeys(), reflect.ValueOf(short.Snapshot.Runs).MapKeys())
	}
	equal(t, "runs shown", len(long.Snapshot.Runs), 1)
	if counted := history(invalid, invalid); bytes.Equal(counted.AppendKey(nil), short.AppendKey(nil)) {
		t.Error("histories with different counts give equal keys")
	}
}

// dropFirstRun begins and ends two runs of the engineer's session, the first
// with a valid result and the second without one, so the world drops the
// first (TestWorldKeyDropsSpentRuns), and returns the first.
func dropFirstRun(t *testing.T, w *modelcheck.World) ids.RunID {
	t.Helper()
	first, second := runID(1), runID(2)
	begin(t, w, session, engineer, first)
	end(t, w, first, validOutcome(t))
	begin(t, w, session, engineer, second)
	end(t, w, second, port.Outcome{Kind: port.OutcomeInvalidResult})
	if w.Snapshot.Runs[first] != nil {
		t.Fatalf("the world keeps run %s", first)
	}
	return first
}

// TestRunSessionsOutlastDroppedRuns checks the record of the runs' sessions:
// a run the world dropped stays in it, a copy of the world shares it, the
// key leaves it out, and beginning a run of another session under a
// recorded identifier panics, naming both sessions.
func TestRunSessionsOutlastDroppedRuns(t *testing.T) {
	w := newWorld(t)
	first := dropFirstRun(t, w)
	if got, ok := w.Began.Session(first); !ok || got != session {
		t.Fatalf("the record gives run %s to session %q, %v", first, got, ok)
	}
	key := w.AppendKey(nil)
	c := w.Clone()
	begin(t, c, session, engineer, runID(3))
	if got, ok := w.Began.Session(runID(3)); !ok || got != session {
		t.Errorf("a run its copy began is not in the world's record: %q, %v", got, ok)
	}
	if !bytes.Equal(w.AppendKey(nil), key) {
		t.Error("the key changed with the record")
	}

	other := ids.SessionID("0190a0b2-0000-7000-8000-0000000000b7")
	defer func() {
		msg := fmt.Sprint(recover())
		if !strings.Contains(msg, string(session)) || !strings.Contains(msg, string(other)) {
			t.Errorf("beginning run %s in a second session: panic %q", first, msg)
		}
	}()
	_ = w.BeginRun(other, engineer, first, "")
}

// TestWorldShowsStopOnRecord checks that a run shows as asked to stop, and the
// run on its object as stop-requested, once a stop-run action of the run is
// recorded, before the message is sent, as the loader reads both from the
// action records; a run of another session on the object is not asked.
func TestWorldShowsStopOnRecord(t *testing.T) {
	const reviewSession = ids.SessionID("0190a0b2-0000-7000-8000-0000000000b8")
	w := newWorld(t)
	begin(t, w, session, engineer, runID(1))
	begin(t, w, reviewSession, modelcheck.Session{Role: modelcheck.RoleReview, Object: unitRef}, runID(2))
	w.Snapshot.Units[unit].Flow.Run = flow.RunRunning
	if err := w.ApplyPlan(plan(nil, core.StopRunAction(project, session, runID(1))), unitRef, &modelcheck.Applied{}); err != nil {
		t.Fatalf("recording the stop: %v", err)
	}
	s := w.Snapshot
	equal(t, "asked, other asked, run on the unit", []any{s.Runs[runID(1)].StopAsked, s.Runs[runID(2)].StopAsked, s.Units[unit].Flow.Run},
		[]any{true, false, flow.RunStopRequested})
}

// TestWorldSessionPlanVersion checks that a session shows the plan version
// the latest done start of it handed it, as the loader reads it from the
// start's result: seeded from the snapshot, then from a done start's data.
func TestWorldSessionPlanVersion(t *testing.T) {
	s := coretest.NewSnapshot(project, t0,
		coretest.WithUnit(unit, flow.UnitImplementing),
		coretest.WithSession(session, port.SessionKindEngineer, unitRef, func(v *core.SessionView) { v.PlanVersion = 2 }),
	)
	w, err := modelcheck.NewWorld(s, &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	equal(t, "seeded", w.Snapshot.Sessions[session].PlanVersion, 2)
	data, err := core.EncodeSessionStarted(core.SessionStarted{Session: session, Run: run, Purpose: core.PurposeEngineerImplement, PlanVersion: 3})
	if err != nil {
		t.Fatal(err)
	}
	m := quiet()
	m.Stages.Recheck = func(*core.Snapshot, core.Action) (bool, error) { return true, nil }
	m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionStartEngineer: {
		Begin: func(w *modelcheck.World, _ modelcheck.ActionRecord) error {
			return w.BeginRun(session, engineer, run, "")
		},
		Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
			return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}}}
		},
	}}
	if err := w.ApplyPlan(plan(nil, start), unitRef, &modelcheck.Applied{}); err != nil {
		t.Fatalf("recording the start: %v", err)
	}
	begun := take(t, moves(t, m, w), "begin start-engineer start-1").To
	equal(t, "begun", begun.Snapshot.Sessions[session].PlanVersion, 2)
	done := take(t, moves(t, m, begun), "end start-engineer start-1 done").To
	equal(t, "started", done.Snapshot.Sessions[session].PlanVersion, 3)
}

// TestWorldSessionStartingPlanVersion checks that a session shows the plan
// version the brief of its unfinished start hands over from the start's
// first execution until its result is read, and that a done start whose data
// records no version leaves the session's plan version, as the loader reads
// both from the start actions.
func TestWorldSessionStartingPlanVersion(t *testing.T) {
	cases := []struct {
		name                string
		brief               core.SessionBrief
		begun, done, closed [2]int
	}{
		{
			"hands a version",
			core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: session, PlanVersion: 3, Checkout: true},
			[2]int{2, 3},
			[2]int{3, 3},
			[2]int{3, 0},
		},
		{
			"hands none",
			core.SessionBrief{Purpose: core.PurposeEngineerReplyOnly, Session: session, Checkout: true},
			[2]int{2, 0},
			[2]int{2, 0},
			[2]int{2, 0},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := coretest.NewSnapshot(project, t0,
				coretest.WithUnit(unit, flow.UnitImplementing),
				coretest.WithSession(session, port.SessionKindEngineer, unitRef, func(v *core.SessionView) { v.PlanVersion = 2 }),
			)
			w, err := modelcheck.NewWorld(s, &fixtureLedger{})
			if err != nil {
				t.Fatalf("new world: %v", err)
			}
			resume := action(core.ActionStartEngineer, "start-1")
			if resume.Payload, err = core.EncodeSessionBrief(c.brief); err != nil {
				t.Fatal(err)
			}
			data, err := core.EncodeSessionStarted(core.SessionStarted{Session: session, Run: run, Purpose: c.brief.Purpose, PlanVersion: c.brief.PlanVersion})
			if err != nil {
				t.Fatal(err)
			}
			m := quiet()
			m.Stages.Recheck = func(*core.Snapshot, core.Action) (bool, error) { return true, nil }
			m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionStartEngineer: {
				Begin: func(w *modelcheck.World, _ modelcheck.ActionRecord) error {
					return w.BeginRun(session, engineer, run, "")
				},
				Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
					return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}}}
				},
			}}
			if err := w.ApplyPlan(plan(nil, resume), unitRef, &modelcheck.Applied{}); err != nil {
				t.Fatalf("recording the start: %v", err)
			}
			versions := func(w *modelcheck.World) [2]int {
				v := w.Snapshot.Sessions[session]
				return [2]int{v.PlanVersion, v.StartingPlanVersion}
			}
			begun := take(t, moves(t, m, w), "begin start-engineer start-1").To
			equal(t, "begun: plan version, starting plan version", versions(begun), c.begun)
			done := take(t, moves(t, m, begun), "end start-engineer start-1 done").To
			equal(t, "done: plan version, starting plan version", versions(done), c.done)
			read := take(t, moves(t, m, done), delivery(resultOf(resume, 1, core.StatusDone))).To
			equal(t, "result read: plan version, starting plan version", versions(read), c.closed)
		})
	}
}
