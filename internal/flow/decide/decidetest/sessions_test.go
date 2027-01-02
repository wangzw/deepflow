package decidetest_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// sessionModel executes the session actions with stages that route nothing,
// decide no next step and find every start due.
func sessionModel() *modelcheck.Model {
	return &modelcheck.Model{Actions: decidetest.SessionStarts(), Stages: modelcheck.Stages{
		Routes:  func(*core.Snapshot, []modelcheck.ActionRecord, core.Input) ([]core.Route, error) { return nil, nil },
		Next:    func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error) { return core.Next{}, false, nil },
		Recheck: func(*core.Snapshot, core.Action) (bool, error) { return true, nil },
	}}
}

// take returns the move labelled label out of w.
func take(t *testing.T, w *modelcheck.World, label string) *modelcheck.World {
	t.Helper()
	var labels []string
	var to *modelcheck.World
	if err := sessionModel().Moves(w, func(mv modelcheck.Move) {
		labels = append(labels, mv.Label)
		if mv.Label == label {
			to = mv.To
		}
	}); err != nil {
		t.Fatalf("moves: %v", err)
	}
	if to == nil {
		t.Fatalf("no move %q among %q", label, labels)
	}
	return to
}

// recorded returns w with a recorded and the labels of its begin and end.
func recorded(t *testing.T, w *modelcheck.World, a core.Action) (*modelcheck.World, string, string) {
	t.Helper()
	var out modelcheck.Applied
	must(t, w.ApplyPlan(core.Plan{Row: fixtureRow("record"), Verdict: core.VerdictApply, Actions: []core.Action{a}}, a.Object, &out))
	return w, "begin " + string(a.Kind) + " " + string(a.Key), "end " + string(a.Kind) + " " + string(a.Key) + " "
}

// result returns the outcome of the last action result pending on w.
func result(t *testing.T, w *modelcheck.World) core.ActionOutcome {
	t.Helper()
	p, ok := w.Pending[len(w.Pending)-1].Payload.(core.ActionResultInput)
	if !ok {
		t.Fatalf("the last pending input is %T", w.Pending[len(w.Pending)-1].Payload)
	}
	return p.Outcome
}

// runOf returns the session of role on o and its run in progress.
func runOf(t *testing.T, w *modelcheck.World, role port.SessionKind, o core.ObjectRef) (ids.SessionID, ids.RunID) {
	t.Helper()
	for id, v := range w.Snapshot.Sessions {
		if r := w.Snapshot.Runs[v.Latest]; v.Role == role && v.Object == o && r != nil && !r.Ended {
			return id, v.Latest
		}
	}
	t.Fatalf("no %s session of %s %s with a run in progress: %+v", role, o.Kind, o.ID, w.Snapshot.Sessions)
	return "", ""
}

func runState(w *modelcheck.World, o core.ObjectRef) flow.RunState {
	switch o.Kind {
	case core.ObjectUnit:
		return w.Snapshot.Units[ids.ItemID(o.ID)].Flow.Run
	case core.ObjectTask:
		return w.Snapshot.Tasks[ids.ItemID(o.ID)].Run
	case core.ObjectReport:
		return w.Snapshot.Reports[ids.ReportID(o.ID)].Run
	}
	return flow.RunNone
}

// TestSessionStartsBegin checks each start kind: the run begun shows in the
// snapshot's sessions and runs with identifiers an equal history repeats,
// the done data echoes the brief, a start without a sandbox place ends its
// run as never started and its retry begins another run on the session, and
// a resend begins nothing.
func TestSessionStartsBegin(t *testing.T) {
	words := func(ref string) []core.CarriedItem {
		return []core.CarriedItem{{Kind: core.CarriedDelivery, Delivery: core.DeliveryWords, Ref: ref}}
	}
	cases := []struct {
		kind   core.ActionKind
		object core.ObjectRef
		role   port.SessionKind
		brief  core.SessionBrief
	}{
		{core.ActionStartEngineer, unitRef, port.SessionKindEngineer, core.SessionBrief{
			Purpose: core.PurposeEngineerImplement, PlanVersion: 1,
			Carried: []core.CarriedItem{{Kind: core.CarriedEngineerItem, Engineer: flow.EngineerItemAnswers, Since: t0}},
		}},
		{core.ActionStartEngineer, unitRef, port.SessionKindEngineer, core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: engineer}},
		{core.ActionStartReview, unitRef, port.SessionKindReviewer, core.SessionBrief{
			Purpose: core.PurposeReview, Submission: coretest.Submission, PlanVersion: 1, Carried: words("words-1"),
		}},
		{core.ActionStartArchitect, taskRef, port.SessionKindArchitect, core.SessionBrief{
			Purpose: core.PurposeArchitectWork, Carried: []core.CarriedItem{{Kind: core.CarriedQueueEntry, No: 5}},
		}},
		{core.ActionStartDispatcher, projectRef, port.SessionKindDispatcher, core.SessionBrief{
			Purpose: core.PurposeDispatcherCollate, DispatcherKind: flow.DispatcherCollation, Batches: []int64{1},
			Carried: []core.CarriedItem{{Kind: core.CarriedDispatcherEntry, No: 1}},
		}},
		{core.ActionStartTriage, reportRef, port.SessionKindTriager, core.SessionBrief{Purpose: core.PurposeTriage, Carried: words("words-2")}},
	}
	for _, c := range cases {
		payload, err := core.EncodeSessionBrief(c.brief)
		must(t, err)
		a := core.Action{Kind: c.kind, Project: project, Object: c.object, Key: ids.IdempotencyKey(c.kind + "/1"), Payload: payload}
		world := func() (*modelcheck.World, string, string) {
			return recorded(t, newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing), coretest.WithTask(task, flow.TaskDecomposing),
				coretest.WithReport(report, flow.ReportTriaging), coretest.WithSession(engineer, port.SessionKindEngineer, unitRef)), a)
		}
		w, begin, end := world()
		begun := take(t, w, begin)
		session, run := runOf(t, begun, c.role, c.object)
		again, _, _ := world()
		s2, r2 := runOf(t, take(t, again, begin), c.role, c.object)
		equal(t, string(c.kind)+": identifiers, equal history, state, submission", []any{
			s2, r2, runState(begun, c.object) != flow.RunNone,
			begun.Agent.Runs[run].Submission,
		}, []any{session, run, c.object != projectRef, c.brief.Submission})
		if c.brief.Session != "" && session != c.brief.Session {
			t.Errorf("%s resumed %s, want %s", c.kind, session, c.brief.Session)
		}

		got, err := core.DecodeSessionStarted(result(t, take(t, begun, end+"done")))
		must(t, err)
		equal(t, string(c.kind)+": done data", got, core.SessionStarted{
			Session: session, Run: run, Purpose: c.brief.Purpose, PlanVersion: c.brief.PlanVersion, Carried: c.brief.Carried,
		})

		begun.Budgets = map[string]int{decidetest.ClassNoSandboxPlace: 1, decidetest.ClassStartUnknown: 1, modelcheck.ClassRestart: 1}
		unknown := result(t, take(t, begun, end+"start-unknown"))
		equal(t, string(c.kind)+": start unknown: status, detail", []any{unknown.Status, unknown.Detail},
			[]any{core.StatusStartUnknown, "start result unknown"})
		unplaced := take(t, begun, end+"no-sandbox-place")
		shown := unplaced.Snapshot.Runs[run]
		equal(t, string(c.kind)+": no place: run not started, in progress, latest, state", []any{
			shown != nil && shown.Ended && shown.Outcome.Kind == port.OutcomeNotStarted, len(unplaced.Runs),
			unplaced.Snapshot.Sessions[session].Latest, runState(unplaced, c.object),
		}, []any{true, 0, ids.RunID(""), flow.RunNone})
		if s3, r3 := runOf(t, take(t, unplaced, begin), c.role, c.object); s3 != session || r3 == run {
			t.Errorf("%s: the retry began run %s of %s, want a new run of %s", c.kind, r3, s3, session)
		}
		for _, resend := range []*modelcheck.World{take(t, begun, "restart"), take(t, begun, end+"start-unknown")} {
			resent := take(t, resend, begin)
			got, err := core.DecodeSessionStarted(result(t, take(t, resent, end+"done")))
			must(t, err)
			equal(t, string(c.kind)+": resend: runs, run", []any{len(resent.Agent.Runs), got.Run}, []any{len(begun.Agent.Runs), run})
		}
	}
}

// TestSessionStartsResendWithoutPlace checks that a resend ending without a
// sandbox place leaves the run the start began as it is, since the resend
// never reached agent: after a start whose result is unknown, a resend
// ending with no sandbox place keeps the run in progress, and another resend
// ending done returns that run.
func TestSessionStartsResendWithoutPlace(t *testing.T) {
	payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeEngineerImplement, PlanVersion: 1})
	must(t, err)
	a := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "start-engineer/1", Payload: payload}
	w, begin, end := recorded(t, newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing)), a)
	begun := take(t, w, begin)
	session, run := runOf(t, begun, port.SessionKindEngineer, unitRef)
	begun.Budgets = map[string]int{decidetest.ClassNoSandboxPlace: 1, decidetest.ClassStartUnknown: 1}

	unplaced := take(t, take(t, take(t, begun, end+"start-unknown"), begin), end+"no-sandbox-place")
	shown := unplaced.Snapshot.Runs[run]
	equal(t, "no place on a resend: run ended, in progress, latest", []any{
		shown == nil || shown.Ended, len(unplaced.Runs), unplaced.Snapshot.Sessions[session].Latest,
	}, []any{false, 1, run})
	got, err := core.DecodeSessionStarted(result(t, take(t, take(t, unplaced, begin), end+"done")))
	must(t, err)
	equal(t, "done after the resends: session, run", []any{got.Session, got.Run}, []any{session, run})
}

// TestSessionStartsStopAndEnd checks that stop-run marks its run as asked to
// stop, a run the world no longer holds left as it is, and that end-session
// fails with cause session-running while the session's run has not ended and
// ends the session once it has.
func TestSessionStartsStopAndEnd(t *testing.T) {
	w := newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing),
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef), coretest.WithSessionRun(engineer, engineerRun))
	w.Snapshot.ProjectView.Policy.Loops.ActionRetries = 1
	w, begin, end := recorded(t, w, core.StopRunAction(project, engineer, engineerRun))
	stopped := take(t, take(t, w, begin), end+"done")
	equal(t, "stop asked", stopped.Snapshot.Runs[engineerRun].StopAsked, true)
	gone := core.StopRunAction(project, engineer, "0190a0b2-0000-7000-8000-0000000000ff")
	gone.Key = "stop-run/gone"
	g, begin, end := recorded(t, stopped.Clone(), gone)
	take(t, take(t, g, begin), end+"done")

	w, begin, end = recorded(t, stopped, core.EndSessionAction(project, engineer))
	failed := take(t, take(t, w, begin), end+"failed")
	equal(t, "refused: status, cause, session ended", []any{result(t, failed).Status, result(t, failed).Cause, failed.Snapshot.Sessions[engineer].Ended},
		[]any{core.StatusFailed, "session-running", false})
	if _, err := w.EndRun(engineerRun, port.Outcome{Kind: port.OutcomeStopped}); err != nil {
		t.Fatal(err)
	}
	ended := take(t, take(t, w, begin), end+"done")
	equal(t, "session ended", ended.Snapshot.Sessions[engineer].Ended, true)
}

// TestSessionRunsOutcomes checks the events that end a run in progress: each
// outcome of the table once under its class, the valid results as normal
// events, none once the run has ended, and only stopped once it was asked to
// stop.
func TestSessionRunsOutcomes(t *testing.T) {
	w := newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing),
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef), coretest.WithSessionRun(engineer, engineerRun))
	src := decidetest.SessionRuns(func(_ *modelcheck.World, s modelcheck.Session) []kinds.Result {
		if s.Role != modelcheck.RoleEngineer {
			return nil
		}
		return []kinds.Result{blocked}
	})
	type ending struct {
		class  string
		kind   port.OutcomeKind
		result string
	}
	ends := func(w *modelcheck.World) []ending {
		var out []ending
		labels := map[string]bool{}
		for _, ev := range src.Events(w) {
			c := w.Clone()
			ins, err := ev.Apply(c)
			must(t, err)
			var p core.RunInput
			ok := len(ins) == 1
			if ok {
				p, ok = ins[0].Payload.(core.RunInput)
			}
			o := c.Snapshot.Runs[engineerRun].Outcome
			if !ok || p.Run != engineerRun || o == nil || o.Kind != p.Outcome.Kind || labels[ev.Label] {
				t.Errorf("event %s gave %+v, the run ended with %+v", ev.Label, ins, o)
				continue
			}
			labels[ev.Label] = true
			e := ending{ev.Class, o.Kind, ""}
			if o.NeverConfirmedStarted {
				e.result = "unconfirmed"
			}
			if o.Result != nil && p.Result != nil {
				e.result = string(p.Result.ResultKind())
			}
			out = append(out, e)
		}
		return out
	}
	equal(t, "ends", ends(w), []ending{
		{decidetest.ClassRunStopped, port.OutcomeStopped, ""},
		{decidetest.ClassRunNoResult, port.OutcomeNoResult, ""},
		{decidetest.ClassRunInvalidResult, port.OutcomeInvalidResult, ""},
		{decidetest.ClassRunLost, port.OutcomeLost, ""},
		{decidetest.ClassRunLostUnconfirmed, port.OutcomeLost, "unconfirmed"},
		{decidetest.ClassRunServerError, port.OutcomeServerError, ""},
		{decidetest.ClassRunLoginExpired, port.OutcomeLoginExpired, ""},
		{decidetest.ClassRunRateLimited, port.OutcomeRateLimited, ""},
		{"", port.OutcomeValidResult, string(kinds.KindEngineerBlocked)},
	})

	ended := w.Clone()
	if _, err := ended.EndRun(engineerRun, port.Outcome{Kind: port.OutcomeNoResult}); err != nil {
		t.Fatal(err)
	}
	equal(t, "ends of an ended run", len(src.Events(ended)), 0)

	asked := w.Clone()
	must(t, asked.StopAsked(engineerRun))
	want := []ending{{"", port.OutcomeStopped, ""}}
	withResult := core.RunInput{Run: engineerRun, Session: engineer, Result: blocked, Outcome: port.Outcome{
		Kind: port.OutcomeStopped, Result: &port.Result{Kind: string(kinds.KindEngineerBlocked), Raw: []byte(`{}`)},
	}}
	if (core.Input{Kind: core.InputRunOutcome, Identity: withResult.Identity(), Project: project, At: t0, Payload: withResult}).Validate() == nil {
		want = append(want, ending{"", port.OutcomeStopped, string(kinds.KindEngineerBlocked)})
	}
	equal(t, "ends after a stop was asked", ends(asked), want)
}

// refusedMoves begins the start a on a world with a unit implementing and
// returns the moves that end it under the models StartRefusals(missing)
// gives, by label.
func refusedMoves(t *testing.T, a core.Action, missing func(*modelcheck.World, modelcheck.ActionRecord) []string) map[string]modelcheck.Move {
	t.Helper()
	m := sessionModel()
	m.Actions = decidetest.StartRefusals(missing)
	w, begin, _ := recorded(t, newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing)), a)
	w.Budgets = map[string]int{decidetest.ClassBackendUnreachable: 1, decidetest.ClassCredentialsMissing: 1}
	var begun *modelcheck.World
	must(t, m.Moves(w, func(mv modelcheck.Move) {
		if mv.Label == begin {
			begun = mv.To
		}
	}))
	if begun == nil {
		t.Fatalf("no move %q", begin)
	}
	out := map[string]modelcheck.Move{}
	must(t, m.Moves(begun, func(mv modelcheck.Move) { out[mv.Label] = mv }))
	return out
}

// TestStartRefusals checks the two refusals StartRefusals adds to a start:
// the sandbox backend unreachable and, for an engineer's start only, the
// credentials missing, each under its budget class, with the outcome the
// start handler gives, and with the run it began ended as never started for
// that reason, so the unit no longer shows a run. A start whose credentials
// are missing does not end done.
func TestStartRefusals(t *testing.T) {
	payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeEngineerImplement})
	must(t, err)
	a := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "start-engineer/1", Payload: payload}
	prefix := "end " + string(a.Kind) + " " + string(a.Key) + " "
	missing := func(*modelcheck.World, modelcheck.ActionRecord) []string { return []string{"B", "A", "B"} }
	moves := refusedMoves(t, a, missing)
	data, err := core.EncodeCredentialsMissing([]string{"A", "B"})
	must(t, err)
	for _, c := range []struct {
		status core.ActionStatus
		class  string
		want   core.ActionOutcome
		run    port.Outcome
	}{
		{
			core.StatusSandboxBackendUnreachable, decidetest.ClassBackendUnreachable,
			core.ActionOutcome{Status: core.StatusSandboxBackendUnreachable, Detail: "not started: backend_unreachable", Cause: "sandbox-backend"},
			port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedBackendUnreachable},
		},
		{
			core.StatusCredentialsMissing, decidetest.ClassCredentialsMissing,
			core.ActionOutcome{Status: core.StatusCredentialsMissing, Detail: "not started: credentials_missing", Data: data, Cause: "credential:A"},
			port.Outcome{Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedCredentialsMissing, MissingCredentials: []string{"A", "B"}},
		},
	} {
		mv, ok := moves[prefix+string(c.status)]
		if !ok {
			t.Errorf("no move ends the start %s", c.status)
			continue
		}
		var runs []port.Outcome
		for _, r := range mv.To.Agent.Runs {
			if r.Outcome != nil {
				runs = append(runs, *r.Outcome)
			}
		}
		equal(t, string(c.status)+": class, outcome, run, unit's run", []any{mv.Class, result(t, mv.To), runs, runState(mv.To, unitRef)},
			[]any{c.class, c.want, []port.Outcome{c.run}, flow.RunNone})
	}

	if _, ok := moves[prefix+string(core.StatusDone)]; ok {
		t.Error("a start whose credentials are missing ends done")
	}
	none := refusedMoves(t, a, nil)
	if _, ok := none[prefix+string(core.StatusCredentialsMissing)]; ok {
		t.Error("a start ends with credentials missing while none are")
	}
	if _, ok := none[prefix+string(core.StatusDone)]; !ok {
		t.Error("a start whose credentials are all there does not end done")
	}
	review := a
	review.Kind, review.Key = core.ActionStartReview, "start-review/1"
	review.Payload, err = core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeReview, Submission: coretest.Submission, PlanVersion: 1})
	must(t, err)
	if _, ok := refusedMoves(t, review, missing)["end "+string(review.Kind)+" "+string(review.Key)+" "+string(core.StatusCredentialsMissing)]; ok {
		t.Error("a review's start ends with credentials missing")
	}
}

// TestCredentialChecks executes a check-credentials action: it ends done,
// its data the names of its payload the model finds missing, none when it
// finds every name.
func TestCredentialChecks(t *testing.T) {
	a := credentials.CheckAction(project, "pending-1", []string{"A", "B"})
	for _, c := range []struct {
		missing []string
		want    string
	}{{[]string{"B"}, `{"names":["B"]}`}, {nil, `{"names":[]}`}} {
		var asked []string
		m := sessionModel()
		m.Actions = map[core.ActionKind]modelcheck.ActionModel{core.ActionCheckCredentials: decidetest.CredentialChecks(func(_ *modelcheck.World, names []string) []string {
			asked = names
			return c.missing
		})}
		w, begin, end := recorded(t, newWorld(t), a)
		var begun, done *modelcheck.World
		must(t, m.Moves(w, func(mv modelcheck.Move) {
			if mv.Label == begin {
				begun = mv.To
			}
		}))
		must(t, m.Moves(begun, func(mv modelcheck.Move) {
			if mv.Label == end+string(core.StatusDone) {
				done = mv.To
			}
		}))
		if done == nil {
			t.Fatal("the check does not end done")
		}
		got := result(t, done)
		equal(t, "names asked, data", []any{asked, string(got.Data)}, []any{[]string{"A", "B"}, c.want})
	}
}

// TestStartRunsNameTheirSession begins, in two worlds, starts under one key
// whose briefs differ in the session: one starts a new session, the other
// resumes the unit's engineer. Each run belongs to its own session, so the
// two runs have different identifiers, as a run of agent never changes its
// session.
func TestStartRunsNameTheirSession(t *testing.T) {
	var runs []ids.RunID
	for _, session := range []ids.SessionID{"", engineer} {
		payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: core.PurposeEngineerImplement, Session: session})
		must(t, err)
		a := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "start-engineer/1", Payload: payload}
		w, begin, _ := recorded(t, newWorld(t, coretest.WithUnit(unit, flow.UnitImplementing), coretest.WithSession(engineer, port.SessionKindEngineer, unitRef)), a)
		_, run := runOf(t, take(t, w, begin), port.SessionKindEngineer, unitRef)
		runs = append(runs, run)
	}
	if runs[0] == runs[1] {
		t.Errorf("the runs of a new session and of the resumed one are both %s", runs[0])
	}
}
