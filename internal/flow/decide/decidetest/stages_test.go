package decidetest_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestStagesWireRules checks that the stages reach a fixture rule on a real
// row through core.RouteInput over the snapshot, register it with the
// rules' Register, take the next step from NextStep and the decided set from
// core.DecidedSet, and re-check with the caller's function, none without
// one.
func TestStagesWireRules(t *testing.T) {
	var registered, decided int
	r := &core.Rules{}
	must(t, r.Units.Add(rowStopped, flow.UnitImplementing, core.WhereOwn, fixtureRow(string(rowStopped)),
		func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
			registered++
			return core.Plan{Row: fixtureRow(string(rowStopped)), Verdict: core.VerdictDiscard}
		}))
	must(t, r.UnitNext.Add(flow.UnitImplementing, 1, fixtureRow("next"), func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		decided++
		return core.Next{Object: o, Wait: "fixture", Row: fixtureRow("next")}, true
	}))
	var rechecked []core.Action
	st := decidetest.Stages(r, func(_ *core.Snapshot, a core.Action) (bool, error) {
		rechecked = append(rechecked, a)
		return false, nil
	})
	if st.Routes == nil || st.Register == nil || st.Next == nil || st.Decided == nil || st.Recheck == nil {
		t.Fatal("a stage is missing")
	}
	s := coretest.NewSnapshot(project, t0, coretest.WithUnit(unit, flow.UnitImplementing),
		coretest.WithSession(engineer, port.SessionKindEngineer, unitRef),
		coretest.WithSessionRun(engineer, engineerRun, func(v *core.RunView) { v.Ended, v.Outcome = true, &port.Outcome{Kind: port.OutcomeStopped} }))
	in := coretest.Run(project, t0, engineerRun, engineer, "", nil)
	routes, err := st.Routes(s, nil, in)
	must(t, err)
	equal(t, "routes", routes, []core.Route{{Table: core.TableUnits, Input: rowStopped, Object: unitRef}})
	p, err := st.Register(s, in, routes[0])
	must(t, err)
	n, ok, err := st.Next(s, unitRef)
	must(t, err)
	equal(t, "row, rule calls, next step", []any{p.Row, registered, n.Row, ok, decided}, []any{fixtureRow(string(rowStopped)), 1, fixtureRow("next"), true, 1})
	if d := st.Decided(s, in, []core.ObjectRef{unitRef}, core.Registered{}, core.RelationsOf(s)); !slices.Contains(d.Items, unit) {
		t.Errorf("decided set %+v lacks the unit", d)
	}
	start := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "start-1"}
	due, err := st.Recheck(s, start)
	must(t, err)
	equal(t, "re-check, calls", []any{due, rechecked}, []any{false, []core.Action{start}})
	if decidetest.Stages(&core.Rules{}, nil).Recheck != nil {
		t.Error("stages without a re-check have one")
	}
}

// TestStandInPrecondition checks each refusal of the stand-in precondition
// and that a rule set keeps a precondition of its own.
func TestStandInPrecondition(t *testing.T) {
	hold := func(reason flow.HoldReason, released bool) port.Hold {
		h := port.Hold{ID: "0190a0b2-0000-7000-8000-0000000000b1", Reason: string(reason), PlacedAt: t0}
		if released {
			h.ReleasedAt = &t0
		}
		return h
	}
	onUnit := func(hs ...port.Hold) coretest.Option {
		return coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), func(u *core.UnitView) { u.Ledger.Holds = hs })
	}
	onTask := func(h port.Hold) coretest.Option {
		return coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) { v.Ledger.Holds = []port.Hold{h} })
	}
	paused := coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &t0 })
	stopped := coretest.WithProjectView(func(p *core.ProjectView) {
		p.DispatchStops = []core.DispatchStop{{Reason: flow.DispatchStopLoginExpired, Since: t0}}
	})
	atLimit := func(role port.SessionKind) []coretest.Option {
		return []coretest.Option{
			coretest.WithSession(engineer, role, unitRef), coretest.WithSessionRun(engineer, engineerRun),
			coretest.WithStall(core.StallView{Kind: flow.StallNoValidResult, Object: unitRef, Run: engineerRun, Since: t0}),
		}
	}
	running := func(role port.SessionKind, o core.ObjectRef, edits ...func(*core.RunView)) []coretest.Option {
		return []coretest.Option{coretest.WithSession(engineer, role, o), coretest.WithSessionRun(engineer, engineerRun, edits...)}
	}
	ended := func(v *core.RunView) { v.Ended = true }
	architectStopping := coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) { v.Run = flow.RunStopRequested })
	triaging := coretest.WithReport(report, flow.ReportTriaging)
	start, check := core.ActionStartEngineer, core.ActionCheckSubmission
	advancing := &core.ActionRef{Kind: start, Key: "advancing-1", Object: unitRef}
	unitAdvancing := coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), coretest.Advancing(start))
	taskAdvancing := coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) { v.Advancing = advancing })
	reportAdvancing := coretest.WithReport(report, flow.ReportTriaging, func(v *core.ReportView) { v.Advancing = advancing })
	projectAdvancing := coretest.WithProjectView(func(p *core.ProjectView) { p.Advancing = advancing })
	cases := []struct {
		name   string
		opts   []coretest.Option
		object core.ObjectRef
		kind   core.ActionKind
		want   bool
	}{
		{"nothing holds it back", nil, unitRef, start, true},
		{"a released hold", []coretest.Option{onUnit(hold(flow.HoldHalted, true))}, unitRef, start, true},
		{"a hold on the unit", []coretest.Option{onUnit(hold(flow.HoldDefinitionConflict, false))}, unitRef, check, false},
		{"a hold on the unit's task", []coretest.Option{onTask(hold(flow.HoldAwaitingArchitect, false))}, unitRef, check, false},
		{"a hold on the task", []coretest.Option{onTask(hold(flow.HoldHalted, false))}, taskRef, core.ActionStartArchitect, false},
		{"paused by the user", []coretest.Option{onUnit(hold(flow.HoldUserPause, false))}, unitRef, check, false},
		{"a paused project", []coretest.Option{paused}, unitRef, check, false},
		{"a stop of dispatch, a start", []coretest.Option{stopped}, unitRef, start, false},
		{"a stop of dispatch, another kind", []coretest.Option{stopped}, unitRef, check, true},
		{"the engineer at its limit, a start", atLimit(port.SessionKindEngineer), unitRef, start, false},
		{"the engineer at its limit, another kind", atLimit(port.SessionKindEngineer), unitRef, check, true},
		{"the reviewer at its limit, an engineer start", atLimit(port.SessionKindReviewer), unitRef, start, true},
		{"an unfinished advancing action on the unit", []coretest.Option{unitAdvancing}, unitRef, check, false},
		{"an unfinished advancing action on the task", []coretest.Option{taskAdvancing}, taskRef, core.ActionStartArchitect, false},
		{"an unfinished advancing action on the report", []coretest.Option{reportAdvancing}, reportRef, core.ActionStartTriage, false},
		{"an unfinished advancing action of the project", []coretest.Option{projectAdvancing}, projectRef, core.ActionStartDispatcher, false},
		{"an unfinished advancing action on another object", []coretest.Option{taskAdvancing}, unitRef, check, true},
		{"a hold awaiting re-review", []coretest.Option{onUnit(hold(flow.HoldAwaitingReReview, false))}, unitRef, start, true},
		{"a hold awaiting re-review and another", []coretest.Option{onUnit(hold(flow.HoldAwaitingReReview, false), hold(flow.HoldHalted, false))}, unitRef, start, false},
		{"the architect running", running(port.SessionKindArchitect, taskRef), taskRef, core.ActionStartArchitect, false},
		{"the architect asked to stop", []coretest.Option{architectStopping}, taskRef, core.ActionStartArchitect, false},
		{"the architect's run ended", running(port.SessionKindArchitect, taskRef, ended), taskRef, core.ActionStartArchitect, true},
		{"the triager running", append(running(port.SessionKindTriager, reportRef), triaging), reportRef, core.ActionStartTriage, false},
		{"the dispatcher running", running(port.SessionKindDispatcher, projectRef), projectRef, core.ActionStartDispatcher, false},
		{"the engineer running, an action about the unit", running(port.SessionKindEngineer, unitRef), unitRef, check, true},
		{"the architect running, an action about a unit of the task", running(port.SessionKindArchitect, taskRef), unitRef, check, true},
	}
	for _, c := range cases {
		opts := append([]coretest.Option{coretest.WithTask(task, flow.TaskAwaitingUnits), coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task))}, c.opts...)
		s := coretest.NewSnapshot(project, t0, opts...)
		if got := decidetest.StandInPrecondition(s, c.object, c.kind); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}

	s := coretest.NewSnapshot(project, t0, coretest.WithUnit(unit, flow.UnitImplementing), paused)
	own := &core.Rules{}
	must(t, own.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return true }))
	bare := &core.Rules{}
	decidetest.Stages(own, nil)
	decidetest.Stages(bare, nil)
	p, _ := own.Precondition()
	q, ok := bare.Precondition()
	equal(t, "own precondition, stand-in registered, stand-in", []any{p(s, unitRef, check), ok, ok && q(s, unitRef, check)}, []any{true, true, false})
}

// TestReportRecheckStandIn checks the re-check of a triage session's start:
// due while the report is being handled and the precondition allows it, the
// start itself not counting as the report's unfinished advancing action; the
// caller's re-check left for every other object.
func TestReportRecheckStandIn(t *testing.T) {
	var asked []core.Action
	st := decidetest.Stages(&core.Rules{}, func(_ *core.Snapshot, a core.Action) (bool, error) {
		asked = append(asked, a)
		return true, nil
	})
	if st.Recheck == nil {
		t.Fatal("no re-check stage")
	}
	triage := core.Action{Kind: core.ActionStartTriage, Project: project, Object: reportRef, Key: "triage-1"}
	paused := coretest.WithProjectView(func(p *core.ProjectView) { p.PausedSince = &t0 })
	startUnfinished := func(v *core.ReportView) {
		v.Advancing = &core.ActionRef{Kind: triage.Kind, Key: triage.Key, Object: reportRef}
	}
	cases := []struct {
		name string
		opts []coretest.Option
		want bool
	}{
		{"triaging", []coretest.Option{coretest.WithReport(report, flow.ReportTriaging)}, true},
		{"triaging, the start itself unfinished", []coretest.Option{coretest.WithReport(report, flow.ReportTriaging, startUnfinished)}, true},
		{"awaiting the user", []coretest.Option{coretest.WithReport(report, flow.ReportAwaitingUser)}, true},
		{"declined", []coretest.Option{coretest.WithReport(report, flow.ReportDeclined)}, false},
		{"withdrawn", []coretest.Option{coretest.WithReport(report, flow.ReportWithdrawn)}, false},
		{"completed", []coretest.Option{coretest.WithReport(report, flow.ReportCompleted)}, false},
		{"not in the snapshot", nil, false},
		{"triaging in a paused project", []coretest.Option{coretest.WithReport(report, flow.ReportTriaging), paused}, false},
	}
	for _, c := range cases {
		due, err := st.Recheck(coretest.NewSnapshot(project, t0, c.opts...), triage)
		if err != nil || due != c.want {
			t.Errorf("%s: %v, %v, want %v", c.name, due, err, c.want)
		}
	}
	start := core.Action{Kind: core.ActionStartEngineer, Project: project, Object: unitRef, Key: "start-1"}
	due, err := st.Recheck(coretest.NewSnapshot(project, t0), start)
	must(t, err)
	equal(t, "unit start: due, the caller asked", []any{due, asked}, []any{true, []core.Action{start}})
}
