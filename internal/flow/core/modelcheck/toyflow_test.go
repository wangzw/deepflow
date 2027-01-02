package modelcheck_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The toy flow is the flow of the framework's own scenarios: one task whose
// units go from awaiting start to ended through an engineer's run, a
// review's run, the hand-over and landing, one unit implementing at a time.
// Its rules are fixtures written under headings of design-flow. The first
// unit starts implementing with its engineer's start recorded, the others
// wait to start, so the world it starts from is one the engine has decided.

// toyUnit is a unit of the toy flow with its sessions and their runs.
type toyUnit struct {
	id                     ids.ItemID
	name                   string
	engineer, review       ids.SessionID
	engineerRun, reviewRun ids.RunID
}

var toyUnits = []toyUnit{
	{
		"0190a0b2-0000-7000-8000-0000000000d1", "u1", "0190a0b2-0000-7000-8000-0000000000d2",
		"0190a0b2-0000-7000-8000-0000000000d3", "0190a0b2-0000-7000-8000-0000000000d4", "0190a0b2-0000-7000-8000-0000000000d5",
	},
	{
		"0190a0b2-0000-7000-8000-0000000000e1", "u2", "0190a0b2-0000-7000-8000-0000000000e2",
		"0190a0b2-0000-7000-8000-0000000000e3", "0190a0b2-0000-7000-8000-0000000000e4", "0190a0b2-0000-7000-8000-0000000000e5",
	},
}

const (
	triageSession ids.SessionID = "0190a0b2-0000-7000-8000-0000000000f1"
	triageRun     ids.RunID     = "0190a0b2-0000-7000-8000-0000000000f2"
)

const (
	toyResult core.TableInput = "toy-result"
	toyRun    core.TableInput = "toy-run"
	toyLanded core.TableInput = "toy-landed"
)

func toyRow(heading, name string) string { return "design-flow#" + heading + "|" + name }

var (
	resultRow   = toyRow("单元的判定表", "toy-result")
	runRow      = toyRow("单元的判定表", "toy-run")
	landedRow   = toyRow("单元的判定表", "toy-landed")
	startRow    = toyRow("单元的下一步", "toy-start")
	engineerRow = toyRow("单元的下一步", "toy-engineer")
	reviewRow   = toyRow("单元的下一步", "toy-review")
	handOverRow = toyRow("单元的下一步", "toy-hand-over")
	trainRow    = toyRow("单元的下一步", "toy-train")
	reportRow   = toyRow("单元的下一步", "toy-report")
	unitsRow    = toyRow("任务的判定表", "toy-units")
	endRow      = toyRow("任务的判定表", "toy-end")
)

// toyShape is how many units a toy flow has and whether it is short.
type toyShape struct {
	n     int
	short bool
}

// toyCeilings are the ceilings of the toy flows, at most 1.2 times the worlds
// measured: 116 for one unit with a restart, 16 for one unit's short flow
// and 115 for two units' short flow, both without.
var toyCeilings = map[toyShape]int{{1, false}: 139, {1, true}: 19, {2, true}: 138}

// toyFlow is the toy flow of n units. With short, a unit ends when its
// engineer submits; each other flag plants one defect.
type toyFlow struct {
	n     int
	short bool
	// impossible marks the cell of a landing unit as one that cannot occur.
	impossible bool
	// unregistered leaves approved units' action results without a rule.
	unregistered bool
	// anyAdvancing lets an advancing action go ahead beside an unfinished one.
	anyAdvancing bool
	// resume resumes the engineer while its run goes on.
	resume bool
	// noTrainRow gives a unit on train no next step.
	noTrainRow bool
	// noLanding leaves a landed unit on train.
	noLanding bool
	// endEarly ends the task once a unit submits, while its units are open.
	endEarly bool
	// noWorktree prepares no worktree for the units.
	noWorktree bool
	// reportRow registers a next-step row the flow never reaches.
	reportRow bool
	// notice puts a notice naming every unit in the task's mailbox.
	notice bool
	// openReport adds a cross-project report in triage whose triage session
	// has a run that nothing ends.
	openReport bool
	// decided replaces core.DecidedSet.
	decided func(*core.Snapshot, core.Input, []core.ObjectRef, core.Registered, core.Relations) core.Decided
	// noAgreement switches the agreement check off.
	noAgreement bool
}

func unitRefOf(id ids.ItemID) core.ObjectRef {
	return core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}
}

func toyUnitOf(id ids.ItemID) toyUnit {
	i := slices.IndexFunc(toyUnits, func(u toyUnit) bool { return u.id == id })
	return toyUnits[i]
}

func toyAction(kind core.ActionKind, id ids.ItemID, prefix string) *core.Action {
	return &core.Action{Kind: kind, Project: project, Object: unitRefOf(id), Key: ids.IdempotencyKey(prefix + "-" + toyUnitOf(id).name)}
}

// scenario returns the scenario of c with every built-in check and the rows
// the flow names.
func (c toyFlow) scenario(t testing.TB) modelcheck.Scenario {
	t.Helper()
	decided := c.decided
	if decided == nil {
		decided = core.DecidedSet
	}
	rows := []string{resultRow, runRow, startRow, engineerRow, unitsRow, endRow}
	if !c.short {
		rows = append(rows, landedRow, reviewRow, handOverRow, trainRow)
	}
	if c.reportRow {
		rows = append(rows, reportRow)
	}
	restarts := 1
	if c.short {
		restarts = 0
	}
	return modelcheck.Scenario{
		Name:  fmt.Sprintf("toy flow of %d units, short %v", c.n, c.short),
		World: c.world(t),
		Rules: c.rules(t),
		Stages: modelcheck.Stages{
			Routes:  toyRoutes,
			Decided: decided,
			Recheck: func(*core.Snapshot, core.Action) (bool, error) { return true, nil },
		},
		Actions: map[core.ActionKind]modelcheck.ActionModel{
			core.ActionStartEngineer: {Begin: beginRun(modelcheck.RoleEngineer), Outcomes: done},
			core.ActionStartReview:   {Begin: beginRun(modelcheck.RoleReview), Outcomes: done},
			core.ActionHandOver:      {Outcomes: done},
		},
		Sources:     []modelcheck.Source{{Name: "sessions", Events: sessionEvents}, {Name: "train", Events: trainEvents}},
		Budgets:     map[string]int{modelcheck.ClassRestart: restarts},
		Ceiling:     toyCeilings[toyShape{c.n, c.short}],
		Rows:        rows,
		NoAgreement: c.noAgreement,
	}
}

// world returns the world the toy flow starts from: the task waits for its
// units, the first unit implements with its engineer's start recorded and
// the others wait to start; each unit has an issue and a ready worktree.
func (c toyFlow) world(t testing.TB) *modelcheck.World {
	t.Helper()
	var infos []port.ItemInfo
	var named []ids.ItemID
	opts := []coretest.Option{nil}
	for i, tu := range toyUnits[:c.n] {
		named = append(named, tu.id)
		state, status := flow.UnitAwaitingStart, port.StatusRegistered
		edits := []coretest.UnitEdit{coretest.OfTask(task), func(u *core.UnitView) {
			u.Ledger.Issue = &port.IssueRef{Ref: "issue-" + tu.name}
			if !c.noWorktree {
				u.Flow.Worktree = &core.WorktreeRecord{Needed: true, ChangesCode: true, Ready: true, StartCommit: coretest.StartCommit}
			}
		}}
		if i == 0 {
			state, status, edits = flow.UnitImplementing, port.StatusStarted, append(edits, coretest.Advancing(core.ActionStartEngineer))
		}
		opts = append(opts, coretest.WithUnit(tu.id, state, edits...))
		infos = append(infos, port.ItemInfo{ID: tu.id, Kind: port.ItemKindUnit, Project: project, Task: task, Status: status})
	}
	opts[0] = coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
		v.Ledger.Units = infos
		if c.notice {
			v.Mailbox = []core.MailboxEntry{{Kind: flow.MailboxApproved, Units: named, Since: t0}}
		}
	})
	if c.openReport {
		opts = append(opts, coretest.WithReport(report, flow.ReportTriaging))
	}
	w, err := modelcheck.NewWorld(coretest.NewSnapshot(project, t0, opts...), &fixtureLedger{})
	if err != nil {
		t.Fatalf("new world: %v", err)
	}
	first := *w.Snapshot.Units[toyUnits[0].id].Flow.Advancing
	w.Actions = []modelcheck.ActionRecord{{Action: core.Action{
		Kind: first.Kind, Project: project, Object: first.Object, Key: first.Key,
	}, Phase: modelcheck.PhaseRecorded}}
	if c.openReport {
		s := modelcheck.Session{Role: modelcheck.RoleTriage, Object: core.ObjectRef{Kind: core.ObjectReport, ID: string(report)}}
		w.Sessions = map[ids.SessionID]modelcheck.Session{triageSession: s}
		w.Runs = map[modelcheck.Session]ids.RunID{s: triageRun}
	}
	return w
}

// rules returns the toy flow's rules with c's defects.
func (c toyFlow) rules(t testing.TB) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	add := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("registering the toy flow: %v", err)
		}
	}
	for _, s := range []flow.UnitState{flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitEnded} {
		if s != flow.UnitApproved || !c.unregistered {
			add(r.Units.Add(toyResult, s, core.WhereOwn, resultRow, resultRule))
		}
	}
	for _, s := range []flow.UnitState{flow.UnitImplementing, flow.UnitInReview} {
		add(r.Units.Add(toyRun, s, core.WhereOwn, runRow, c.runRule))
	}
	if c.impossible {
		add(r.Units.Add(toyLanded, flow.UnitOnTrain, core.WhereImpossible, landedRow, nil))
	} else {
		add(r.Units.Add(toyLanded, flow.UnitOnTrain, core.WhereOwn, landedRow, c.landedRule))
	}
	add(r.UnitNext.Add(flow.UnitAwaitingStart, 1, startRow, startRule))
	add(r.UnitNext.Add(flow.UnitImplementing, 1, engineerRow, c.engineerRule))
	add(r.UnitNext.Add(flow.UnitInReview, 1, reviewRow, advance(core.ActionStartReview, "review", reviewRow)))
	add(r.UnitNext.Add(flow.UnitApproved, 1, handOverRow, advance(core.ActionHandOver, "hand-over", handOverRow)))
	if !c.noTrainRow {
		add(r.UnitNext.Add(flow.UnitOnTrain, 1, trainRow, wait("train", trainRow)))
	}
	if c.reportRow {
		add(r.UnitNext.Add(flow.UnitHandlingTrainReport, 1, reportRow, wait("report", reportRow)))
	}
	add(r.TaskNext.Add(flow.TaskAwaitingUnits, 1, unitsRow, c.unitsRule))
	add(r.TaskNext.Add(flow.TaskVerifying, 1, endRow, endTask(endRow)))
	add(r.SetPrecondition(func(s *core.Snapshot, o core.ObjectRef, _ core.ActionKind) bool {
		switch {
		case c.anyAdvancing:
			return true
		case o.Kind == core.ObjectUnit:
			return s.Units[ids.ItemID(o.ID)].Flow.Advancing == nil
		}
		return s.Tasks[ids.ItemID(o.ID)].Advancing == nil
	}))
	return r
}

func discard(row string) core.Plan { return core.Plan{Row: row, Verdict: core.VerdictDiscard} }

// resultRule puts a unit handed over on train.
func resultRule(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	p, _ := in.Payload.(core.ActionResultInput)
	if p.Action.Kind != core.ActionHandOver || p.Outcome.Status != core.StatusDone {
		return discard(resultRow)
	}
	u := s.Units[ids.ItemID(o.ID)]
	rec := core.TrainRecord{
		Approval: u.Ledger.ValidApproval.ID, Priority: u.Ledger.Priority,
		Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain,
	}
	return core.Plan{Row: resultRow, Verdict: core.VerdictApply, Flow: []core.FlowWrite{core.TrainRecordWrite{Unit: u.Ledger.ID, Record: rec}}}
}

// runRule registers the submission of the engineer's run, or the unit's
// end in the short flow, and the approval of the review's run.
func (c toyFlow) runRule(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	p, _ := in.Payload.(core.RunInput)
	tu := toyUnitOf(ids.ItemID(o.ID))
	l := s.Units[tu.id].Ledger
	var lw port.LedgerWrite
	switch {
	case p.Session == tu.engineer && c.short:
		lw = port.RecordEvent{Item: tu.id, Payload: port.Completed{}}
	case p.Session == tu.engineer && l.ValidSubmission == "":
		lw = port.RegisterSubmission{Unit: tu.id, PlanVersion: l.Current}
	case p.Session == tu.review && l.ValidApproval == nil:
		lw = port.RecordEvent{Item: tu.id, Payload: port.Approved{Submission: l.ValidSubmission}}
	default:
		return discard(runRow)
	}
	return core.Plan{Row: runRow, Verdict: core.VerdictApply, Ledger: []port.LedgerWrite{lw}}
}

// landedRule ends a unit that landed.
func (c toyFlow) landedRule(_ *core.Snapshot, _ core.Input, o core.ObjectRef) core.Plan {
	if c.noLanding {
		return discard(landedRow)
	}
	id := ids.ItemID(o.ID)
	return core.Plan{
		Row: landedRow, Verdict: core.VerdictApply,
		Ledger: []port.LedgerWrite{port.RecordEvent{Item: id, Payload: port.Completed{}}},
		Flow:   []core.FlowWrite{core.EngineRecordWrite{Unit: id, Ended: true}},
	}
}

// startRule starts a unit's engineer when no other unit implements and no
// unit before it waits to start.
func startRule(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	id := ids.ItemID(o.ID)
	for other := range s.Units {
		state, _ := s.UnitState(other)
		if other != id && (state == flow.UnitImplementing || state == flow.UnitAwaitingStart && other < id) {
			return core.Next{Object: o, Wait: "quota", Row: startRow}, true
		}
	}
	return core.Next{
		Object: o, Action: toyAction(core.ActionStartEngineer, id, "start"), Row: startRow,
		Ledger: []port.LedgerWrite{port.RecordEvent{Item: id, Payload: port.Started{}}},
	}, true
}

func (c toyFlow) engineerRule(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	if c.resume && s.Units[ids.ItemID(o.ID)].Flow.Advancing == nil {
		return core.Next{Object: o, Action: toyAction(core.ActionStartEngineer, ids.ItemID(o.ID), "resume"), Row: engineerRow}, true
	}
	return core.Next{Object: o, Wait: "engineer", Row: engineerRow}, true
}

func (c toyFlow) unitsRule(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	for _, u := range s.Units {
		if c.endEarly && u.Ledger.ValidSubmission != "" {
			return endTask(unitsRow)(s, o)
		}
	}
	return wait("units", unitsRow)(s, o)
}

func advance(kind core.ActionKind, prefix, row string) core.NextRule {
	return func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Action: toyAction(kind, ids.ItemID(o.ID), prefix), Row: row}, true
	}
}

func wait(reason core.WaitReason, row string) core.NextRule {
	return func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Wait: reason, Row: row}, true
	}
}

func endTask(row string) core.NextRule {
	return func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Row: row, Ledger: []port.LedgerWrite{port.RecordEvent{Item: ids.ItemID(o.ID), Payload: port.Completed{}}}}, true
	}
}

// toyRoutes routes an action result and a run's result to its unit's cell, a
// landing to the landed unit's cell, and a ledger change to its item.
func toyRoutes(s *core.Snapshot, _ []modelcheck.ActionRecord, in core.Input) ([]core.Route, error) {
	unit := func(input core.TableInput, id ids.ItemID) []core.Route {
		return []core.Route{{Table: core.TableUnits, Input: input, Object: unitRefOf(id)}}
	}
	switch p := in.Payload.(type) {
	case core.ActionResultInput:
		return unit(toyResult, ids.ItemID(p.Action.Object.ID)), nil
	case core.RunInput:
		for _, tu := range toyUnits {
			if p.Session == tu.engineer || p.Session == tu.review {
				return unit(toyRun, tu.id), nil
			}
		}
	case core.TrainInput:
		return unit(toyLanded, p.Event.Entry.Unit), nil
	case core.LedgerInput:
		o := unitRefOf(p.Change.Item)
		if s.Tasks[p.Change.Item] != nil {
			o.Kind = core.ObjectTask
		}
		return []core.Route{{Table: core.TableTrigger, Object: o}}, nil
	}
	return nil, fmt.Errorf("the toy flow routes no input %s %s", in.Kind, in.Identity)
}

func done(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
	return []modelcheck.Outcome{outcome(core.StatusDone, "")}
}

// beginRun starts the run of the role's session on the action's unit; a
// resend finds the run it started before.
func beginRun(role modelcheck.Role) func(*modelcheck.World, modelcheck.ActionRecord) error {
	return func(w *modelcheck.World, r modelcheck.ActionRecord) error {
		if r.Begun {
			return nil
		}
		tu := toyUnitOf(ids.ItemID(r.Action.Object.ID))
		id, run := tu.engineer, tu.engineerRun
		if role == modelcheck.RoleReview {
			id, run = tu.review, tu.reviewRun
		}
		s := modelcheck.Session{Role: role, Object: r.Action.Object}
		if w.Sessions == nil {
			w.Sessions = map[ids.SessionID]modelcheck.Session{}
		}
		if w.Runs == nil {
			w.Runs = map[modelcheck.Session]ids.RunID{}
		}
		w.Sessions[id], w.Runs[s] = s, run
		return nil
	}
}

// sessionEvents ends each run in progress whose result is not pending: the
// engineer's with a submission, the review's with an approval. Each names
// the fact it is.
func sessionEvents(w *modelcheck.World) []modelcheck.Event {
	var out []modelcheck.Event
	for _, tu := range toyUnits {
		for _, r := range []struct {
			role    modelcheck.Role
			session ids.SessionID
			run     ids.RunID
			what    string
		}{{modelcheck.RoleEngineer, tu.engineer, tu.engineerRun, "submits"}, {modelcheck.RoleReview, tu.review, tu.reviewRun, "approves"}} {
			if w.Runs[modelcheck.Session{Role: r.role, Object: unitRefOf(tu.id)}] != r.run || slices.ContainsFunc(w.Pending, func(in core.Input) bool {
				p, ok := in.Payload.(core.RunInput)
				return ok && p.Run == r.run
			}) {
				continue
			}
			in := coretest.Run(project, w.Snapshot.Now, r.run, r.session, "", nil)
			fact := tu.name + " " + r.what
			out = append(out, modelcheck.Event{Label: fact, Fact: fact, Apply: func(*modelcheck.World) ([]core.Input, error) {
				return []core.Input{in}, nil
			}})
		}
	}
	return out
}

// trainEvents lands each unit on train that has no landing in the stream, a
// fact each.
func trainEvents(w *modelcheck.World) []modelcheck.Event {
	var out []modelcheck.Event
	for i, tu := range toyUnits {
		u := w.Snapshot.Units[tu.id]
		if u == nil || u.Flow.Train == nil || slices.ContainsFunc(w.TrainEvents, func(e port.TrainEvent) bool { return e.Entry.Unit == tu.id }) {
			continue
		}
		e := port.TrainEvent{
			Project: project, Seq: int64(i + 1), Kind: port.TrainEventLanded, At: w.Snapshot.Now,
			Entry: &port.EntryRef{Unit: tu.id, Approval: u.Flow.Train.Approval}, Payload: port.LandedPayload{},
		}
		out = append(out, modelcheck.Event{Label: tu.name + " lands", Fact: tu.name + " lands", Apply: func(w *modelcheck.World) ([]core.Input, error) {
			w.TrainEvents = append(w.TrainEvents, e)
			return nil, nil
		}})
	}
	return out
}

// TestToyFlowReachesEnd explores the toy flow of one unit with a restart:
// every built-in property holds, the decided set agrees with deciding every
// open object, the end is reachable from every world and every row the flow
// names but the start's is named; the unit starts implementing, so only a
// second unit names the start's row (TestAgreement).
func TestToyFlowReachesEnd(t *testing.T) {
	pinned(t, modelcheck.Run(t, endScenario(t)), counts{130, 275, 20})
}

// endScenario is the toy flow of one unit with a restart, without the
// start's row.
func endScenario(t testing.TB) modelcheck.Scenario {
	t.Helper()
	sc := toyFlow{n: 1}.scenario(t)
	sc.Rows = slices.DeleteFunc(sc.Rows, func(r string) bool { return r == startRow })
	return sc
}

// TestRowsNamedAtRunTime checks the rows' coverage at run time: a row the
// scenario lists that no plan or next step names over the explored worlds is
// reported.
func TestRowsNamedAtRunTime(t *testing.T) {
	sc := toyFlow{n: 1, short: true, reportRow: true}.scenario(t)
	sc.Rows = []string{engineerRow, reportRow}
	f := &failures{TB: t}
	pinned(t, modelcheck.Run(f, sc), counts{16, 23, 7})
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], reportRow) {
		t.Errorf("reported %q, want the row %s never named", f.errs, reportRow)
	}
}
