package decide_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
	"github.com/wangzw/deepflow/internal/flow/decide/review"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project      ids.ProjectID    = "0190a0b2-0000-7000-8000-000000000001"
	unit         ids.ItemID       = "0190a0b2-0000-7000-8000-0000000000c1"
	task         ids.ItemID       = "0190a0b2-0000-7000-8000-0000000000c2"
	engineer     ids.SessionID    = "0190a0b2-0000-7000-8000-0000000000d1"
	engineerRun  ids.RunID        = "0190a0b2-0000-7000-8000-0000000000d2"
	architect    ids.SessionID    = "0190a0b2-0000-7000-8000-0000000000d3"
	architectRun ids.RunID        = "0190a0b2-0000-7000-8000-0000000000d4"
	submission                    = coretest.Submission
	earlier      ids.SubmissionID = "0190a0b2-0000-7000-8000-0000000000a8"
	base         port.Commit      = "00000000000000000000000000000000000000b1"
	tip          port.Commit      = "00000000000000000000000000000000000000b2"
)

var (
	t0            = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	reviewUnitRef = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}
)

// The rows of the review package the scenarios name (section 3.1 of the
// unit's rows and the architect's conclusion on review issues).
const (
	rowConclusion      = "design-flow#评审中|评审的结论"
	rowReReview        = "design-flow#各状态通用的规定|重审的结论"
	rowCollation       = "design-flow#各状态通用的规定|对照新计划的结论"
	rowNextCollate     = "design-flow#单元的下一步|评审中、已批准、在合并列车上、处理上车问题/新计划还没有对照"
	rowNextReReview    = "design-flow#单元的下一步|已批准、在合并列车上、处理上车问题/有“等重审”的搁置"
	rowNextReview      = "design-flow#单元的下一步|评审中/其余"
	rowLook            = "design-flow#实施中|到点再看"
	rowResume          = "design-flow#实施中|到点恢复"
	rowResumeLate      = "design-flow#迟到或重复的输入|到点恢复"
	rowRevisitAnswer   = "design-flow#各状态通用的规定|engineer 的待定事项和用户的答复"
	rowIssuesConcluded = "design-flow#交给 architect 的事和它的结论|评审或重审指出的计划或设计问题"
)

// The inputs of "输入的清单" and the rows of other decision units the
// scenarios reach and decide.Rules has no rule for yet.
const (
	inReply     core.TableInput = "用户的话和对它的答复"
	inTaskReply core.TableInput = "用户对 architect 说的话"
	inReleased  core.TableInput = "一条搁置解除"
	inUnitEnded core.TableInput = "名下一个单元结束"
	inSubmit    core.TableInput = "可以送审或报告"
	inChecked   core.TableInput = "送审核对的结果"
	inMatter    core.TableInput = "对交办的事的结论"
	inAnswer    core.TableInput = "engineer 的待定事项和用户的答复"
	inDecisions core.TableInput = "新的决策"
	inTrainHold core.TableInput = "搁置和解除的结果"
	inStart     core.TableInput = "启动、恢复和结束会话，其中启动和恢复另有没有名额、沙箱后端连不上和凭证取不到这几种没有启动，以及启动的结果未知"
	inSend      core.TableInput = "停下的消息，中断和终止，投递"
)

var (
	unitStates = []flow.UnitState{
		flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitInReview,
		flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport, flow.UnitEnded,
	}
	taskStates = []flow.TaskState{flow.TaskEnded, flow.TaskWithdrawing, flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying}
)

// Positions in design-flow "单元的下一步" the fixture next steps take.
const (
	posCheck     = 11
	posEngineer  = 12
	posWait      = 14
	posApproved  = 24
	posOnTrain   = 25
	posTaskWaits = 1
)

func must(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// fixtureRow is the row a fixture rule names.
func fixtureRow(name string) string { return "design-flow#fixture|" + name }

// fixtures adds rules for the cells and next-step rows the scenarios reach
// that decide.Rules leaves without a rule, the rows of decision units not
// landed yet; a cell or row that has a rule keeps it. used lists the fixture
// rows added, in order.
type fixtures struct {
	t    testing.TB
	r    *core.Rules
	used []string
}

func (f *fixtures) note(row string) {
	if !slices.Contains(f.used, row) {
		f.used = append(f.used, row)
	}
}

func (f *fixtures) unit(in core.TableInput, rule core.RegisterRule, states ...flow.UnitState) {
	f.t.Helper()
	if len(states) == 0 {
		states = unitStates
	}
	for _, s := range states {
		if _, ok := f.r.Units.Lookup(in, s); !ok {
			must(f.t, f.r.Units.Add(in, s, core.WhereOwn, fixtureRow(string(in)), rule))
			f.note(fixtureRow(string(in)))
		}
	}
}

func (f *fixtures) task(in core.TableInput, rule core.RegisterRule) {
	f.t.Helper()
	for _, s := range taskStates {
		if _, ok := f.r.Tasks.Lookup(in, s); !ok {
			must(f.t, f.r.Tasks.Add(in, s, core.WhereOwn, fixtureRow(string(in)), rule))
			f.note(fixtureRow(string(in)))
		}
	}
}

func (f *fixtures) other(in core.TableInput, rule core.RegisterRule) {
	f.t.Helper()
	if _, ok := f.r.Other.Lookup(in); !ok {
		must(f.t, f.r.Other.Add(in, fixtureRow(string(in)), rule))
		f.note(fixtureRow(string(in)))
	}
}

func (f *fixtures) next(state flow.UnitState, position int, name string, rule core.NextRule) {
	f.t.Helper()
	switch err := f.r.UnitNext.Add(state, position, fixtureRow(name), rule); {
	case err == nil:
		f.note(fixtureRow(name))
	case !errors.Is(err, core.ErrDuplicate):
		f.t.Fatal(err)
	}
}

func (f *fixtures) taskNext(name string, rule core.NextRule) {
	f.t.Helper()
	for _, s := range taskStates {
		switch err := f.r.TaskNext.Add(s, posTaskWaits, fixtureRow(name), rule); {
		case err == nil:
			f.note(fixtureRow(name))
		case !errors.Is(err, core.ErrDuplicate):
			f.t.Fatal(err)
		}
	}
}

// register adds the fixture rules: an action result of a session action,
// the result of sending a run the message to stop, the words of a result or
// of the user, a released hold, the result of asking train to hold or
// release a unit and a unit's end change nothing,
// except that a done start takes the engineer items it carried and a user's
// words to a unit's engineer become an engineer item; an engineer's
// submission registers a submission with its commits; the
// submission check the engine owes after the architect rejected every
// issue approves the latest submission; the architect's decisions are
// registered and its conclusion on an entry of origin review-plan-issues is
// review.IssuesConcluded; the user's answer to a pending item is registered
// and, for the unit, review.RevisitAnswered, the other choices going to the
// architect's queue. The next steps of an implementing unit check the
// submission the engine owes and resume the engineer with the items for
// it, and otherwise wait; an approved unit and one on the train wait, and
// so does the task.
func (f *fixtures) register() {
	f.other(inStart, startResult(fixtureRow(string(inStart))))
	f.other(inSend, discard(fixtureRow(string(inSend))))
	f.unit(inReply, userWords(fixtureRow(string(inReply))))
	f.task(inTaskReply, discard(fixtureRow(string(inTaskReply))))
	f.unit(inReleased, discard(fixtureRow(string(inReleased))))
	f.unit(inTrainHold, discard(fixtureRow(string(inTrainHold))))
	f.task(inUnitEnded, discard(fixtureRow(string(inUnitEnded))))
	f.unit(inSubmit, submitted(fixtureRow(string(inSubmit))), flow.UnitImplementing)
	f.unit(inChecked, checked(fixtureRow(string(inChecked))), flow.UnitImplementing)
	f.other(inDecisions, decisions(fixtureRow(string(inDecisions))))
	f.unit(inMatter, concluded)
	f.unit(inAnswer, reviewAnswered(fixtureRow(string(inAnswer))))
	f.next(flow.UnitImplementing, posCheck, "实施中/核对送审", checkNext)
	f.next(flow.UnitImplementing, posEngineer, "实施中/恢复 engineer", reviewEngineerNext)
	f.next(flow.UnitImplementing, posWait, "实施中/等待", waitNext("实施中/等待"))
	f.next(flow.UnitApproved, posApproved, "已批准/等待", waitNext("已批准/等待"))
	f.next(flow.UnitOnTrain, posOnTrain, "在合并列车上/等待", waitNext("在合并列车上/等待"))
	f.taskNext("任务/等待", waitNext("任务/等待"))
}

func discard(row string) core.RegisterRule {
	return func(*core.Snapshot, core.Input, core.ObjectRef) core.Plan {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
}

func apply(row string) core.Plan { return core.Plan{Row: row, Verdict: core.VerdictApply} }

func startResult(row string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
		if stall := core.RetryLimitStall(in); stall != nil {
			p := apply(row)
			p.Flow = stall
			return p
		}
		r, ok := in.Payload.(core.ActionResultInput)
		if !ok || r.Action.Kind != core.ActionStartEngineer || r.Outcome.Status != core.StatusDone {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		started, err := core.DecodeSessionStarted(r.Outcome)
		if err != nil {
			return core.Plan{Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: "the start data cannot be read"}}
		}
		p := apply(row)
		for _, c := range started.Carried {
			if c.Kind == core.CarriedEngineerItem {
				p.Flow = append(p.Flow, core.EngineerItemWrite{
					Unit: ids.ItemID(r.Action.Object.ID), Item: core.EngineerItem{Kind: c.Engineer, Since: c.Since}, Removed: true,
				})
			}
		}
		return p
	}
}

func userWords(row string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
		c, ok := in.Payload.(core.ControlInput)
		if state, err := s.UnitState(ids.ItemID(o.ID)); !ok || err != nil || state != flow.UnitImplementing {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		if _, ok := c.Request.Control.(flow.TellSession); !ok {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		p := apply(row)
		p.Flow = []core.FlowWrite{core.EngineerItemWrite{Unit: ids.ItemID(o.ID), Item: core.EngineerItem{Kind: flow.EngineerItemUserMessage, Since: s.Now}}}
		return p
	}
}

func runBy(run ids.RunID, reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindRun, Run: run}, Reason: reason}
}

func submitted(row string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
		run, ok := in.Payload.(core.RunInput)
		r, isSubmit := run.Result.(*kinds.EngineerSubmit)
		if !ok || !isSubmit {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		id := ids.ItemID(o.ID)
		p := apply(row)
		p.Ledger = []port.LedgerWrite{port.RegisterSubmission{
			Unit: id, PlanVersion: s.Units[id].Ledger.Current,
			Commits:  &port.CommitRange{Base: port.Commit(r.Commits.Base), Tip: port.Commit(r.Commits.Head)},
			Evidence: &port.Artifact{Path: string(r.Evidence.Path), Digest: "sha256:e"},
			Size:     &port.ChangeSize{Files: 1, CodeAdded: 1},
			By:       runBy(run.Run, "the engineer submitted"),
		}}
		return p
	}
}

func checked(row string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
		r, ok := in.Payload.(core.ActionResultInput)
		id := ids.ItemID(o.ID)
		rec := s.Units[id].Flow.Engine
		if !ok || r.Outcome.Status != core.StatusDone || rec.EngineCheck == nil {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		sub := rec.EngineCheck.Submission
		rec.EngineCheck = nil
		p := apply(row)
		p.Ledger = []port.LedgerWrite{port.RecordEvent{
			Item: id, Payload: port.Approved{Submission: sub},
			By: port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "the check the engine owed passed"},
		}}
		p.Flow = []core.FlowWrite{core.EngineRecordWrite{Unit: id, Record: rec}}
		return p
	}
}

func decisions(row string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
		run, ok := in.Payload.(core.RunInput)
		a, isArchitect := run.Result.(*kinds.ArchitectResult)
		if !ok || !isArchitect {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		p := apply(row)
		for _, d := range a.Decisions {
			p.Ledger = append(p.Ledger, port.RecordDecision{
				Project: s.Project, Item: d.Item, Source: port.DecisionSourceSession, Question: d.Question,
				Options: d.Options, Choice: d.Choice, Rationale: d.Rationale, Undo: d.Revert,
				RejectedIssues: d.RejectedIssues, By: runBy(run.Run, "the architect decided"),
			})
		}
		return p
	}
}

// concluded is the fixture of 对交办的事的结论: the entry the architect's run
// took leaves the queue, and for an entry of origin review-plan-issues the
// unit's side is review.IssuesConcluded.
func concluded(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	row := fixtureRow(string(inMatter))
	run, ok := in.Payload.(core.RunInput)
	a, isArchitect := run.Result.(*kinds.ArchitectResult)
	t := s.Tasks[s.Units[ids.ItemID(o.ID)].Ledger.Task]
	if !ok || !isArchitect || t == nil {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	i := slices.IndexFunc(t.Queue, func(e core.QueueEntry) bool { return e.Taken == run.Run })
	if i < 0 {
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	}
	p := apply(row)
	if t.Queue[i].Origin == flow.OriginReviewPlanIssues {
		p, _ = review.IssuesConcluded(s, in, ids.ItemID(o.ID), a.Conclusion)
		if p.Verdict != core.VerdictApply {
			return p
		}
	}
	p.Flow = append(p.Flow, core.QueueWrite{Task: t.Ledger.ID, Entry: t.Queue[i], Removed: true})
	return p
}

func reviewAnswered(row string) core.RegisterRule {
	return func(s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
		c, ok := in.Payload.(core.ControlInput)
		a, isAnswer := c.Request.Control.(flow.AnswerPending)
		if !ok || !isAnswer {
			return core.Plan{Row: row, Verdict: core.VerdictDiscard}
		}
		id := ids.ItemID(o.ID)
		p, taken := review.RevisitAnswered(s, in, id, a)
		if !taken {
			p = apply(row)
			p.Flow = []core.FlowWrite{core.QueueWrite{Task: s.Units[id].Ledger.Task, Entry: core.QueueEntry{
				Origin: flow.OriginPendingAnswer, Units: []ids.ItemID{id}, Since: s.Now,
			}}}
		}
		p.Ledger = append([]port.LedgerWrite{port.AnswerPending{
			Pending: a.Pending, Text: a.Choice,
			By: port.By{Registrant: port.Registrant{Kind: port.RegistrantKindControl, Control: in.Identity}, Reason: "the user answered"},
		}}, p.Ledger...)
		for i := range p.Bound {
			p.Bound[i].After++
		}
		return p
	}
}

func hasRun(u *core.UnitView) bool {
	return u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested
}

func waitNext(name string) core.NextRule {
	return func(_ *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
		return core.Next{Object: o, Wait: "fixture", Row: fixtureRow(name)}, true
	}
}

func checkNext(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	row := fixtureRow("实施中/核对送审")
	u := s.Units[ids.ItemID(o.ID)]
	switch {
	case u.Flow.Engine.EngineCheck == nil:
		return core.Next{}, false
	case hasRun(u):
		return core.Next{Object: o, Wait: "fixture", Row: row}, true
	}
	a := core.Action{Kind: core.ActionCheckSubmission, Project: s.Project, Object: o, Key: s.NextAdvanceKey(core.ActionCheckSubmission, o)}
	return core.Next{Object: o, Row: row, Action: &a}, true
}

func reviewEngineerNext(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	row := fixtureRow("实施中/恢复 engineer")
	u := s.Units[ids.ItemID(o.ID)]
	switch {
	case len(u.Flow.ForEngineer) == 0:
		return core.Next{}, false
	case hasRun(u):
		return core.Next{Object: o, Wait: "fixture", Row: row}, true
	}
	b := core.SessionBrief{Purpose: core.PurposeEngineerImplement, Checkout: true}
	if id, _, ok := s.SessionOf(o, port.SessionKindEngineer); ok {
		b.Session = id
	}
	for _, it := range u.Flow.ForEngineer {
		b.Carried = append(b.Carried, core.CarriedItem{Kind: core.CarriedEngineerItem, Engineer: it.Kind, Since: it.Since})
	}
	payload, err := core.EncodeSessionBrief(b)
	if err != nil {
		return core.Next{Object: o, Wait: "invalid-brief", Row: row}, true
	}
	a := core.Action{Kind: core.ActionStartEngineer, Project: s.Project, Object: o, Key: s.NextAdvanceKey(core.ActionStartEngineer, o), Payload: payload}
	return core.Next{Object: o, Row: row, Action: &a}, true
}

// reviewRecheckOver is the stand-in for the re-check of a session start:
// the start is due while the next step of its object, read with the
// object's own unfinished advancing action left out, records an action of
// its kind with the same payload.
func reviewRecheckOver(next func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error)) func(*core.Snapshot, core.Action) (bool, error) {
	return func(s *core.Snapshot, a core.Action) (bool, error) {
		c := *s
		switch id := ids.ItemID(a.Object.ID); a.Object.Kind {
		case core.ObjectUnit:
			u := *s.Units[id]
			u.Flow.Advancing = nil
			c.Units = maps.Clone(s.Units)
			c.Units[id] = &u
		case core.ObjectTask:
			t := *s.Tasks[id]
			t.Advancing = nil
			c.Tasks = maps.Clone(s.Tasks)
			c.Tasks[id] = &t
		}
		n, ok, err := next(&c, a.Object)
		return ok && n.Action != nil && n.Action.Kind == a.Kind && bytes.Equal(n.Action.Payload, a.Payload), err
	}
}

// precondition is the stand-in for the precondition of design-flow "单元的下一
// 步" while decide.Rules registers none: decidetest.StandInPrecondition,
// except that a unit's hold for the re-review does not hold it back, and no
// advancing action goes ahead while its object has an unfinished one.
func precondition(s *core.Snapshot, o core.ObjectRef, k core.ActionKind) bool {
	c := *s
	switch id := ids.ItemID(o.ID); o.Kind {
	case core.ObjectUnit:
		u := *s.Units[id]
		if u.Flow.Advancing != nil {
			return false
		}
		u.Ledger.Holds = slices.DeleteFunc(slices.Clone(u.Ledger.Holds), func(h port.Hold) bool {
			return h.Reason == string(flow.HoldAwaitingReReview)
		})
		c.Units = maps.Clone(s.Units)
		c.Units[id] = &u
	case core.ObjectTask:
		if s.Tasks[id].Advancing != nil {
			return false
		}
	}
	return decidetest.StandInPrecondition(&c, o, k)
}

// begin applies to w the next steps of its open units and tasks, as the
// line decides them before the first input.
func begin(t testing.TB, w *modelcheck.World, st modelcheck.Stages) {
	t.Helper()
	var objects []core.ObjectRef
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Units)) {
		objects = append(objects, core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)})
	}
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Tasks)) {
		objects = append(objects, core.ObjectRef{Kind: core.ObjectTask, ID: string(id)})
	}
	for _, o := range objects {
		n, ok, err := st.Next(w.Snapshot, o)
		must(t, err)
		if ok {
			var out modelcheck.Applied
			must(t, w.ApplyNext(n, &out))
		}
	}
}

// actionModels are the session actions of decidetest, a start's run
// beginning one second after the world's time so that every run begins
// after everything registered before it, as agent's clock gives, the
// submission check, which ends as checkedDone gives, and the release of a
// unit on the train, which ends done.
func actionModels() map[core.ActionKind]modelcheck.ActionModel {
	m := decidetest.SessionStarts()
	for _, k := range []core.ActionKind{core.ActionStartEngineer, core.ActionStartReview, core.ActionStartArchitect} {
		am := m[k]
		begin := am.Begin
		am.Begin = func(w *modelcheck.World, r modelcheck.ActionRecord) error {
			if !r.Begun && r.Status != core.StatusStartUnknown {
				w.Snapshot.Now = w.Snapshot.Now.Add(time.Second)
			}
			return begin(w, r)
		}
		m[k] = am
	}
	done := modelcheck.ActionModel{Outcomes: func(*modelcheck.World, modelcheck.ActionRecord) []modelcheck.Outcome {
		return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone}}}
	}}
	m[core.ActionCheckSubmission], m[core.ActionReleaseOnTrain] = modelcheck.ActionModel{Outcomes: checkedDone}, done
	return m
}

// checkedDone ends a submission check done and passed, with the data its
// handler returns: what it echoes from the arguments, and when commits are
// expected the commits of the scenarios' submissions, their size and the
// exported change, otherwise a report and its command-record file.
func checkedDone(_ *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
	var args core.CheckSubmissionArgs
	err := json.Unmarshal(r.Action.Payload, &args)
	d := core.SubmissionChecked{
		Passed: true, Kind: args.Kind, Run: args.Run, Submission: args.Submission, PlanVersion: args.PlanVersion,
		Evidence: &port.Artifact{Path: "evidence.md", Digest: "sha256:e"},
	}
	if args.Commits {
		d.Commits, d.Size = commits(), &port.ChangeSize{Files: 1, CodeAdded: 1}
		d.Export = &port.Artifact{Path: "export.diff", Digest: "sha256:x"}
	} else {
		d.Report = &port.Artifact{Path: "report.md", Digest: "sha256:r"}
		d.Export = &port.Artifact{Path: "commands.txt", Digest: "sha256:c"}
	}
	data, merr := json.Marshal(d)
	o := modelcheck.Outcome{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}}
	if err = errors.Join(err, merr); err != nil {
		o.Effect = func(*modelcheck.World) error { return err }
	}
	return []modelcheck.Outcome{o}
}

// reviewQuiet is the scenarios' goal: every input and stream entry is processed
// and every recorded action finished; a run may go on.
func reviewQuiet(w *modelcheck.World) bool {
	return len(w.Pending)+len(w.Changes)+len(w.TrainEvents)+len(w.External) == 0 &&
		!slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished })
}

// results gives each session's valid results by the state of its unit or
// task.
type results func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result

// spec is one scenario: its world, the valid results, the sources besides
// the session runs, the budgets, the ceiling and the rows it must name.
type spec struct {
	name    string
	world   *modelcheck.World
	results results
	sources []modelcheck.Source
	budgets map[string]int
	ceiling int
	rows    []string
	// gate says the scenario runs in the gate, without the agreement check,
	// which the deep tier runs on it.
	gate bool
	// plant changes the stages to plant a defect, nil for none.
	plant func(st *modelcheck.Stages, r *core.Rules)
}

// scenario returns sp over decide.Rules with the fixture rules, the
// precondition stand-in while decide.Rules registers no precondition, the
// real stages, the re-check stand-in and properties 16 and 24, and the
// fixture rows it added.
func scenario(t testing.TB, sp spec) (modelcheck.Scenario, []string) {
	t.Helper()
	r, err := decide.Rules()
	must(t, err)
	f := &fixtures{t: t, r: r}
	f.register()
	if _, ok := r.Precondition(); !ok {
		must(t, r.SetPrecondition(precondition))
	}
	st := decidetest.Stages(r, reviewRecheckOver(r.NextStep))
	if sp.plant != nil {
		sp.plant(&st, r)
	}
	begin(t, sp.world, st)
	valid := func(w *modelcheck.World, s modelcheck.Session) []kinds.Result {
		state := flow.UnitState("")
		if s.Object.Kind == core.ObjectUnit {
			state, _ = w.Snapshot.UnitState(ids.ItemID(s.Object.ID))
		}
		return sp.results(w, s, state)
	}
	return modelcheck.Scenario{
		Name:        sp.name,
		World:       sp.world,
		Rules:       r,
		Stages:      st,
		Actions:     actionModels(),
		Sources:     append([]modelcheck.Source{decidetest.SessionRuns(valid)}, sp.sources...),
		Budgets:     sp.budgets,
		Ceiling:     sp.ceiling,
		Properties:  []modelcheck.Property{decidetest.NoReviewUnhanded(), decidetest.OneLook()},
		Goal:        reviewQuiet,
		Rows:        sp.rows,
		NoAgreement: sp.gate,
	}, f.used
}

func run(t *testing.T, sp spec) modelcheck.Stats {
	t.Helper()
	sc, used := scenario(t, sp)
	st := modelcheck.Run(t, sc)
	t.Logf("scenario %s: fixture rows %v", sp.name, used)
	return st
}

// newWorld returns the world of a snapshot holding the unit's task, awaiting
// its units with the unit among them, the limits of two review returns and
// two scheduled resumes, and opts.
func newWorld(t testing.TB, opts ...coretest.Option) *modelcheck.World {
	t.Helper()
	s := coretest.NewSnapshot(project, t0, append([]coretest.Option{
		coretest.WithTask(task, flow.TaskAwaitingUnits, func(v *core.TaskView) {
			v.Ledger.Units = []port.ItemInfo{{ID: unit, Kind: port.ItemKindUnit, Project: project, Task: task, Status: port.StatusStarted}}
		}),
		coretest.WithProjectView(func(p *core.ProjectView) {
			p.Policy.Loops.ReviewReturns = 2
			p.Policy.Loops.ScheduledResumes = 2
		}),
	}, opts...)...)
	w, err := modelcheck.NewWorld(s, ledgermodel.New())
	must(t, err)
	return w
}

func commits() *port.CommitRange { return &port.CommitRange{Base: base, Tip: tip} }

// submissions sets the unit's submissions: the valid one at t0 minus an
// hour, with commits when withCommits, and with returns an earlier one with
// commits returned for the implementation.
func submissions(withCommits bool, returns int) coretest.UnitEdit {
	return func(u *core.UnitView) {
		sub := port.Submission{ID: submission, PlanVersion: u.Ledger.Current, RegisteredAt: t0.Add(-time.Hour)}
		if withCommits {
			sub.Commits = commits()
		} else {
			sub.Report = &port.Artifact{Path: "report.md", Digest: "sha256:r"}
		}
		u.Ledger.Submissions = []port.Submission{sub}
		if returns > 0 {
			u.Ledger.Submissions = append([]port.Submission{{
				ID: earlier, PlanVersion: u.Ledger.Current, Commits: commits(), RegisteredAt: t0.Add(-3 * time.Hour),
			}}, u.Ledger.Submissions...)
			u.Ledger.Returns = []port.Return{{Submission: earlier, At: t0.Add(-2 * time.Hour), Kind: port.ReturnKindReview, Issues: []port.ReviewIssue{
				{ID: "i0", Owner: port.IssueOwnerImplementation, Text: "a test is missing"},
			}}}
		}
	}
}

// engineerSession adds the unit's engineer session with a run that ended
// with a valid result two hours before t0.
func engineerSession() []coretest.Option {
	return []coretest.Option{
		coretest.WithSession(engineer, port.SessionKindEngineer, reviewUnitRef),
		coretest.WithSessionRun(engineer, engineerRun, func(r *core.RunView) {
			r.StartedAt, r.Ended = t0.Add(-2*time.Hour), true
			r.Outcome = &port.Outcome{Kind: port.OutcomeValidResult}
		}),
	}
}

var (
	implIssue  = kinds.Issue{ID: "i1", Owner: kinds.IssueOwnerImplementation, Text: "the error is not wrapped"}
	planIssue  = kinds.Issue{ID: "i2", Owner: kinds.IssueOwnerPlan, Text: "the plan misses a case"}
	otherIssue = kinds.Issue{ID: "i3", Owner: kinds.IssueOwnerOtherUnits, Text: "another unit must change"}
)

func envelope(k kinds.Name) kinds.Envelope { return kinds.Envelope{Kind: k} }

// reviewResults are a review's approval, a return for the implementation
// and a return with issues of the plan and of other units, and a
// re-review's pass, return for the implementation and return for the plan.
func reviewResults(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
	sub := w.Agent.Runs[w.Runs[s]].Submission
	if state == flow.UnitInReview {
		return []kinds.Result{
			&kinds.ReviewerApprove{Envelope: envelope(kinds.KindReviewerApprove), Submission: sub},
			&kinds.ReviewerReturn{Envelope: envelope(kinds.KindReviewerReturn), Submission: sub, Issues: []kinds.Issue{implIssue}},
			&kinds.ReviewerReturn{Envelope: envelope(kinds.KindReviewerReturn), Submission: sub, Issues: []kinds.Issue{implIssue, planIssue, otherIssue}},
		}
	}
	return []kinds.Result{
		&kinds.ReviewerRereviewPass{Envelope: envelope(kinds.KindReviewerRereviewPass), Submission: sub},
		&kinds.ReviewerRereviewReturn{Envelope: envelope(kinds.KindReviewerRereviewReturn), Submission: sub, Issues: []kinds.Issue{implIssue}},
		&kinds.ReviewerRereviewReturn{Envelope: envelope(kinds.KindReviewerRereviewReturn), Submission: sub, Issues: []kinds.Issue{planIssue}},
	}
}

var submit = &kinds.EngineerSubmit{
	Envelope: envelope(kinds.KindEngineerSubmit),
	Commits:  kinds.CommitRange{Base: kinds.Commit(base), Head: kinds.Commit(tip)},
	Evidence: kinds.Evidence{Path: "evidence.md", Commit: kinds.Commit(tip)},
}

// collationResults are an engineer's conclusions on a new plan.
func collationResults() []kinds.Result {
	return []kinds.Result{
		&kinds.EngineerNoRework{Envelope: envelope(kinds.KindEngineerNoRework)},
		&kinds.EngineerRework{Envelope: envelope(kinds.KindEngineerRework), Reason: "the new plan changes the interface"},
	}
}

func pick(rs []kinds.Result, idx []int) []kinds.Result {
	out := make([]kinds.Result, len(idx))
	for i, j := range idx {
		out[i] = rs[j]
	}
	return out
}

// reviewSpec is a unit with commits in review, with the returns of earlier
// submissions for the implementation, the earlier limit of its review
// returns released when limited; its review gives the results of
// reviewResults at idx.
func reviewSpec(t testing.TB, name string, returns int, limited bool, idx []int, ceiling int) spec {
	return spec{
		name: name,
		world: newWorld(t, append(engineerSession(),
			coretest.WithUnit(unit, flow.UnitInReview, coretest.OfTask(task), submissions(true, returns), func(u *core.UnitView) {
				if !limited {
					return
				}
				released := t0.Add(-150 * time.Minute)
				u.Ledger.Holds = []port.Hold{{
					ID: "hold-limit", Item: unit, Reason: string(flow.HoldIterationLimit), PlacedAt: t0.Add(-4 * time.Hour), ReleasedAt: &released,
				}}
				u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"hold-limit": {Loop: core.LoopReviewReturns}}
			}))...),
		results: func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
			if s.Role == modelcheck.RoleReview {
				return pick(reviewResults(w, s, state), idx)
			}
			return nil
		},
		ceiling: ceiling,
		rows:    []string{rowNextReview, rowConclusion},
	}
}

// withoutCommitsSpec is a unit without commits in review whose review gives
// the results of reviewResults at idx.
func withoutCommitsSpec(t testing.TB, name string, idx []int, ceiling int) spec {
	return spec{
		name: name,
		world: newWorld(t, append(engineerSession(),
			coretest.WithUnit(unit, flow.UnitInReview, coretest.OfTask(task), submissions(false, 0)))...),
		results: func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
			if s.Role == modelcheck.RoleReview {
				return pick(reviewResults(w, s, state), idx)
			}
			return nil
		},
		ceiling: ceiling,
		rows:    []string{rowNextReview, rowConclusion},
	}
}

// engineCheckSpec is an implementing unit whose review returned an issue of
// the plan, held for the architect, whose run on the queue entry of the
// return rejects the issue by a decision.
func engineCheckSpec(t testing.TB, name string, withCommits bool, ceiling int) spec {
	return spec{
		name: name,
		world: newWorld(t, append(engineerSession(),
			coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), submissions(withCommits, 0), func(u *core.UnitView) {
				u.Ledger.Returns = []port.Return{{Submission: submission, At: t0.Add(-30 * time.Minute), Kind: port.ReturnKindReview, Issues: []port.ReviewIssue{
					{ID: planIssue.ID, Owner: port.IssueOwnerPlan, Text: planIssue.Text},
				}}}
				u.Ledger.OpenIssues = u.Ledger.Returns[0].Issues
				u.Ledger.Holds = []port.Hold{{ID: "hold-architect", Item: unit, Reason: string(flow.HoldAwaitingArchitect), PlacedAt: t0.Add(-30 * time.Minute)}}
			}),
			coretest.WithSession(architect, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}),
			coretest.WithSessionRun(architect, architectRun, func(r *core.RunView) { r.StartedAt = t0.Add(-10 * time.Minute) }),
			func(s *core.Snapshot) {
				tv := s.Tasks[task]
				tv.Run = flow.RunRunning
				tv.Queue = []core.QueueEntry{{No: 1, Origin: flow.OriginReviewPlanIssues, Units: []ids.ItemID{unit}, Since: t0.Add(-30 * time.Minute), Taken: architectRun}}
			},
		)...),
		results: func(_ *modelcheck.World, s modelcheck.Session, _ flow.UnitState) []kinds.Result {
			if s.Role != modelcheck.RoleArchitect {
				return nil
			}
			return []kinds.Result{&kinds.ArchitectResult{
				Envelope: envelope(kinds.KindArchitectResult),
				Conclusion: kinds.Conclusion{
					Matter: "the review issues of the unit", Outcome: kinds.OutcomeDisposeIssues,
					Issues: []kinds.IssueDisposition{{Issue: planIssue.ID, Disposition: kinds.DispositionReject}},
				},
				Decisions: []kinds.Decision{{
					Item: unit, Question: "does the plan miss the case?", Options: []string{"yes", "no"}, Choice: "no",
					Rationale: "the interface list covers the case", Revert: "add the case", RejectedIssues: []string{planIssue.ID},
				}},
			}}
		},
		ceiling: ceiling,
		rows:    []string{rowIssuesConcluded},
	}
}

// reReviewSpec is an approved unit, or one on the train whose hold for the
// re-review train yielded, whose plan moved to version 2: compared, it holds
// the re-review and its engineer has the new version; otherwise the new
// version is still to be compared. The engineer's comparison needs rework
// or not; the re-review gives the results of reviewResults at idx: it
// passes, or returns for the implementation or the plan.
func reReviewSpec(t testing.TB, name string, onTrain, compared bool, idx []int, ceiling int) spec {
	state := flow.UnitApproved
	if onTrain {
		state = flow.UnitOnTrain
	}
	rows := []string{rowNextReReview, rowReReview}
	if !compared {
		rows = append([]string{rowNextCollate, rowCollation}, rows...)
	}
	return spec{
		name: name,
		world: newWorld(t, append(engineerSession(),
			coretest.WithUnit(unit, state, coretest.OfTask(task), submissions(true, 0), func(u *core.UnitView) {
				u.Ledger.ValidApproval.At = t0.Add(-50 * time.Minute)
				u.Ledger.Versions = []port.PlanVersion{
					{Version: 1, State: port.PlanVersionStateInvalidated, RegisteredAt: t0.Add(-4 * time.Hour)},
					{Version: 2, State: port.PlanVersionStateCurrent, RegisteredAt: t0.Add(-20 * time.Minute)},
				}
				u.Ledger.Current = 2
				if compared {
					u.Flow.Engine.HandedPlanVersion = 2
				}
				if onTrain || compared {
					u.Ledger.Holds = []port.Hold{{ID: "hold-rereview", Item: unit, Reason: string(flow.HoldAwaitingReReview), PlacedAt: t0.Add(-20 * time.Minute)}}
				}
				if onTrain {
					u.Flow.Train.Hold, u.Flow.Train.Worktree = core.TrainHoldYielded, core.WorktreeWithEngine
				}
			}),
		)...),
		results: func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
			switch {
			case s.Role == modelcheck.RoleReview:
				return pick(reviewResults(w, s, state), idx)
			case s.Role == modelcheck.RoleEngineer && state != flow.UnitImplementing:
				return collationResults()
			}
			return nil
		},
		ceiling: ceiling,
		rows:    rows,
	}
}

// TestModelReviewQuick runs the gate scenarios of the review rules: the
// review of a unit with commits returning for the implementation or with
// issues of the plan and of other units, first below the limit of returns,
// then at it, or approving it; the check the engine owes after the
// architect rejected every issue for a unit with commits, and the approval
// that ends a unit without commits instead; and the re-review's pass and
// returns for an approved unit and one on the train.
func TestModelReviewQuick(t *testing.T) {
	for _, sp := range gate(reviewGate(t)) {
		t.Run(sp.name, func(t *testing.T) { run(t, sp) })
	}
}

func reviewGate(t testing.TB) []spec {
	return []spec{
		reviewSpec(t, "review, first return", 0, false, []int{0, 2}, 84),
		reviewSpec(t, "review, at the limit", 1, false, []int{1}, 52),
		engineCheckSpec(t, "engine check", true, 18),
		engineCheckSpec(t, "engine check, no commits", false, 10),
		reReviewSpec(t, "re-review, approved", false, true, []int{2}, 81),
		reReviewSpec(t, "re-review, on the train", true, true, []int{0, 1}, 142),
	}
}

// otherReason is the user's words to the unit's engineer, which resume it
// for another reason than its look; after them the engineer may submit
// where revisitResults allows it.
const otherReason = "words"

func tells(w *modelcheck.World) []modelcheck.Event {
	if w.Env[otherReason] != "" {
		return nil
	}
	in := coretest.Control(project, w.Snapshot.Now, "tell-engineer", flow.TellSession{Session: engineer, Text: "look at the flaky test"})
	return []modelcheck.Event{{Label: "tells the engineer", Class: otherReason, Apply: func(w *modelcheck.World) ([]core.Input, error) {
		if w.Env == nil {
			w.Env = map[string]string{}
		}
		w.Env[otherReason] = "told"
		return []core.Input{in}, nil
	}}}
}

// answers are the user's answers to the unit's pending items.
func answers(w *modelcheck.World) []modelcheck.Event {
	var out []modelcheck.Event
	for _, p := range w.Snapshot.Units[unit].Ledger.Pendings {
		if p.Answered || p.Withdrawn {
			continue
		}
		for _, choice := range []string{review.ChoiceContinue, review.ChoiceStop} {
			in := coretest.Control(project, w.Snapshot.Now, ids.IdempotencyKey("answer-"+choice), flow.AnswerPending{Pending: p.ID, Choice: choice})
			out = append(out, modelcheck.Event{Label: "answers " + choice, Class: "answer", Apply: func(*modelcheck.World) ([]core.Input, error) {
				return []core.Input{in}, nil
			}})
		}
	}
	return out
}

// revisitResults are an implementing engineer's look an hour ahead, with
// passed its look at the world's time, and with submits, once the user told
// it something, its submission.
func revisitResults(passed, submits bool) results {
	return func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
		if s.Role != modelcheck.RoleEngineer || state != flow.UnitImplementing {
			return nil
		}
		now := w.Snapshot.Now
		out := []kinds.Result{&kinds.EngineerRevisit{Envelope: envelope(kinds.KindEngineerRevisit), At: now.Add(time.Hour), Observed: "the job still runs"}}
		if passed {
			out = append(out, &kinds.EngineerRevisit{Envelope: envelope(kinds.KindEngineerRevisit), At: now, Observed: "the job has finished"})
		}
		if submits && w.Env[otherReason] != "" {
			out = append(out, submit)
		}
		return out
	}
}

// looksSpec is an implementing unit whose engineer looks: its looks, their
// timers falling due and the user's words that resume it for another reason
// interleave, up to the limit of scheduled resumes, within budgets; the
// engineer looks as revisitResults(passed, submits) gives. Its session
// holds plan version 1, the version the unit's engine record says it was
// handed. When written, the engineer's last run has ended and wrote a look
// an hour after t0; otherwise the engineer runs.
func looksSpec(t testing.TB, name string, written bool, budgets map[string]int, passed, submits bool, ceiling int) spec {
	rows := []string{rowLook, rowResume}
	if written {
		rows = []string{rowResume, rowLook}
	}
	if submits {
		rows = append(rows, rowResumeLate)
	}
	at := t0.Add(time.Hour)
	key := core.RevisitTimerKey(unit)
	opts := []coretest.Option{coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), coretest.WithRun(flow.RunRunning))}
	if written {
		opts = []coretest.Option{coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), func(u *core.UnitView) {
			u.Flow.NextLook = &at
			u.Flow.Engine.Revisit = &core.Revisit{Key: key, At: at, Run: engineerRun}
		})}
	}
	opts = append(opts,
		coretest.WithSession(engineer, port.SessionKindEngineer, reviewUnitRef, func(v *core.SessionView) { v.PlanVersion = 1 }),
		coretest.WithSessionRun(engineer, engineerRun, func(r *core.RunView) {
			r.StartedAt = t0.Add(-time.Hour)
			if written {
				r.Ended, r.Outcome = true, &port.Outcome{Kind: port.OutcomeValidResult}
			}
		}),
	)
	w := newWorld(t, opts...)
	if written {
		w.Timers = map[string]core.TimerWrite{key: {Key: key, Kind: core.InputTimerRevisit, Object: reviewUnitRef, At: at}}
	}
	return spec{
		name:    name,
		world:   w,
		results: revisitResults(passed, submits),
		sources: []modelcheck.Source{{Name: "user", Events: tells}},
		budgets: budgets,
		ceiling: ceiling,
		rows:    rows,
	}
}

// pending is the pending item the unit's scheduled resumes raised at their
// limit, seeded with an identifier a control accepts.
const pending ids.PendingID = "0190a0b2-0000-7000-8000-0000000000e1"

// answersSpec is an implementing unit whose two scheduled resumes, the
// first at t0 minus two hours, reached the limit: the pending item is
// raised and holds the unit, the look at lookAt is kept without its timer,
// and the engineer's last run, which wrote it, has ended. The user answers
// within budgets, and the engineer then looks an hour ahead.
func answersSpec(t testing.TB, name string, lookAt time.Time, budgets map[string]int, ceiling int) spec {
	return spec{
		name: name,
		world: newWorld(t, append(engineerSession(),
			coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), func(u *core.UnitView) {
				u.Ledger.Pendings = []port.PendingValue{{
					ID: pending, Subject: port.PendingSubject{Project: project, Item: unit}, Kind: port.PendingKindDecision,
					Stops: port.PendingStopsItem, RaisedAt: t0.Add(-time.Hour),
				}}
				u.Ledger.Holds = []port.Hold{{
					ID: "hold-pending", Item: unit, Reason: string(flow.HoldAwaitingPending), Awaiting: port.HoldAwaiting{Pending: pending},
					PlacedAt: t0.Add(-time.Hour),
				}}
				u.Flow.Engine.Revisit = &core.Revisit{At: lookAt, Run: engineerRun, Resumes: 2, First: t0.Add(-2 * time.Hour), Pending: pending}
			}))...),
		results: func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result {
			return revisitResults(false, false)(w, s, state)
		},
		sources: []modelcheck.Source{{Name: "user", Events: answers}},
		budgets: budgets,
		ceiling: ceiling,
		rows:    []string{rowRevisitAnswer},
	}
}

// TestModelRevisitQuick runs the gate scenarios of looks: the looks, one
// timer falling due and the user's words once; and the user's answer to the
// limit's pending item with the look still ahead.
func TestModelRevisitQuick(t *testing.T) {
	for _, sp := range gate(revisitGate(t)) {
		t.Run(sp.name, func(t *testing.T) { run(t, sp) })
	}
}

func revisitGate(t testing.TB) []spec {
	return []spec{
		looksSpec(t, "looks", true, map[string]int{modelcheck.ClassTime: 1, otherReason: 1}, false, false, 244),
		answersSpec(t, "answers, look ahead", t0.Add(time.Hour), map[string]int{"answer": 1, modelcheck.ClassTime: 1}, 50),
	}
}

// gate marks specs as gate scenarios.
func gate(specs []spec) []spec {
	for i := range specs {
		specs[i].gate = true
	}
	return specs
}

// failures is a testing.TB that keeps the errors reported to it.
type failures struct {
	testing.TB
	errs []string
}

func (f *failures) Errorf(format string, args ...any) {
	f.errs = append(f.errs, fmt.Sprintf(format, args...))
}

// planted runs sp, whose rows are not checked, and requires one failure
// containing want and a shortest trace of steps steps.
func planted(t *testing.T, sp spec, want string, steps int) {
	t.Helper()
	sp.rows = nil
	sc, _ := scenario(t, sp)
	f := &failures{TB: t}
	modelcheck.Run(f, sc)
	trace := fmt.Sprintf("shortest trace, %d steps:", steps)
	if len(f.errs) != 1 || !strings.Contains(f.errs[0], want) || !strings.Contains(f.errs[0], trace) {
		t.Fatalf("reported %q, want one failure with %q and %q", f.errs, want, trace)
	}
	t.Log(f.errs[0])
}

// handedNext decides next steps as r does on a snapshot where every unit's
// engineer has received the current plan version: the defect of a rule that
// starts a review without asking.
func handedNext(r *core.Rules) func(*core.Snapshot, core.ObjectRef) (core.Next, bool, error) {
	return func(s *core.Snapshot, o core.ObjectRef) (core.Next, bool, error) {
		c := *s
		c.Units = maps.Clone(s.Units)
		for id, u := range s.Units {
			v := *u
			v.Flow.Engine.HandedPlanVersion = v.Ledger.Current
			c.Units[id] = &v
		}
		return r.NextStep(&c, o)
	}
}

// blindResume registers as register does, except that 到点恢复 reads a
// snapshot where each engineer session's latest run is the one that wrote
// the unit's look: the defect of a rule that does not see the resumes since.
func blindResume(register func(*core.Snapshot, core.Input, core.Route) (core.Plan, error)) func(*core.Snapshot, core.Input, core.Route) (core.Plan, error) {
	return func(s *core.Snapshot, in core.Input, r core.Route) (core.Plan, error) {
		u := s.Units[ids.ItemID(r.Object.ID)]
		if r.Input != "到点恢复" || u == nil || u.Flow.Engine.Revisit == nil {
			return register(s, in, r)
		}
		c := *s
		c.Sessions = maps.Clone(s.Sessions)
		for id, v := range s.Sessions {
			if v.Role == port.SessionKindEngineer && v.Object == r.Object {
				x := *v
				x.Latest = u.Flow.Engine.Revisit.Run
				c.Sessions[id] = &x
			}
		}
		return register(&c, in, r)
	}
}

// TestReviewPropertiesCatchPlantedViolations checks that properties 16 and
// 24 report a planted defect with its shortest trace: a review started
// while a unit in review has not compared its new plan, and a look voided
// by the user's words that still resumes the engineer when its timer falls
// due.
func TestReviewPropertiesCatchPlantedViolations(t *testing.T) {
	t.Run("16", func(t *testing.T) {
		sp := spec{
			name: "planted 16",
			world: newWorld(t, append(engineerSession(),
				coretest.WithUnit(unit, flow.UnitInReview, coretest.OfTask(task), submissions(true, 0), func(u *core.UnitView) {
					u.Ledger.Versions = []port.PlanVersion{
						{Version: 1, State: port.PlanVersionStateInvalidated, RegisteredAt: t0.Add(-4 * time.Hour)},
						{Version: 2, State: port.PlanVersionStateCurrent, RegisteredAt: t0.Add(-20 * time.Minute)},
					}
					u.Ledger.Current = 2
				}))...),
			results: func(w *modelcheck.World, s modelcheck.Session, state flow.UnitState) []kinds.Result { return nil },
			ceiling: 2,
			plant: func(st *modelcheck.Stages, r *core.Rules) {
				st.Next = handedNext(r)
				st.Recheck = reviewRecheckOver(st.Next)
			},
		}
		planted(t, sp, "property 16: begin start-review", 1)
	})
	t.Run("24", func(t *testing.T) {
		sp := looksSpec(t, "planted 24", true, map[string]int{modelcheck.ClassTime: 1, otherReason: 1}, false, false, 38)
		sp.plant = func(st *modelcheck.Stages, _ *core.Rules) { st.Register = blindResume(st.Register) }
		planted(t, sp, "which was void", 5)
	})
}
