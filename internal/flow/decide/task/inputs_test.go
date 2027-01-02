package task_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	engineerSession = ids.SessionID("0190a0b2-0000-7000-8000-0000000000c2")
	question1       = port.QuestionID("q-1")
)

var inputStates = []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying, flow.TaskWithdrawing, flow.TaskEnded}

func runIn(run ids.RunID, result kinds.Result) core.Input {
	return coretest.Run(project, at(1001), run, architect, "", result)
}

func archResult(edit func(*kinds.ArchitectResult)) core.Input {
	a := &kinds.ArchitectResult{}
	if edit != nil {
		edit(a)
	}
	return runIn(archRun, a)
}

func questionIn(answered bool) core.Input {
	q := port.QuestionRecord{ID: question1, Run: archRun, Session: engineerSession, Target: theTask, Text: "why"}
	if answered {
		q.Session = architect
		q.Answer = &port.Answer{Text: "because"}
	}
	return coretest.Question(project, at(1001), q)
}

func unitEndedIn() core.Input {
	return coretest.Ledger(project, at(1001), port.LedgerChange{Number: 1, Item: theTask, Kind: port.LedgerChangeUnitsEnded})
}

func planDepMetIn(waiting ids.ItemID) core.Input {
	return coretest.Ledger(project, at(1001), port.LedgerChange{
		Number: 2, Item: waiting, Kind: port.LedgerChangeConstraintMet,
		Detail: port.ChangeDetail{Constraint: &port.Dependency{Waiting: waiting, Blocks: port.BlocksPlan}},
	})
}

func runEndedIn(result kinds.Result) core.Input { return runIn(archRun, result) }

// applyCell runs the rule of the cell on s and returns its plan.
func applyCell(t *testing.T, input core.TableInput, state flow.TaskState, s *core.Snapshot, in core.Input) core.Plan {
	t.Helper()
	e, ok := rules(t, true).Tasks.Lookup(input, state)
	if !ok {
		t.Fatalf("no rule for %s/%s", input, state)
	}
	if e.Rule == nil {
		t.Fatalf("%s/%s is impossible", input, state)
	}
	p := e.Rule(s, in, taskObj)
	if err := p.Validate(); err != nil {
		t.Fatalf("%s/%s: plan invalid: %v", input, state, err)
	}
	if p.Row != e.Row {
		t.Errorf("%s/%s: plan row %q, entry row %q", input, state, p.Row, e.Row)
	}
	return p
}

func ledgerPayloads(p core.Plan) []port.EventPayload {
	var out []port.EventPayload
	for _, w := range p.Ledger {
		if e, ok := w.(port.RecordEvent); ok {
			out = append(out, e.Payload)
		}
	}
	return out
}

func queueWrites(ws []core.FlowWrite) []core.QueueWrite {
	var out []core.QueueWrite
	for _, w := range ws {
		if q, ok := w.(core.QueueWrite); ok {
			out = append(out, q)
		}
	}
	return out
}

func deliveryWrites(ws []core.FlowWrite) []core.DeliveryWrite {
	var out []core.DeliveryWrite
	for _, w := range ws {
		if d, ok := w.(core.DeliveryWrite); ok {
			out = append(out, d)
		}
	}
	return out
}

func limits(failures, invalid int) coretest.Option {
	return coretest.WithProjectView(func(p *core.ProjectView) {
		p.Policy.Loops.VerificationFailures = failures
		p.Policy.Loops.InvalidResults = invalid
	})
}

// TestTaskInputCells checks every cell of the table of inputs: the eleven
// rows have a rule in each of the five columns, the cells that say the input
// does not occur are the impossible ones and have no rule, and each other
// cell's plan names its row and is valid.
func TestTaskInputCells(t *testing.T) {
	impossible := map[string][]flow.TaskState{
		"验收通过":     {flow.TaskDecomposing, flow.TaskAwaitingUnits},
		"验收不通过":    {flow.TaskDecomposing, flow.TaskAwaitingUnits},
		"迭代到上限":    {flow.TaskDecomposing, flow.TaskWithdrawing, flow.TaskEnded},
		"没有合法的结果":  nil,
		"名下一个单元结束": nil,
	}
	inputs := map[string]core.Input{
		"登记任务":      archResult(func(a *kinds.ArchitectResult) { a.AddTasks = []kinds.NewTask{{Title: "t"}} }),
		"“没有后续”的声明": archResult(func(a *kinds.ArchitectResult) { a.NoMoreUnits = true }),
		"验收通过": archResult(func(a *kinds.ArchitectResult) {
			a.Verification = &kinds.Verification{Result: kinds.VerificationResultPassed}
		}),
		"验收不通过": archResult(func(a *kinds.ArchitectResult) {
			a.Verification = &kinds.Verification{Result: kinds.VerificationResultFailed}
		}),
		"名下一个单元结束":                   unitEndedIn(),
		"名下单元限制写计划的依赖满足":             planDepMetIn(unitA),
		"engineer 或别的 architect 的提问": questionIn(false),
		"对 architect 提问的答复":          questionIn(true),
		"architect 已经停下":             runEndedIn(nil),
		"迭代到上限":                      archResult(nil),
		"architect 没有合法的结果":          runEndedIn(nil),
	}
	r := rules(t, true)
	cells, impossibleCells := 0, 0
	for _, c := range r.Tasks.Cells() {
		cells++
		e, _ := r.Tasks.Lookup(c.Input, c.State)
		wantImpossible := slices.Contains(impossible[string(c.Input)], c.State)
		if (e.Where == core.WhereImpossible) != wantImpossible || (e.Rule == nil) != wantImpossible {
			t.Errorf("%s/%s: where %s, rule nil %v, want impossible %v", c.Input, c.State, e.Where, e.Rule == nil, wantImpossible)
		}
		if wantImpossible {
			impossibleCells++
			continue
		}
		in, ok := inputs[string(c.Input)]
		if !ok {
			t.Errorf("no test input for %s", c.Input)
			continue
		}
		s := taskSnap(c.State, nil, withSession(), limits(3, 3), coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(theTask)))
		t.Run(string(c.Input)+"/"+string(c.State), func(t *testing.T) {
			p := applyCell(t, c.Input, c.State, s, in)
			if p.Verdict == core.VerdictStall {
				t.Errorf("plan stalls: %+v", p.Stall)
			}
		})
	}
	if cells != 55 || impossibleCells != 7 {
		t.Errorf("%d cells, %d impossible, want 55 and 7", cells, impossibleCells)
	}
}

// TestTaskRegisterTasks checks that 登记任务 creates each task the result
// names with the parent's origin and target branch, and that a withdrawing
// or ended task discards the input.
func TestTaskRegisterTasks(t *testing.T) {
	in := archResult(func(a *kinds.ArchitectResult) {
		a.AddTasks = []kinds.NewTask{{Ref: "r1", Title: "one", Scope: "s1", DoneCriteria: "d1", Interfaces: "i1"}, {Title: "two"}}
	})
	edit := func(tv *core.TaskView) { tv.Ledger.TargetBranch = "release" }
	s := taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{edit})
	p := applyCell(t, "登记任务", flow.TaskDecomposing, s, in)
	if len(p.Ledger) != 1 {
		t.Fatalf("ledger writes %d, want 1", len(p.Ledger))
	}
	c, ok := p.Ledger[0].(port.CreateItems)
	if !ok || len(c.Tasks) != 2 || c.Project != project {
		t.Fatalf("write %#v, want CreateItems of two tasks", p.Ledger[0])
	}
	want := port.NewTask{Ref: "r1", Title: "one", Origin: port.Origin{Requirement: coretest.Requirement}, Scope: "s1", DoneCriteria: "d1", TargetBranch: "release", Interfaces: "i1"}
	if c.Tasks[0] != want {
		t.Errorf("first task %+v, want %+v", c.Tasks[0], want)
	}
	if c.Tasks[1].Ref == "" || c.Tasks[1].Ref == c.Tasks[0].Ref {
		t.Errorf("second task ref %q, want a fresh one", c.Tasks[1].Ref)
	}
	if c.By.Registrant.Kind != port.RegistrantKindRun || c.By.Registrant.Run != archRun {
		t.Errorf("registrant %+v, want the run", c.By.Registrant)
	}
	for _, st := range []flow.TaskState{flow.TaskWithdrawing, flow.TaskEnded} {
		if v := applyCell(t, "登记任务", st, taskSnap(st, nil), in).Verdict; v != core.VerdictDiscard {
			t.Errorf("%s: verdict %s, want discard", st, v)
		}
	}
}

// TestTaskDeclarations checks that the no-more-units statement and the
// passed verification are written as events of the run, and that the
// statement is taken in every live state.
func TestTaskDeclarations(t *testing.T) {
	noMore := archResult(func(a *kinds.ArchitectResult) { a.NoMoreUnits = true })
	for _, st := range inputStates[:3] {
		ev := ledgerPayloads(applyCell(t, "“没有后续”的声明", st, taskSnap(st, nil), noMore))
		if len(ev) != 1 || ev[0] != (port.NoMoreUnits{}) {
			t.Errorf("%s: events %v, want no-more-units", st, ev)
		}
	}
	passed := archResult(func(a *kinds.ArchitectResult) {
		a.Verification = &kinds.Verification{Result: kinds.VerificationResultPassed, Text: "all good"}
	})
	ev := ledgerPayloads(applyCell(t, "验收通过", flow.TaskVerifying, taskSnap(flow.TaskVerifying, nil), passed))
	if len(ev) != 1 || ev[0] != (port.VerificationPassed{Grounds: "all good"}) {
		t.Errorf("events %v, want verification-passed with the grounds", ev)
	}
	for _, st := range inputStates[3:] {
		for _, row := range []core.TableInput{"“没有后续”的声明", "验收通过", "验收不通过"} {
			in := noMore
			if row != "“没有后续”的声明" {
				in = passed
			}
			if v := applyCell(t, row, st, taskSnap(st, nil), in).Verdict; v != core.VerdictDiscard {
				t.Errorf("%s/%s: verdict %s, want discard", row, st, v)
			}
		}
	}
}

// TestTaskVerificationFailedRounds checks the round of 验收不通过: the
// failure is recorded only with new units, a round short of the limit adds
// nothing, the round that reaches the limit holds the task and queues
// iteration-limit, the count starts after the latest released limit hold,
// and the second time the limit goes to the user as a pending item.
func TestTaskVerificationFailedRounds(t *testing.T) {
	failed := func(units int) core.Input {
		return archResult(func(a *kinds.ArchitectResult) {
			a.Verification = &kinds.Verification{Result: kinds.VerificationResultFailed, Text: "bad"}
			a.AddUnits = make([]kinds.NewUnit, units)
		})
	}
	failures := func(ats ...int) coretest.TaskEdit {
		return func(tv *core.TaskView) {
			for _, n := range ats {
				tv.Ledger.Verifications = append(tv.Ledger.Verifications, port.Verification{At: at(n), Passed: false})
			}
			tv.Ledger.Verifications = append(tv.Ledger.Verifications, port.Verification{At: at(1), Passed: true})
		}
	}
	tests := []struct {
		name      string
		in        core.Input
		edits     []coretest.TaskEdit
		limit     int
		wantEvent bool
		wantHold  bool
		wantAsk   bool
	}{
		{"no new units is no conclusion", failed(0), nil, 3, false, false, false},
		{"first round", failed(1), nil, 3, true, false, false},
		{"round short of the limit", failed(1), []coretest.TaskEdit{failures(10)}, 3, true, false, false},
		{"round at the limit holds", failed(2), []coretest.TaskEdit{failures(10, 11)}, 3, true, true, false},
		{"released limit hold restarts the count", failed(1), []coretest.TaskEdit{failures(10, 11), func(tv *core.TaskView) {
			rel := at(12)
			tv.Ledger.Holds = []port.Hold{{ID: "h", Item: theTask, Reason: flow.HoldIterationLimit.String(), ReleasedAt: &rel}}
		}}, 3, true, false, false},
		{"second time asks the user", failed(1), []coretest.TaskEdit{failures(10, 11), func(tv *core.TaskView) {
			rel := at(5)
			tv.Ledger.Holds = []port.Hold{{ID: "h", Item: theTask, Reason: flow.HoldIterationLimit.String(), ReleasedAt: &rel}}
		}}, 3, true, true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := taskSnap(flow.TaskVerifying, tc.edits, limits(tc.limit, 3))
			p := applyCell(t, "验收不通过", flow.TaskVerifying, s, tc.in)
			ev := ledgerPayloads(p)
			if got := len(ev) == 1 && ev[0] == (port.VerificationFailed{Grounds: "bad"}); got != tc.wantEvent {
				t.Errorf("failure recorded %v, want %v (events %v)", got, tc.wantEvent, ev)
			}
			hold, ask := false, false
			for _, w := range p.Ledger {
				switch w.(type) {
				case port.PlaceHold:
					hold = true
				case port.RaisePending:
					ask = true
				}
			}
			for _, b := range p.Bound {
				if b.Ledger != nil {
					hold = true
				}
			}
			if hold != tc.wantHold || ask != tc.wantAsk {
				t.Errorf("hold %v, pending %v, want %v and %v", hold, ask, tc.wantHold, tc.wantAsk)
			}
			queued := len(queueWrites(p.Flow)) > 0
			if queued != (tc.wantHold && !tc.wantAsk) {
				t.Errorf("iteration-limit entry queued %v, want %v", queued, tc.wantHold && !tc.wantAsk)
			}
		})
	}
}

// TestTaskIterationLimit checks the row 迭代到上限: in 等单元 and 验收中 it
// holds the task and queues iteration-limit.
func TestTaskIterationLimit(t *testing.T) {
	for _, st := range []flow.TaskState{flow.TaskAwaitingUnits, flow.TaskVerifying} {
		p := applyCell(t, "迭代到上限", st, taskSnap(st, nil, limits(3, 3)), archResult(nil))
		q := queueWrites(p.Flow)
		if len(q) != 1 || q[0].Entry.Origin != flow.OriginIterationLimit || q[0].Task != theTask {
			t.Errorf("%s: queue writes %+v, want one iteration-limit entry", st, q)
		}
		if !slices.ContainsFunc(p.Ledger, func(w port.LedgerWrite) bool {
			h, ok := w.(port.PlaceHold)
			return ok && h.Reason == flow.HoldIterationLimit.String()
		}) {
			t.Errorf("%s: no iteration-limit hold in %+v", st, p.Ledger)
		}
	}
}

// TestTaskLateLedgerChanges checks that the two rows read from the ledger
// are taken in every state: a unit ending re-derives the state and writes
// nothing, and a met plan dependency queues write-plan only in 等单元 for a
// unit that waits for its plan and is no longer limited.
func TestTaskLateLedgerChanges(t *testing.T) {
	for _, st := range inputStates {
		p := applyCell(t, "名下一个单元结束", st, taskSnap(st, nil), unitEndedIn())
		if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Flow)+len(p.Actions) != 0 {
			t.Errorf("%s: plan %+v, want to apply with no write", st, p)
		}
	}
	waiting := coretest.WithUnit(unitA, flow.UnitAwaitingPlan, coretest.OfTask(theTask))
	p := applyCell(t, "名下单元限制写计划的依赖满足", flow.TaskAwaitingUnits, taskSnap(flow.TaskAwaitingUnits, nil, waiting), planDepMetIn(unitA))
	q := queueWrites(p.Flow)
	if len(q) != 1 || q[0].Entry.Origin != flow.OriginWritePlan || !slices.Equal(q[0].Entry.Units, []ids.ItemID{unitA}) {
		t.Errorf("queue writes %+v, want write-plan for the unit", q)
	}
	queued := withQueue(entry(4, flow.OriginWritePlan, 1, unitA))
	p = applyCell(t, "名下单元限制写计划的依赖满足", flow.TaskAwaitingUnits, taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{queued}, waiting), planDepMetIn(unitA))
	if len(p.Flow) != 0 {
		t.Errorf("already queued: flow writes %+v, want none", p.Flow)
	}
	ended := coretest.WithUnit(unitA, flow.UnitEnded, coretest.OfTask(theTask))
	for _, st := range inputStates {
		opt := waiting
		if st != flow.TaskAwaitingUnits {
			opt = ended
		}
		got := applyCell(t, "名下单元限制写计划的依赖满足", st, taskSnap(st, nil, opt), planDepMetIn(unitA))
		if st != flow.TaskAwaitingUnits && len(got.Flow)+len(got.Ledger) != 0 {
			t.Errorf("%s: writes %+v, want none", st, got)
		}
	}
	ended2 := coretest.WithUnit(unitA, flow.UnitEnded, coretest.OfTask(theTask))
	p = applyCell(t, "名下单元限制写计划的依赖满足", flow.TaskAwaitingUnits, taskSnap(flow.TaskAwaitingUnits, nil, ended2), planDepMetIn(unitA))
	if len(p.Flow) != 0 {
		t.Errorf("ended unit: flow writes %+v, want none", p.Flow)
	}
}

// TestTaskQuestionQueued checks that a question goes into the queue of a
// task that is not ended or withdrawing, once, carrying the asking
// engineer's unit, and that an ended task records it for the reply-only
// resume.
func TestTaskQuestionQueued(t *testing.T) {
	asker := coretest.WithSession(engineerSession, port.SessionKindEngineer, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unitA)})
	for _, st := range inputStates[:3] {
		p := applyCell(t, "engineer 或别的 architect 的提问", st, taskSnap(st, nil, withSession(), asker), questionIn(false))
		q := queueWrites(p.Flow)
		if len(q) != 1 || q[0].Entry.Origin != flow.OriginQuestion || q[0].Entry.Ref != string(question1) ||
			!slices.Equal(q[0].Entry.Units, []ids.ItemID{unitA}) || !q[0].Entry.Since.Equal(at(1001)) {
			t.Errorf("%s: queue writes %+v, want one question entry for the unit", st, q)
		}
		queued := withQueue(core.QueueEntry{No: 3, Origin: flow.OriginQuestion, Ref: string(question1), Units: []ids.ItemID{unitA}})
		p = applyCell(t, "engineer 或别的 architect 的提问", st, taskSnap(st, []coretest.TaskEdit{queued}, withSession(), asker), questionIn(false))
		if len(p.Flow) != 0 {
			t.Errorf("%s: queued twice: %+v", st, p.Flow)
		}
	}
	p := applyCell(t, "engineer 或别的 architect 的提问", flow.TaskEnded, taskSnap(flow.TaskEnded, nil, withSession(), asker), questionIn(false))
	d := deliveryWrites(p.Flow)
	want := core.Delivery{Kind: core.DeliveryQuestion, Ref: string(question1), Session: architect}
	if len(d) != 1 || d[0].State != want || d[0].Item != theTask || len(queueWrites(p.Flow)) != 0 {
		t.Errorf("ended: flow writes %+v, want one undelivered question for the architect", p.Flow)
	}
}

// TestTaskWithdrawnAnswers checks that a question to a task whose
// requirement was withdrawn is answered by the engine with an action that
// carries the text and the question, keyed by the question.
func TestTaskWithdrawnAnswers(t *testing.T) {
	p := applyCell(t, "engineer 或别的 architect 的提问", flow.TaskWithdrawing, taskSnap(flow.TaskWithdrawing, nil), questionIn(false))
	if len(p.Actions) != 1 || len(p.Flow) != 0 {
		t.Fatalf("plan %+v, want one action", p)
	}
	a := p.Actions[0]
	if a.Kind != core.ActionAnswerQuestion || a.Object != taskObj || a.Project != project || a.Key != ids.IdempotencyKey("answer-question/"+string(question1)) {
		t.Errorf("action %+v", a)
	}
	got, err := task.DecodeAnswer(a)
	if err != nil || got != (task.AnswerPayload{Question: question1, Text: task.AnswerRequirementWithdrawn}) {
		t.Errorf("payload %+v, %v", got, err)
	}
	if _, err := task.DecodeAnswer(core.Action{Kind: core.ActionAnswerQuestion}); err == nil {
		t.Error("an action without payload decoded")
	}
}

// TestTaskAnswerReleases checks that the answer to an architect's question
// releases the entry held back on the asking run, leaves the others, records
// the answer for the next resume, and is dropped by withdrawing and ended
// tasks.
func TestTaskAnswerReleases(t *testing.T) {
	held := func(no int64, kind flow.HeldBackKind, ref string) core.QueueEntry {
		e := entry(no, flow.OriginUserMessage, 1)
		e.HeldBack = &flow.HeldBack{Kind: kind, Ref: ref}
		return e
	}
	queue := withQueue(held(1, flow.HeldBackQuestion, string(archRun)), held(2, flow.HeldBackQuestion, "other-run"), held(3, flow.HeldBackPending, string(archRun)), entry(4, flow.OriginDecompose, 1))
	for _, st := range inputStates[:3] {
		p := applyCell(t, "对 architect 提问的答复", st, taskSnap(st, []coretest.TaskEdit{queue}, withSession()), questionIn(true))
		q := queueWrites(p.Flow)
		if len(q) != 1 || q[0].Entry.No != 1 || q[0].Entry.HeldBack != nil || q[0].Removed {
			t.Errorf("%s: queue writes %+v, want entry 1 let go", st, q)
		}
		d := deliveryWrites(p.Flow)
		want := core.Delivery{Kind: core.DeliveryAnswer, Ref: string(question1), Session: architect}
		if len(d) != 1 || d[0].State != want || d[0].Item != theTask {
			t.Errorf("%s: deliveries %+v, want the answer for the asking session", st, d)
		}
	}
	for _, st := range inputStates[3:] {
		if v := applyCell(t, "对 architect 提问的答复", st, taskSnap(st, []coretest.TaskEdit{queue}), questionIn(true)).Verdict; v != core.VerdictDiscard {
			t.Errorf("%s: verdict %s, want discard", st, v)
		}
	}
}

// TestTaskArchitectStopped checks that a stopped run leaves the entry it
// took in the queue, clears the run's stall records of silence and of not
// stopping, and writes nothing else, in every state.
func TestTaskArchitectStopped(t *testing.T) {
	for _, st := range inputStates {
		p := applyCell(t, "architect 已经停下", st, taskSnap(st, []coretest.TaskEdit{withQueue(core.QueueEntry{No: 1, Origin: flow.OriginQuestion, Taken: archRun})}, withSession()), runEndedIn(nil))
		if len(p.Ledger)+len(p.Actions) != 0 || len(queueWrites(p.Flow)) != 0 {
			t.Errorf("%s: plan %+v, want only the stall clearing", st, p)
		}
		var cleared []flow.StallKind
		for _, w := range p.Flow {
			if sw, ok := w.(core.StallWrite); ok && sw.Cleared && sw.Run == archRun && sw.Object == taskObj {
				cleared = append(cleared, sw.Kind)
			}
		}
		if !slices.Equal(cleared, []flow.StallKind{flow.StallRunSilent, flow.StallRunNotStopping}) {
			t.Errorf("%s: cleared %v", st, cleared)
		}
	}
}

// TestTaskReplyOnlyRunEnded checks a run of an ended task's architect, which
// only answers, that stops or has no valid result: the questions and the
// user's words that run got and did not answer go back to not delivered, so
// the next reply-only resume hands them again; answered words, answers, a
// question an earlier run of the session got and what another session got
// stay.
func TestTaskReplyOnlyRunEnded(t *testing.T) {
	const earlierRun = ids.RunID("0190a0b2-0000-7000-8000-0000000000d0")
	question := core.Delivery{Kind: core.DeliveryQuestion, Ref: "q-1", Session: architect, Delivered: true, DeliveredRun: archRun}
	words := core.Delivery{Kind: core.DeliveryWords, Ref: "tell-1", Session: architect, Delivered: true, DeliveredRun: archRun}
	said := core.Delivery{Kind: core.DeliveryWords, Ref: "tell-0", Session: architect, Delivered: true, Answered: true, DeliveredRun: archRun}
	answer := core.Delivery{Kind: core.DeliveryAnswer, Ref: "q-0", Session: architect, Delivered: true}
	answered := core.Delivery{Kind: core.DeliveryQuestion, Ref: "q-3", Session: architect, Delivered: true, DeliveredRun: earlierRun}
	other := core.Delivery{Kind: core.DeliveryQuestion, Ref: "q-2", Session: engineerSession, Delivered: true}
	edit := func(tv *core.TaskView) {
		tv.Deliveries = []core.Delivery{question, words, said, answer, answered, other}
	}
	for _, input := range []core.TableInput{"architect 已经停下", "architect 没有合法的结果"} {
		p := applyCell(t, input, flow.TaskEnded, taskSnap(flow.TaskEnded, []coretest.TaskEdit{edit}, withSession()), runEndedIn(nil))
		var back []string
		for _, d := range deliveryWrites(p.Flow) {
			if d.Item != theTask || d.State.Delivered || d.State.DeliveredRun != "" || d.State.Session != architect {
				t.Errorf("%s: delivery write %+v, want it not delivered to the session", input, d)
			}
			back = append(back, d.State.Ref)
		}
		if !slices.Equal(back, []string{"q-1", "tell-1"}) {
			t.Errorf("%s: given back %v, want the question and the words the ended run did not answer", input, back)
		}
	}
}

// TestTaskInvalidResults checks that a run without a valid result records
// the stall of the limit once the session's count reaches it, not before and
// not again, and that a withdrawing task only clears the run's records.
func TestTaskInvalidResults(t *testing.T) {
	invalid := func(n int) coretest.Option {
		return coretest.WithSession(architect, port.SessionKindArchitect, taskObj, func(v *core.SessionView) { v.InvalidRuns = n })
	}
	stalls := func(p core.Plan) []core.StallWrite {
		var out []core.StallWrite
		for _, w := range p.Flow {
			if sw, ok := w.(core.StallWrite); ok && !sw.Cleared {
				out = append(out, sw)
			}
		}
		return out
	}
	for _, st := range []flow.TaskState{flow.TaskDecomposing, flow.TaskAwaitingUnits, flow.TaskVerifying, flow.TaskEnded} {
		if n := len(stalls(applyCell(t, "architect 没有合法的结果", st, taskSnap(st, nil, invalid(2), limits(3, 3)), runEndedIn(nil)))); n != 0 {
			t.Errorf("%s: %d stalls short of the limit, want none", st, n)
		}
		got := stalls(applyCell(t, "architect 没有合法的结果", st, taskSnap(st, nil, invalid(3), limits(3, 3)), runEndedIn(nil)))
		if len(got) != 1 || got[0].Kind != flow.StallNoValidResult || got[0].Object != taskObj || got[0].Run != archRun {
			t.Errorf("%s: stalls %+v, want one no-valid-result about the run", st, got)
		}
	}
	already := coretest.WithStall(core.StallView{Kind: flow.StallNoValidResult, Object: taskObj, Run: archRun})
	if n := len(stalls(applyCell(t, "architect 没有合法的结果", flow.TaskVerifying, taskSnap(flow.TaskVerifying, nil, invalid(4), coretest.WithSessionRun(architect, archRun), limits(3, 3), already), runEndedIn(nil)))); n != 0 {
		t.Errorf("%d stalls again, want none", n)
	}
	p := applyCell(t, "architect 没有合法的结果", flow.TaskWithdrawing, taskSnap(flow.TaskWithdrawing, nil, invalid(9), limits(3, 3)), runEndedIn(nil))
	if n := len(stalls(p)); n != 0 {
		t.Errorf("withdrawing: %d stalls, want none", n)
	}
	cleared := 0
	for _, w := range p.Flow {
		if sw, ok := w.(core.StallWrite); ok && sw.Cleared {
			cleared++
		}
	}
	if cleared != 2 {
		t.Errorf("withdrawing: %d records cleared, want 2", cleared)
	}
}

// TestTaskScopeUpdate checks the input 改本任务的范围和完成标准, routed
// outside the tables: the ledger's task takes what the result gives of its
// scope and done criteria, and the result of a task that has ended or whose
// requirement is withdrawn is not taken.
func TestTaskScopeUpdate(t *testing.T) {
	r := rules(t, true)
	route := core.Route{Table: core.TableOther, Input: "改本任务的范围和完成标准", Object: taskObj}
	both := archResult(func(a *kinds.ArchitectResult) {
		a.Task = &kinds.TaskUpdate{Scope: "the page and its API", DoneCriteria: "the API answers"}
	})
	for _, st := range inputStates {
		p, err := r.Register(taskSnap(st, nil), both, route)
		if err != nil {
			t.Fatalf("%s: %v", st, err)
		}
		var updates []port.UpdateItem
		for _, w := range p.Ledger {
			if u, ok := w.(port.UpdateItem); ok {
				updates = append(updates, u)
			}
		}
		if st == flow.TaskWithdrawing || st == flow.TaskEnded {
			if p.Verdict != core.VerdictDiscard || len(p.Ledger) != 0 {
				t.Errorf("%s: plan %+v, want the result not taken", st, p)
			}
			continue
		}
		if len(updates) != 1 || updates[0].Item != theTask || updates[0].Scope == nil || *updates[0].Scope != "the page and its API" ||
			updates[0].DoneCriteria == nil || *updates[0].DoneCriteria != "the API answers" || updates[0].By.Registrant.Run != archRun {
			t.Errorf("%s: updates %+v, want the task's scope and done criteria by the run", st, updates)
		}
	}
	scope := archResult(func(a *kinds.ArchitectResult) { a.Task = &kinds.TaskUpdate{Scope: "only the page"} })
	p, err := r.Register(taskSnap(flow.TaskDecomposing, nil), scope, route)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Ledger) != 1 || p.Ledger[0].(port.UpdateItem).DoneCriteria != nil {
		t.Errorf("plan %+v, want the scope alone", p)
	}
}

// TestTaskEngineAnswerResult checks the result of the engine's answer to a
// question, routed outside the tables by the action's name: done and a
// failure that is retried change nothing; the retry limit records its stall.
func TestTaskEngineAnswerResult(t *testing.T) {
	r := rules(t, true)
	route := core.Route{Table: core.TableOther, Input: "由引擎答复提问", Object: taskObj}
	a := core.ActionRef{Kind: core.ActionAnswerQuestion, Key: "answer-question/q-1", Object: taskObj}
	for _, c := range []struct {
		status core.ActionStatus
		stall  bool
	}{{core.StatusDone, false}, {core.StatusFailed, false}, {core.StatusRetryLimit, true}} {
		in := coretest.ActionResult(project, at(1001), a, core.ActionOutcome{Status: c.status})
		p, err := r.Register(taskSnap(flow.TaskWithdrawing, nil), in, route)
		if err != nil {
			t.Fatalf("%s: %v", c.status, err)
		}
		var stalls []core.StallWrite
		for _, w := range p.Flow {
			if sw, ok := w.(core.StallWrite); ok {
				stalls = append(stalls, sw)
			}
		}
		if p.Verdict != core.VerdictApply || len(p.Ledger)+len(p.Actions) != 0 || len(stalls) != len(p.Flow) {
			t.Errorf("%s: plan %+v, want nothing but a stall record", c.status, p)
		}
		if got := len(stalls) == 1 && stalls[0].Kind == flow.StallRetryLimit && stalls[0].Object == taskObj; got != c.stall {
			t.Errorf("%s: stalls %+v, want the retry-limit stall %v", c.status, stalls, c.stall)
		}
	}
}

func TestTaskRulesRegisterOnce(t *testing.T) {
	r := &core.Rules{}
	if err := task.Register(r); err != nil {
		t.Fatal(err)
	}
	if err := task.Register(r); err == nil {
		t.Error("a second Register succeeded")
	}
}
