package decide_test

import (
	"fmt"
	"maps"
	"slices"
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
	taskrules "github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	taskProject ids.ProjectID = "0190a0b2-0000-7000-8000-000000000e01"
	theTask     ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e02"
	taskUnitA   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e03"
	taskUnitB   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e04"
	// asker is the session of the architect of another task, who asks the
	// task's architect the question asked.
	asker ids.SessionID   = "0190a0b2-0000-7000-8000-000000000e05"
	asked port.QuestionID = "q-other"
	// formerArchitect is an earlier session of the task's architect, whose
	// question has an answer not yet delivered.
	formerArchitect ids.SessionID = "0190a0b2-0000-7000-8000-000000000e0a"
)

var (
	taskT0  = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	taskRef = core.ObjectRef{Kind: core.ObjectTask, ID: string(theTask)}
)

// The rows of design-flow the task's cases reach, as the plans and next
// steps name them.
const (
	rowTaskInputs   = "design-flow#任务的判定表|"
	rowDecompose    = rowTaskInputs + "拆解中"
	rowAwaitUnits   = rowTaskInputs + "等单元"
	rowVerifying    = rowTaskInputs + "验收中"
	rowTake         = rowTaskInputs + "拆解中、等单元、验收中"
	rowPassed       = rowTaskInputs + "验收通过"
	taskRowFailed   = rowTaskInputs + "验收不通过"
	rowNoMore       = rowTaskInputs + "“没有后续”的声明"
	rowUnitEnded    = rowTaskInputs + "名下一个单元结束"
	rowAsked        = rowTaskInputs + "engineer 或别的 architect 的提问"
	rowAnswered     = rowTaskInputs + "对 architect 提问的答复"
	taskRowStopped  = rowTaskInputs + "architect 已经停下"
	taskRowInvalid  = rowTaskInputs + "architect 没有合法的结果"
	rowEnded        = rowTaskInputs + "已结束"
	rowMatter       = "design-flow#交给 architect 的事和它的结论|"
	rowConcludeLate = "design-flow#迟到或重复的输入|对交办的事的结论"
)

// taskAnswers gives the valid results of the task's architect for the
// brief of the start that began its run.
type taskAnswers func(w *modelcheck.World, b core.SessionBrief) []kinds.Result

// taskCase is one scenario of the task: the snapshot it starts from, what
// the architect returns, the other sources, the budgets of the adverse
// events, the ceiling and the rows it must reach.
type taskCase struct {
	name    string
	snap    *core.Snapshot
	answers taskAnswers
	sources []modelcheck.Source
	budgets map[string]int
	ceiling int
	rows    []string
	props   []modelcheck.Property
	// goal is the end every world must be able to reach, nil for the
	// default: the task ended and no action unfinished.
	goal func(*modelcheck.World) bool
	// startedFirst makes a run of the architect end only after the result
	// of the start that began it is processed.
	startedFirst bool
}

// runTask explores c over decide.Rules with decidetest's stand-ins for the
// rules c reaches that decide.Rules lacks, under the built-in properties,
// keptForNextRun and the agreement check.
func runTask(t *testing.T, c taskCase) modelcheck.Stats {
	t.Helper()
	return modelcheck.Run(t, taskScenario(t, c))
}

// taskScenario returns the exploration runTask makes of c.
func taskScenario(t *testing.T, c taskCase) modelcheck.Scenario {
	t.Helper()
	r, err := decide.Rules()
	if err == nil {
		err = decidetest.TaskStandIns(r)
	}
	if err != nil {
		t.Fatal(err)
	}
	st := decidetest.Stages(r, decidetest.TaskRecheck(r))
	w := started(t, st, c.snap)
	runs := decidetest.SessionRuns(architectResults(c.answers))
	if c.startedFirst {
		runs = afterStart(runs)
	}
	return modelcheck.Scenario{
		Name:       c.name,
		World:      w,
		Rules:      r,
		Stages:     st,
		Actions:    decidetest.SessionStarts(),
		Sources:    append([]modelcheck.Source{runs}, c.sources...),
		Budgets:    c.budgets,
		Ceiling:    c.ceiling,
		Rows:       c.rows,
		Properties: append([]modelcheck.Property{keptForNextRun}, c.props...),
		Goal:       c.goal,
	}
}

// keptForNextRun fails when the result of a start of the task's architect,
// processed after the outcome without a valid result of the run the start
// began as the task's run record shows, records a queue entry as taken by
// that run, takes an entry out of the mailbox or records a delivery as
// delivered to that run: what the start carried is left for the next run.
var keptForNextRun = modelcheck.Property{Name: "kept for the next run", Step: func(_ *modelcheck.World, mv modelcheck.Move) error {
	if mv.Step == nil || mv.Step.Before == nil {
		return nil
	}
	p, ok := mv.Step.Input.Payload.(core.ActionResultInput)
	if !ok || p.Outcome.Status != core.StatusDone || p.Action.Kind != core.ActionStartArchitect || p.Action.Object != taskRef {
		return nil
	}
	st, err := core.DecodeSessionStarted(p.Outcome)
	if err != nil {
		return err
	}
	before := mv.Step.Before
	if r := before.Runs[st.Run]; before.RunRecordOf(taskRef, port.SessionKindArchitect).Processed != st.Run ||
		r == nil || !r.Ended || r.Outcome == nil || r.Outcome.Result != nil {
		return nil
	}
	for _, fw := range mv.Step.Registered.Flow {
		switch fw := fw.(type) {
		case core.QueueWrite:
			if fw.Entry.Taken == st.Run {
				return fmt.Errorf("%s recorded entry %d as taken by run %s, whose outcome was processed first", mv.Label, fw.Entry.No, st.Run)
			}
		case core.MailboxWrite:
			if fw.Removed {
				return fmt.Errorf("%s took the %s mailbox entry out for run %s, whose outcome was processed first", mv.Label, fw.Entry.Kind, st.Run)
			}
		case core.DeliveryWrite:
			if fw.State.Delivered && fw.State.DeliveredRun == st.Run {
				return fmt.Errorf("%s recorded the %s %s as delivered to run %s, whose outcome was processed first", mv.Label, fw.State.Kind, fw.State.Ref, st.Run)
			}
		}
	}
	return nil
}}

// started returns the world of snap over the abstract ledger after the pass
// the engine makes when it starts, before it reads the first input
// (design-flow "处理一条输入"): the next step of each unit and then of the
// task that has not ended, each kind in identifier order, worked out on one
// snapshot and applied in order. The timer of each unit's look is in the
// world's timer table, as the engine keeps it.
func started(t *testing.T, st modelcheck.Stages, snap *core.Snapshot) *modelcheck.World {
	t.Helper()
	w, err := modelcheck.NewWorld(snap, ledgermodel.New())
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Units)) {
		if at := w.Snapshot.Units[id].Flow.NextLook; at != nil {
			if w.Timers == nil {
				w.Timers = map[string]core.TimerWrite{}
			}
			key := core.RevisitTimerKey(id)
			w.Timers[key] = core.TimerWrite{Key: key, Kind: core.InputTimerRevisit, Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}, At: *at}
		}
	}
	var objects []core.ObjectRef
	for _, id := range slices.Sorted(maps.Keys(w.Snapshot.Units)) {
		if !w.Snapshot.Units[id].Ledger.Status.Ended() {
			objects = append(objects, core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)})
		}
	}
	if !w.Snapshot.Tasks[theTask].Ledger.Status.Ended() {
		objects = append(objects, taskRef)
	}
	read := w.Clone().Snapshot
	for _, o := range objects {
		n, ok, err := st.Next(read, o)
		if err == nil && ok {
			err = w.ApplyNext(n, &modelcheck.Applied{})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return w
}

// quietOnly makes the events of src happen only in a world with no input to
// process, no change of the ledger to read and no action unfinished, which
// keeps a case of the gate small; a run in progress does not count.
func quietOnly(src modelcheck.Source) modelcheck.Source {
	return modelcheck.Source{Name: src.Name, Events: func(w *modelcheck.World) []modelcheck.Event {
		if len(w.Pending) > 0 || len(w.Changes) > 0 ||
			slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished }) {
			return nil
		}
		return src.Events(w)
	}}
}

// afterStart makes the runs src ends end only while no start of the task's
// architect is unfinished, so the result of the start that began a run is
// processed before its end.
func afterStart(src modelcheck.Source) modelcheck.Source {
	return modelcheck.Source{Name: src.Name, Events: func(w *modelcheck.World) []modelcheck.Event {
		if slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool {
			return a.Action.Kind == core.ActionStartArchitect && a.Action.Object == taskRef && a.Phase != modelcheck.PhaseFinished
		}) {
			return nil
		}
		return src.Events(w)
	}}
}

// architectResults returns the valid results of the runs of the task's
// architect: those a gives for the brief of the task's latest start of its
// architect, which began the run, since no start is recorded while the
// architect runs.
func architectResults(a taskAnswers) func(*modelcheck.World, modelcheck.Session) []kinds.Result {
	return func(w *modelcheck.World, s modelcheck.Session) []kinds.Result {
		if a == nil || s != (modelcheck.Session{Role: modelcheck.RoleArchitect, Object: taskRef}) {
			return nil
		}
		for _, r := range slices.Backward(w.Actions) {
			if r.Action.Kind == core.ActionStartArchitect && r.Action.Object == taskRef {
				b, err := core.DecodeSessionBrief(r.Action)
				if err != nil {
					return nil
				}
				return a(w, b)
			}
		}
		return nil
	}
}

// matterOf is the matter the brief hands, as the architect names it in its
// conclusion: the entry it carries, or the matter of the task's state.
func matterOf(b core.SessionBrief) string {
	for _, c := range b.Carried {
		if c.Kind == core.CarriedQueueEntry {
			return taskrules.MatterID(core.QueueEntry{No: c.No})
		}
	}
	return b.Matter
}

func taskConcluded(b core.SessionBrief, o kinds.Outcome) *kinds.ArchitectResult {
	return &kinds.ArchitectResult{
		Envelope:   kinds.Envelope{Kind: kinds.KindArchitectResult},
		Conclusion: kinds.Conclusion{Matter: matterOf(b), Outcome: o},
	}
}

// passed is the verification that passes, with the statement that no units
// follow.
func passed(b core.SessionBrief) *kinds.ArchitectResult {
	r := taskConcluded(b, kinds.OutcomeVerify)
	r.Verification = &kinds.Verification{Result: kinds.VerificationResultPassed, Text: "The task meets its done criteria."}
	r.NoMoreUnits = true
	return r
}

// decomposeThenVerify answers 拆解 with no units and 验收 with a pass.
func decomposeThenVerify(_ *modelcheck.World, b core.SessionBrief) []kinds.Result {
	switch b.Origin {
	case flow.OriginDecompose:
		return []kinds.Result{taskConcluded(b, kinds.OutcomeNoUnits)}
	case flow.OriginVerify:
		return []kinds.Result{passed(b)}
	}
	return nil
}

// withUnits gives the task in 等单元 the units, each implementing with its
// current plan handed to its engineer and a look an hour after taskT0 still
// ahead, so that the engine's rules keep the unit waiting for the look
// (design-flow "单元的下一步", 实施中, 有下次查看的时刻，还没有到); time does not
// pass in the task's cases. taskEdit is applied to the task and unitEdit to
// each unit.
func withUnits(taskEdit func(*core.TaskView), unitEdit func(*core.UnitView), units ...ids.ItemID) []coretest.Option {
	opts := []coretest.Option{coretest.WithTask(theTask, flow.TaskAwaitingUnits, func(t *core.TaskView) {
		t.Ledger.Units = nil
		for _, id := range units {
			t.Ledger.Units = append(t.Ledger.Units, port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: taskProject, Task: theTask, Status: port.StatusStarted})
		}
		taskEdit(t)
	})}
	look := taskT0.Add(time.Hour)
	looks := func(u *core.UnitView) { u.Flow.NextLook = &look }
	for _, id := range units {
		opts = append(opts, coretest.WithUnit(id, flow.UnitImplementing, coretest.OfTask(theTask), looks, unitEdit))
	}
	return opts
}

func snapshot(opts ...coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(taskProject, taskT0, opts...)
}

// asks is another architect asking the task's architect a question, once,
// while the task is in state. A question read after the task ended resumes
// the ended task's architect only to answer (design-flow "任务的判定表", row
// 已结束).
func asks(state flow.TaskState) modelcheck.Source {
	const flag = "model_task asked"
	q := port.QuestionRecord{ID: asked, Run: "0190a0b2-0000-7000-8000-000000000e06", Session: asker, Target: theTask, Text: "Which unit owns the schema?", AskedAt: taskT0}
	return modelcheck.Source{Name: "other architect", Events: func(w *modelcheck.World) []modelcheck.Event {
		if st, err := w.Snapshot.TaskState(theTask); w.Env[flag] != "" || err != nil || st != state {
			return nil
		}
		return []modelcheck.Event{{Label: "asks the task's architect", Apply: func(w *modelcheck.World) ([]core.Input, error) {
			if w.Env == nil {
				w.Env = map[string]string{}
			}
			w.Env[flag] = "yes"
			return []core.Input{coretest.Question(taskProject, w.Snapshot.Now, q)}, nil
		}}}
	}}
}

// answersWait is the answer to the question a run of the task's architect
// asked before concluding that it waits: once, while an entry of the task is
// held back for a question of that run.
func answersWait() modelcheck.Source {
	const flag = "model_task answered"
	return modelcheck.Source{Name: "answerer", Events: func(w *modelcheck.World) []modelcheck.Event {
		if w.Env[flag] != "" {
			return nil
		}
		for _, e := range w.Snapshot.Tasks[theTask].Queue {
			if h := e.HeldBack; h == nil || h.Kind != flow.HeldBackQuestion {
				continue
			}
			run := ids.RunID(e.HeldBack.Ref)
			var session ids.SessionID
			for id, of := range w.Sessions {
				if of == (modelcheck.Session{Role: modelcheck.RoleArchitect, Object: taskRef}) {
					session = id
				}
			}
			q := port.QuestionRecord{
				ID: "q-wait", Run: run, Session: session, Target: coretest.OtherTask, Text: "May the schema change?", AskedAt: taskT0,
				Answer: &port.Answer{Text: "Yes.", Source: port.AnswerSourceUser, At: w.Snapshot.Now},
			}
			return []modelcheck.Event{{Label: "answers the question of run " + string(run), Apply: func(w *modelcheck.World) ([]core.Input, error) {
				if w.Env == nil {
					w.Env = map[string]string{}
				}
				w.Env[flag] = "yes"
				return []core.Input{coretest.Question(taskProject, w.Snapshot.Now, q)}, nil
			}}}
		}
		return nil
	}}
}

// takenInOrder fails when a start of the task's architect hands an entry
// while an entry before it in want is still queued.
func takenInOrder(want []int64) modelcheck.Property {
	return modelcheck.Property{Name: "order of the queue", Step: func(_ *modelcheck.World, mv modelcheck.Move) error {
		if mv.Step == nil {
			return nil
		}
		queued := map[int64]bool{}
		for _, e := range mv.To.Snapshot.Tasks[theTask].Queue {
			queued[e.No] = true
		}
		for _, n := range mv.Step.Next {
			if n.Action == nil || n.Action.Kind != core.ActionStartArchitect {
				continue
			}
			b, err := core.DecodeSessionBrief(*n.Action)
			if err != nil {
				return err
			}
			for _, c := range b.Carried {
				if c.Kind != core.CarriedQueueEntry {
					continue
				}
				for _, earlier := range want[:max(slices.Index(want, c.No), 0)] {
					if queued[earlier] {
						return fmt.Errorf("entry %d was handed while entry %d is queued", c.No, earlier)
					}
				}
			}
		}
		return nil
	}}
}

// answersAfterEnd fails when a next step resumes the task's architect only
// to answer while the world shows its session not ended: agent refuses to
// end a session while a run of it is in progress (design-flow "任务的判定表",
// row 已结束).
func answersAfterEnd() modelcheck.Property {
	return modelcheck.Property{Name: "reply-only after the end", Step: func(from *modelcheck.World, mv modelcheck.Move) error {
		if mv.Step == nil {
			return nil
		}
		for _, n := range mv.Step.Next {
			if n.Action == nil || n.Action.Kind != core.ActionStartArchitect || n.Action.Object != taskRef {
				continue
			}
			b, err := core.DecodeSessionBrief(*n.Action)
			if err != nil {
				return err
			}
			if v := from.Snapshot.Sessions[b.Session]; b.Purpose == core.PurposeArchitectReplyOnly && (v == nil || !v.Ended) {
				return fmt.Errorf("session %s is resumed only to answer before it has ended", b.Session)
			}
		}
		return nil
	}}
}

// replied reports whether a run of the task's architect returned a result
// that answers the question asked, which agent records on the question with
// the run's outcome.
func replied(w *modelcheck.World) bool {
	for _, r := range w.Agent.Runs {
		if w.Sessions[r.Session] != (modelcheck.Session{Role: modelcheck.RoleArchitect, Object: taskRef}) || r.Outcome == nil || r.Outcome.Result == nil {
			continue
		}
		if slices.ContainsFunc(r.Outcome.Result.Replies, func(p port.Reply) bool { return p.To == string(asked) }) {
			return true
		}
	}
	return false
}

// idle is the end of a case whose units do not end: the architect's queue
// is empty, no input is left to process, no action is unfinished and the
// architect is not running.
func idle(w *modelcheck.World) bool {
	return len(w.Snapshot.Tasks[theTask].Queue) == 0 && len(w.Pending) == 0 && len(w.Changes) == 0 && len(w.Runs) == 0 &&
		!slices.ContainsFunc(w.Actions, func(a modelcheck.ActionRecord) bool { return a.Phase != modelcheck.PhaseFinished })
}

// taskCases are the task's cases of a tier. The gate's units end only in a
// quiet world, and in the cases of a question and of the order of the queue
// they do not end at all; it allows one stop of a run in the first case and
// in the case of a question to the ended task, and has carriedCase besides.
// The deep tier lets the units end in every case, in a quiet world in the
// case of a question queued for the architect and at any time in the
// others, and allows a restart of the service in every case and stops of
// the run in the cases where the architect works. In both tiers the
// question to the ended task comes at any time after the task ended. Each
// ceiling is 1.2 times the worlds measured in its tier.
func taskCases(deep bool) []taskCase {
	theme := func(u *core.UnitView) { u.Ledger.Theme = true }
	declared := func(t *core.TaskView) { t.Ledger.NoMoreUnits = true }
	priority := func(u *core.UnitView) { u.Ledger.Priority = port.PriorityHigh }
	none, plain := func(*core.TaskView) {}, func(*core.UnitView) {}
	entry := func(no int64, origin flow.QueueOrigin, ref string, units ...ids.ItemID) core.QueueEntry {
		return core.QueueEntry{No: no, Origin: origin, Ref: ref, Units: units, Since: taskT0}
	}
	ends := quietOnly(decidetest.UnitEnds())
	if deep {
		ends = decidetest.UnitEnds()
	}
	tier := func(gate, deepCeiling int, gateBudgets, deepBudgets map[string]int) (int, map[string]int) {
		if deep {
			return deepCeiling, deepBudgets
		}
		return gate, gateBudgets
	}
	restart := map[string]int{modelcheck.ClassRestart: 1}
	restartStop := map[string]int{modelcheck.ClassRestart: 1, decidetest.ClassRunStopped: 1}
	replies := func(w *modelcheck.World, b core.SessionBrief) []kinds.Result {
		switch {
		case b.Purpose == core.PurposeArchitectReplyOnly:
			return []kinds.Result{&kinds.ArchitectReplyOnly{Envelope: kinds.Envelope{
				Kind: kinds.KindArchitectReplyOnly, Replies: []kinds.Reply{{To: string(asked), Text: "Unit A owns it."}},
			}}}
		case b.Origin == flow.OriginQuestion || b.Origin == flow.OriginUserMessage:
			return []kinds.Result{taskConcluded(b, kinds.OutcomeReply)}
		}
		return decomposeThenVerify(w, b)
	}

	var cases []taskCase
	c := taskCase{
		name:    "拆解写明不需要单元，验收通过并声明没有后续，architect 中途停下",
		snap:    snapshot(coretest.WithTask(theTask, flow.TaskDecomposing)),
		answers: decomposeThenVerify,
		rows:    []string{rowDecompose, rowVerifying, rowPassed, rowNoMore, taskRowStopped, rowMatter + "拆解", rowMatter + "验收"},
	}
	c.ceiling, c.budgets = tier(138, 717, map[string]int{decidetest.ClassRunStopped: 1},
		map[string]int{modelcheck.ClassRestart: 1, decidetest.ClassRunStopped: 2})
	cases = append(cases, c)

	c = taskCase{
		name:    "一个主题单元结束，有没有后续的声明，不经验收就结束",
		snap:    snapshot(withUnits(declared, theme, taskUnitA)...),
		sources: []modelcheck.Source{ends},
		rows:    []string{rowUnitEnded, rowVerifying},
	}
	c.ceiling, c.budgets = tier(6, 13, nil, restart)
	cases = append(cases, c)

	c = taskCase{
		name:    "两个单元以任意先后结束，然后验收",
		snap:    snapshot(withUnits(none, plain, taskUnitA, taskUnitB)...),
		answers: decomposeThenVerify,
		sources: []modelcheck.Source{ends},
		rows:    []string{rowAwaitUnits, rowUnitEnded, rowVerifying, rowPassed, rowNoMore, rowMatter + "验收"},
	}
	c.ceiling, c.budgets = tier(109, 888, nil, restartStop)
	cases = append(cases, c)

	c = taskCase{
		name: "验收不通过而没有新的单元，重新交回，再验收通过",
		snap: snapshot(coretest.WithTask(theTask, flow.TaskVerifying)),
		answers: func(_ *modelcheck.World, b core.SessionBrief) []kinds.Result {
			if b.Reason == "" {
				r := taskConcluded(b, kinds.OutcomeVerify)
				r.Verification = &kinds.Verification{Result: kinds.VerificationResultFailed, Text: "The schema is missing."}
				return []kinds.Result{r}
			}
			return []kinds.Result{passed(b)}
		},
		rows: []string{rowVerifying, rowTake, taskRowFailed, rowPassed, rowNoMore, rowMatter + "验收"},
	}
	c.ceiling, c.budgets = tier(45, 364, nil, restartStop)
	cases = append(cases, c)

	c = taskCase{
		name: "拆解时等提问的答复，答复放行之后写明不需要单元，再验收",
		snap: snapshot(coretest.WithTask(theTask, flow.TaskDecomposing)),
		answers: func(w *modelcheck.World, b core.SessionBrief) []kinds.Result {
			if b.Origin != flow.OriginDecompose {
				return decomposeThenVerify(w, b)
			}
			// The answer reached the architect's session once a start carried
			// it, even when that run stopped before using it.
			if slices.ContainsFunc(w.Snapshot.Tasks[theTask].Deliveries, func(d core.Delivery) bool { return d.Kind == core.DeliveryAnswer }) {
				return []kinds.Result{taskConcluded(b, kinds.OutcomeNoUnits)}
			}
			return []kinds.Result{taskConcluded(b, kinds.OutcomeWaiting)}
		},
		sources: []modelcheck.Source{quietOnly(answersWait())},
		rows:    []string{rowDecompose, rowVerifying, rowTake, rowAnswered, rowPassed, rowNoMore, rowMatter + "拆解", rowMatter + "验收"},
	}
	c.ceiling, c.budgets = tier(58, 688, nil, restartStop)
	cases = append(cases, c)

	// The question comes while the task awaits its units and the units end
	// only in a quiet world, so it is read before the task can end.
	c = taskCase{
		name: "别的 architect 提问，排进队列并答复",
		snap: snapshot(append(withUnits(none, plain, taskUnitA),
			coretest.WithSession(asker, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(coretest.OtherTask)}))...),
		answers: replies,
		sources: []modelcheck.Source{quietOnly(asks(flow.TaskAwaitingUnits))},
		goal:    idle,
		rows:    []string{rowAsked, rowAwaitUnits, rowTake},
	}
	c.ceiling, c.budgets = tier(14, 1323, nil, restartStop)
	if deep {
		c.name += "，单元结束之后验收"
		c.sources, c.goal = append(c.sources, quietOnly(decidetest.UnitEnds())), nil
		c.rows = append(c.rows, rowUnitEnded, rowVerifying, rowPassed, rowNoMore, rowMatter+"验收")
	}
	cases = append(cases, c)

	// The task ends on its verification, which ends its architect's
	// session; the question comes at any time after the task ended, also
	// before the end of the session is done, and reaches the ended session
	// through a run that only answers, which may stop; the question is then
	// handed again until a run answers it. A question read before the end of
	// the session is done waits for it, as agent refuses to end a session
	// while a run of it is in progress, and the end's result decides the
	// task again. A run that ends before the result of the start that began
	// it is processed is left out; carriedCase explores that order for what
	// a start carries.
	c = taskCase{
		name: "任务结束之后别的 architect 提问，恢复 architect 只作答复",
		snap: snapshot(coretest.WithTask(theTask, flow.TaskVerifying),
			coretest.WithSession(asker, port.SessionKindArchitect, core.ObjectRef{Kind: core.ObjectTask, ID: string(coretest.OtherTask)})),
		answers: replies,
		sources: []modelcheck.Source{asks(flow.TaskEnded)},
		goal: func(w *modelcheck.World) bool {
			return idle(w) && w.Snapshot.Tasks[theTask].Ledger.Status.Ended() && replied(w)
		},
		rows:         []string{rowVerifying, rowPassed, rowNoMore, rowMatter + "验收", rowAsked, rowEnded, taskRowStopped},
		props:        []modelcheck.Property{answersAfterEnd()},
		startedFirst: true,
	}
	c.ceiling, c.budgets = tier(301, 722, map[string]int{decidetest.ClassRunStopped: 1}, restartStop)
	cases = append(cases, c)

	c = taskCase{
		name: "几类事同时排队，按类别和优先取",
		snap: snapshot(withUnits(func(t *core.TaskView) {
			t.Queue = []core.QueueEntry{
				entry(1, flow.OriginQuestion, "q-a", taskUnitA),
				entry(2, flow.OriginUserMessage, "tell-1"),
				entry(3, flow.OriginQuestion, "q-b"),
			}
		}, priority, taskUnitA)...),
		answers: replies,
		goal:    idle,
		rows:    []string{rowTake, rowAwaitUnits},
		props:   []modelcheck.Property{takenInOrder([]int64{2, 1, 3})},
	}
	c.ceiling, c.budgets = tier(33, 3396, nil, restartStop)
	if deep {
		c.name += "，单元随时结束"
		c.sources, c.goal = []modelcheck.Source{ends}, nil
		c.rows = append(c.rows, rowUnitEnded, rowVerifying, rowPassed, rowMatter+"验收", rowConcludeLate)
		return append(cases, c)
	}
	return append(cases, c, carriedCase())
}

// carriedCase is the gate's case of a question queued for the architect, an
// entry in its mailbox and an answer to an earlier question of the architect
// not yet delivered, where one run ends without a valid result, before or
// after the result of the start that began it is processed, and the next
// run answers the question.
func carriedCase() taskCase {
	return taskCase{
		name: "architect 的一次运行没有合法的结果，排着的事、信箱和答复交给下一次运行",
		snap: snapshot(withUnits(func(t *core.TaskView) {
			t.Queue = []core.QueueEntry{{No: 1, Origin: flow.OriginQuestion, Ref: "q-a", Units: []ids.ItemID{taskUnitA}, Since: taskT0}}
			t.Mailbox = []core.MailboxEntry{{Kind: flow.MailboxIssueComment, Units: []ids.ItemID{taskUnitA}, Since: taskT0}}
			t.Deliveries = []core.Delivery{{Kind: core.DeliveryAnswer, Ref: "q-earlier", Session: formerArchitect}}
		}, func(*core.UnitView) {}, taskUnitA)...),
		answers: func(_ *modelcheck.World, b core.SessionBrief) []kinds.Result {
			return []kinds.Result{taskConcluded(b, kinds.OutcomeReply)}
		},
		budgets: map[string]int{decidetest.ClassRunNoResult: 1},
		ceiling: 42,
		goal:    idle,
		rows:    []string{rowTake, rowAwaitUnits, taskRowInvalid},
	}
}

// TestModelTaskQuick explores the task's cases of the gate: the rows of the
// task itself in design-flow "任务的判定表", its next step, the queue of its
// architect and the dispatch of the conclusions, with the units' own
// progression left out and their ends arriving as changes of the ledger.
func TestModelTaskQuick(t *testing.T) {
	runTier(t, taskCases(false))
}

// TestModelTaskCarriedToEndedRun checks, on carriedCase, that the result of
// the architect's start processed after the outcome of its run without a
// valid result leaves the queue entry untaken, the mailbox entry in place and
// the answer undelivered and the next start carries all three, with no
// reason, while in the ordinary order the result takes them and records the
// answer as delivered to the run, and after a valid result processed first,
// which answers and withdraws the queue entry, takes the mailbox entry and
// the answer the run received.
func TestModelTaskCarriedToEndedRun(t *testing.T) {
	sc := taskScenario(t, carriedCase())
	sc.World.Budgets = maps.Clone(sc.Budgets)
	m := &modelcheck.Model{Stages: sc.Stages, Actions: sc.Actions, Sources: sc.Sources}
	architect := modelcheck.Session{Role: modelcheck.RoleArchitect, Object: taskRef}
	begin, done, result := `^begin start-architect `, `^end start-architect .* done$`, `^action-result `
	begun := sessionsFollow(t, m, sc.World, begin)
	run := begun.Runs[architect]
	deliveredTo := func(t *testing.T, v *core.TaskView, want ids.RunID) {
		t.Helper()
		if len(v.Deliveries) != 1 || v.Deliveries[0].Delivered != (want != "") || v.Deliveries[0].DeliveredRun != want {
			t.Errorf("deliveries %+v, want the answer delivered to run %q", v.Deliveries, want)
		}
	}

	t.Run("outcome first", func(t *testing.T) {
		w := sessionsFollow(t, m, begun, `^session runs: run \S+ no_result$`, `^run-outcome `, done, result)
		v := w.Snapshot.Tasks[theTask]
		if len(v.Queue) != 1 || v.Queue[0].Taken != "" || len(v.Mailbox) != 1 {
			t.Fatalf("queue %+v and mailbox %+v, want the entry untaken and the mailbox entry kept", v.Queue, v.Mailbox)
		}
		deliveredTo(t, v, "")
		var next *core.SessionBrief
		for _, r := range w.Actions {
			if r.Action.Kind == core.ActionStartArchitect && r.Phase != modelcheck.PhaseFinished {
				b, err := core.DecodeSessionBrief(r.Action)
				sessionsMust(t, err)
				next = &b
			}
		}
		want := []core.CarriedItem{
			{Kind: core.CarriedQueueEntry, No: 1},
			{Kind: core.CarriedMailboxEntry, Mailbox: v.Mailbox[0].Kind, Since: v.Mailbox[0].Since},
			{Kind: core.CarriedDelivery, Delivery: core.DeliveryAnswer, Ref: "q-earlier"},
		}
		if next == nil || next.Reason != "" || !slices.EqualFunc(next.Carried, want, func(a, b core.CarriedItem) bool {
			return a.Kind == b.Kind && a.No == b.No && a.Mailbox == b.Mailbox && a.Since.Equal(b.Since) && a.Delivery == b.Delivery && a.Ref == b.Ref
		}) {
			t.Errorf("next start brief %+v, want one carrying %+v with no reason", next, want)
		}
	})

	t.Run("start first", func(t *testing.T) {
		w := sessionsFollow(t, m, begun, done, result)
		v := w.Snapshot.Tasks[theTask]
		if len(v.Queue) != 1 || v.Queue[0].Taken != run || len(v.Mailbox) != 0 {
			t.Errorf("queue %+v and mailbox %+v, want the entry taken by %s and the mailbox empty", v.Queue, v.Mailbox, run)
		}
		deliveredTo(t, v, run)
	})

	t.Run("valid result first", func(t *testing.T) {
		w := sessionsFollow(t, m, begun, `^session runs: run \S+ valid_result `, `^run-outcome `, done, result)
		v := w.Snapshot.Tasks[theTask]
		if len(v.Queue) != 0 || len(v.Mailbox) != 0 {
			t.Errorf("queue %+v and mailbox %+v, want the entry withdrawn and the mailbox empty", v.Queue, v.Mailbox)
		}
		deliveredTo(t, v, run)
	})
}

// runTier runs each case of a tier as a subtest.
func runTier(t *testing.T, cases []taskCase) {
	t.Helper()
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if st := runTask(t, c); st.States < 2 {
				t.Errorf("%s explored %d worlds", c.name, st.States)
			}
		})
	}
}
