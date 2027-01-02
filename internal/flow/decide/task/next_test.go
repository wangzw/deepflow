package task_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	architect = ids.SessionID("0190a0b2-0000-7000-8000-0000000000c1")
	archRun   = ids.RunID("0190a0b2-0000-7000-8000-0000000000d1")
)

var taskObj = core.ObjectRef{Kind: core.ObjectTask, ID: string(theTask)}

func rules(t *testing.T, allow bool) *core.Rules {
	t.Helper()
	r := &core.Rules{}
	if err := task.Register(r); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := r.SetPrecondition(func(*core.Snapshot, core.ObjectRef, core.ActionKind) bool { return allow }); err != nil {
		t.Fatal(err)
	}
	return r
}

func taskSnap(state flow.TaskState, edits []coretest.TaskEdit, opts ...coretest.Option) *core.Snapshot {
	return coretest.NewSnapshot(project, at(1000), append([]coretest.Option{coretest.WithTask(theTask, state, edits...)}, opts...)...)
}

func withQueue(q ...core.QueueEntry) coretest.TaskEdit {
	return func(t *core.TaskView) { t.Queue = q }
}

func withSession() coretest.Option {
	return coretest.WithSession(architect, port.SessionKindArchitect, taskObj)
}

func decoded(t *testing.T, n core.Next) core.SessionBrief {
	t.Helper()
	if n.Action == nil {
		t.Fatalf("no action, wait %q", n.Wait)
	}
	b, err := core.DecodeSessionBrief(*n.Action)
	if err != nil {
		t.Fatalf("DecodeSessionBrief: %v", err)
	}
	return b
}

func ledgerEvent(n core.Next) port.EventPayload {
	for _, w := range n.Ledger {
		if e, ok := w.(port.RecordEvent); ok {
			return e.Payload
		}
	}
	return nil
}

func hold(reason flow.HoldReason) coretest.TaskEdit {
	return func(t *core.TaskView) {
		t.Ledger.Holds = append(t.Ledger.Holds, port.Hold{ID: "h", Item: theTask, Reason: reason.String()})
	}
}

func verified(noMore bool, verdict *bool) coretest.TaskEdit {
	return func(t *core.TaskView) { t.Ledger.NoMoreUnits, t.Ledger.Verification = noMore, verdict }
}

func themeUnit(theme bool) coretest.Option {
	return coretest.WithUnit(coretest.OtherUnit, flow.UnitEnded, coretest.OfTask(theTask), func(u *core.UnitView) { u.Ledger.Theme = theme })
}

// withdrawn returns the numbers of the entries the writes take out.
func withdrawn(ws []core.FlowWrite) []int64 {
	var nos []int64
	for _, w := range ws {
		if q, ok := w.(core.QueueWrite); ok && q.Removed {
			nos = append(nos, q.Entry.No)
		}
	}
	return nos
}

func yes() *bool { v := true; return &v }

// TestTaskNextRows checks each row of the table of states of design-flow
// "任务的判定表" with a state that reaches it and one that falls through it.
func TestTaskNextRows(t *testing.T) {
	entry1 := entry(7, flow.OriginQuestion, 1, unitA)
	running := func(tv *core.TaskView) { tv.Run = flow.RunRunning }
	openUnit := func(tv *core.TaskView) {
		tv.Ledger.Units = []port.ItemInfo{{ID: unitA, Kind: port.ItemKindUnit, Task: theTask, Status: port.StatusStarted}}
	}
	tests := []struct {
		name  string
		state flow.TaskState
		edits []coretest.TaskEdit
		opts  []coretest.Option
		check func(t *testing.T, n core.Next, ok bool)
	}{
		{"row 1 withdrawn, no unit left", flow.TaskWithdrawing, nil, nil, func(t *testing.T, n core.Next, ok bool) {
			if _, is := ledgerEvent(n).(port.Cancelled); !ok || !is {
				t.Errorf("ok %v, event %T, want a cancelled event", ok, ledgerEvent(n))
			}
		}},
		{"row 1 falls through: architect still running", flow.TaskWithdrawing, []coretest.TaskEdit{running}, nil, func(t *testing.T, n core.Next, ok bool) {
			if !ok || n.Wait != task.WaitUnitsEnd || n.Ledger != nil {
				t.Errorf("ok %v, wait %q, ledger %v, want the wait of row 2", ok, n.Wait, n.Ledger)
			}
		}},
		{"row 2 withdrawn, unit not ended", flow.TaskWithdrawing, []coretest.TaskEdit{openUnit}, nil, func(t *testing.T, n core.Next, ok bool) {
			if !ok || n.Wait != task.WaitUnitsEnd {
				t.Errorf("ok %v, wait %q", ok, n.Wait)
			}
		}},
		{"row 3 takes the first entry", flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(entry1)}, nil, func(t *testing.T, n core.Next, ok bool) {
			b := decoded(t, n)
			if b.Purpose != core.PurposeArchitectWork || b.Origin != flow.OriginQuestion || !slices.Equal(b.Units, []ids.ItemID{unitA}) ||
				!slices.Contains(b.Carried, core.CarriedItem{Kind: core.CarriedQueueEntry, No: 7}) {
				t.Errorf("brief %+v", b)
			}
		}},
		{"row 3 skips a held back entry", flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(func() core.QueueEntry {
			e := entry1
			e.HeldBack = &flow.HeldBack{Kind: flow.HeldBackQuestion, Ref: "r"}
			return e
		}())}, nil, func(t *testing.T, n core.Next, ok bool) {
			if !ok || n.Action != nil || n.Wait != task.WaitUnitChanges {
				t.Errorf("ok %v, action %v, wait %q, want the wait of row 5", ok, n.Action, n.Wait)
			}
		}},
		{"row 4 starts the decomposition", flow.TaskDecomposing, nil, nil, func(t *testing.T, n core.Next, ok bool) {
			b := decoded(t, n)
			if b.Matter != "decompose" || !b.First || b.Session != "" {
				t.Errorf("brief %+v", b)
			}
		}},
		{"row 4 resumes the session it has", flow.TaskDecomposing, nil, []coretest.Option{withSession()}, func(t *testing.T, n core.Next, ok bool) {
			if b := decoded(t, n); b.First || b.Session != architect {
				t.Errorf("brief %+v", b)
			}
		}},
		{"row 5 waits for the units", flow.TaskAwaitingUnits, nil, nil, func(t *testing.T, n core.Next, ok bool) {
			if !ok || n.Wait != task.WaitUnitChanges || n.Action != nil {
				t.Errorf("ok %v, wait %q", ok, n.Wait)
			}
		}},
		{"row 6 waits for a hold", flow.TaskVerifying, []coretest.TaskEdit{hold(flow.HoldIterationLimit)}, nil, func(t *testing.T, n core.Next, ok bool) {
			if n.Wait != task.WaitHoldReleased {
				t.Errorf("wait %q", n.Wait)
			}
		}},
		{"row 7 waits for an answer: entry held back", flow.TaskVerifying, []coretest.TaskEdit{withQueue(func() core.QueueEntry {
			e := entry1
			e.HeldBack = &flow.HeldBack{Kind: flow.HeldBackPending, Ref: "p"}
			return e
		}())}, nil, func(t *testing.T, n core.Next, ok bool) {
			if n.Wait != task.WaitAnswer {
				t.Errorf("wait %q", n.Wait)
			}
		}},
		{"row 7 waits for an answer: pending of the architect", flow.TaskVerifying, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Ledger.Pendings = []port.PendingValue{{ID: "p1", Raiser: archRun}}
		}}, []coretest.Option{withSession(), coretest.WithSessionRun(architect, archRun, func(r *core.RunView) { r.Ended = true })}, func(t *testing.T, n core.Next, ok bool) {
			if n.Wait != task.WaitAnswer {
				t.Errorf("wait %q", n.Wait)
			}
		}},
		{"row 7 falls through: pending answered", flow.TaskVerifying, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Ledger.Pendings = []port.PendingValue{{ID: "p1", Raiser: archRun, Answered: true}}
		}}, []coretest.Option{withSession(), coretest.WithSessionRun(architect, archRun)}, func(t *testing.T, n core.Next, ok bool) {
			if decoded(t, n).Matter != "verify" {
				t.Errorf("want the resume of row 9")
			}
		}},
		{"row 8 ends a verified task", flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes())}, nil, func(t *testing.T, n core.Next, ok bool) {
			if _, is := ledgerEvent(n).(port.Completed); !is {
				t.Errorf("event %T", ledgerEvent(n))
			}
		}},
		{"row 8 ends a task that needs no verification", flow.TaskVerifying, []coretest.TaskEdit{verified(true, nil)}, []coretest.Option{themeUnit(true)}, func(t *testing.T, n core.Next, ok bool) {
			if _, is := ledgerEvent(n).(port.Completed); !is {
				t.Errorf("event %T", ledgerEvent(n))
			}
		}},
		{"row 9: two theme units need verification", flow.TaskVerifying, []coretest.TaskEdit{verified(true, nil)}, []coretest.Option{themeUnit(false)}, func(t *testing.T, n core.Next, ok bool) {
			if b := decoded(t, n); b.Matter != "verify" {
				t.Errorf("brief %+v", b)
			}
		}},
		{"row 9 resumes the verification", flow.TaskVerifying, nil, []coretest.Option{withSession()}, func(t *testing.T, n core.Next, ok bool) {
			if b := decoded(t, n); b.Matter != "verify" || b.Session != architect || b.First {
				t.Errorf("brief %+v", b)
			}
		}},
		{"row 8 is held by a user pause", flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes()), hold(flow.HoldUserPause)}, nil, func(t *testing.T, n core.Next, ok bool) {
			if n.Wait != task.WaitEndNotAllowed || n.Ledger != nil {
				t.Errorf("wait %q ledger %v", n.Wait, n.Ledger)
			}
		}},
		{"row 10 answers an ended task", flow.TaskEnded, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Deliveries = []core.Delivery{{Kind: core.DeliveryQuestion, Ref: "q1", Session: architect}}
		}}, []coretest.Option{coretest.WithSession(architect, port.SessionKindArchitect, taskObj, func(v *core.SessionView) { v.Ended = true })}, func(t *testing.T, n core.Next, ok bool) {
			b := decoded(t, n)
			if b.Purpose != core.PurposeArchitectReplyOnly || b.Session != architect || b.EndedArchitect != port.EndedArchitectReplyOnly ||
				!slices.Contains(b.Carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: core.DeliveryQuestion, Ref: "q1"}) {
				t.Errorf("brief %+v", b)
			}
		}},
		{"row 10 falls through: nothing undelivered", flow.TaskEnded, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Deliveries = []core.Delivery{{Kind: core.DeliveryQuestion, Ref: "q1", Delivered: true}}
		}}, []coretest.Option{withSession()}, func(t *testing.T, n core.Next, ok bool) {
			if ok {
				t.Errorf("step %+v", n)
			}
		}},
		{"row 10 falls through: the architect's session not ended yet", flow.TaskEnded, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Deliveries = []core.Delivery{{Kind: core.DeliveryWords, Ref: "w1", Session: architect}}
		}}, []coretest.Option{withSession()}, func(t *testing.T, n core.Next, ok bool) {
			if ok {
				t.Errorf("step %+v, want none before the session has ended", n)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := taskSnap(tc.state, tc.edits, tc.opts...)
			n, ok, err := rules(t, true).NextStep(s, taskObj)
			if err != nil {
				t.Fatalf("NextStep: %v", err)
			}
			tc.check(t, n, ok)
		})
	}
}

// TestTaskReplyOnlyAfterSessionEnd checks that a question reaching an ended
// task before the end of its architect's session is done starts nothing, and
// that the reply-only run starts once the session has ended (design-flow
// "任务的判定表", row 已结束).
func TestTaskReplyOnlyAfterSessionEnd(t *testing.T) {
	r := rules(t, true)
	end, _, err := r.NextStep(taskSnap(flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes())}, withSession()), taskObj)
	if err != nil || !slices.ContainsFunc(end.Actions, func(a core.Action) bool {
		return a.Kind == core.ActionEndSession && a.Object.ID == string(architect)
	}) {
		t.Fatalf("end step %+v, %v: want it to end the architect's session", end, err)
	}
	asker := coretest.WithSession(engineerSession, port.SessionKindEngineer, core.ObjectRef{Kind: core.ObjectUnit, ID: string(unitA)})
	d := deliveryWrites(applyCell(t, "engineer 或别的 architect 的提问", flow.TaskEnded, taskSnap(flow.TaskEnded, nil, withSession(), asker), questionIn(false)).Flow)
	if len(d) != 1 {
		t.Fatalf("delivery writes %+v, want the question recorded", d)
	}
	undelivered := func(tv *core.TaskView) { tv.Deliveries = []core.Delivery{d[0].State} }
	n, ok, err := r.NextStep(taskSnap(flow.TaskEnded, []coretest.TaskEdit{undelivered}, withSession(), asker), taskObj)
	if err != nil || ok {
		t.Fatalf("session end not done: step %+v, %v, want none", n, err)
	}
	ended := coretest.WithSession(architect, port.SessionKindArchitect, taskObj, func(v *core.SessionView) { v.Ended = true })
	n, _, err = r.NextStep(taskSnap(flow.TaskEnded, []coretest.TaskEdit{undelivered}, ended, asker), taskObj)
	if err != nil {
		t.Fatalf("NextStep: %v", err)
	}
	b := decoded(t, n)
	if b.Purpose != core.PurposeArchitectReplyOnly || b.Session != architect ||
		!slices.Contains(b.Carried, core.CarriedItem{Kind: core.CarriedDelivery, Delivery: core.DeliveryQuestion, Ref: string(question1)}) {
		t.Errorf("brief %+v, want the reply-only resume of the ended session with the question", b)
	}
}

// TestTaskEndStep checks what ending a task writes and raises.
func TestTaskEndStep(t *testing.T) {
	issue := func(tv *core.TaskView) { tv.Ledger.Issue = &port.IssueRef{} }
	mail := core.MailboxEntry{Kind: flow.MailboxApproved, Since: at(2)}
	q := entry(3, flow.OriginQuestion, 1, unitA)
	end := func(tv *core.TaskView) { tv.Mailbox = []core.MailboxEntry{mail}; tv.Queue = []core.QueueEntry{q} }
	t.Run("cancelled", func(t *testing.T) {
		s := taskSnap(flow.TaskWithdrawing, []coretest.TaskEdit{issue, end}, withSession())
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		if _, is := ledgerEvent(n).(port.Cancelled); !is {
			t.Fatalf("event %T", ledgerEvent(n))
		}
		if n.Row != "design-flow#任务的判定表|撤回中" {
			t.Errorf("row %q, want row 1's", n.Row)
		}
		if !slices.Contains(withdrawn(n.Flow), q.No) ||
			!slices.ContainsFunc(n.Flow, func(w core.FlowWrite) bool {
				m, ok := w.(core.MailboxWrite)
				return ok && m.Removed && m.Entry.Kind == mail.Kind
			}) ||
			!slices.ContainsFunc(n.Flow, func(w core.FlowWrite) bool {
				r, ok := w.(core.TaskRecordWrite)
				return ok && r.Task == theTask && r.Ended
			}) {
			t.Errorf("flow writes %+v", n.Flow)
		}
		kindsOf := map[core.ActionKind]string{}
		for _, a := range n.Actions {
			kindsOf[a.Kind] = a.For
		}
		if kindsOf[core.ActionCloseTaskIssue] != task.ForNotPlanned {
			t.Errorf("close-task-issue For %q", kindsOf[core.ActionCloseTaskIssue])
		}
		if _, ok := kindsOf[core.ActionEndSession]; !ok {
			t.Error("no end-session action")
		}
		if err := n.Validate(); err != nil {
			t.Errorf("Validate: %v", err)
		}
	})
	t.Run("completed closes as completed, without an issue or session raises nothing", func(t *testing.T) {
		s := taskSnap(flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes()), issue})
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		if len(n.Actions) != 1 || n.Actions[0].For != task.ForCompleted {
			t.Errorf("actions %+v", n.Actions)
		}
		if n.Row != "design-flow#任务的判定表|验收中" {
			t.Errorf("row %q, want row 8's", n.Row)
		}
		s = taskSnap(flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes())})
		if n, _, _ = rules(t, true).NextStep(s, taskObj); len(n.Actions) != 0 {
			t.Errorf("actions %+v", n.Actions)
		}
	})
	t.Run("cancellation while the project is paused keeps the record", func(t *testing.T) {
		paused := coretest.WithProjectView(func(p *core.ProjectView) { since := at(5); p.PausedSince = &since })
		s := taskSnap(flow.TaskWithdrawing, []coretest.TaskEdit{issue, end}, paused)
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		if _, is := ledgerEvent(n).(port.Cancelled); !is || len(n.Flow) != 0 || len(n.Actions) != 0 {
			t.Errorf("event %T, flow %+v, actions %+v", ledgerEvent(n), n.Flow, n.Actions)
		}
	})
}

// TestTaskAwaitsUnreleasedAnswer checks row 7 for a question of the
// architect that has no answer yet: a verified task that could end waits
// while the answer is held for the answering side's plan change, and ends
// once it is released, even before it is delivered.
func TestTaskAwaitsUnreleasedAnswer(t *testing.T) {
	answer := func(held bool) coretest.TaskEdit {
		return func(tv *core.TaskView) {
			d := core.Delivery{Kind: core.DeliveryAnswer, Ref: "q-1", Session: architect}
			if held {
				d.Held, d.HeldFor = true, core.PlanChanges([]ids.ItemID{unitA})
			}
			tv.Deliveries = []core.Delivery{d}
		}
	}
	n, ok, err := rules(t, true).NextStep(taskSnap(flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes()), answer(true)}), taskObj)
	if err != nil || !ok || n.Wait != task.WaitAnswer || n.Ledger != nil {
		t.Errorf("held: %+v, %v, %v, want the wait of row 7", n, ok, err)
	}
	n, ok, err = rules(t, true).NextStep(taskSnap(flow.TaskVerifying, []coretest.TaskEdit{verified(true, yes()), answer(false)}), taskObj)
	if _, is := ledgerEvent(n).(port.Completed); err != nil || !ok || !is {
		t.Errorf("released: %+v, %v, %v, want the end of row 8", n, ok, err)
	}
}

// TestTaskTakeWithdrawsStale checks that a write-plan entry whose unit has a
// plan is taken out when its turn comes, unless it is held back.
func TestTaskTakeWithdrawsStale(t *testing.T) {
	stale := entry(1, flow.OriginWritePlan, 1, unitA)
	real := entry(2, flow.OriginQuestion, 2, unitB)
	planned := unit(unitA, flow.UnitAwaitingStart)
	t.Run("withdrawn with the take", func(t *testing.T) {
		s := taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(stale, real)}, planned)
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		if !slices.Contains(withdrawn(n.Flow), stale.No) || decoded(t, n).Carried[0].No != 2 {
			t.Errorf("flow %+v", n.Flow)
		}
	})
	t.Run("withdrawn with a wait, and not when the action is refused", func(t *testing.T) {
		s := taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(stale)}, planned)
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		if n.Wait != task.WaitUnitChanges || !slices.Contains(withdrawn(n.Flow), stale.No) {
			t.Errorf("wait %q flow %+v", n.Wait, n.Flow)
		}
		s = taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(stale, real)}, planned)
		if n, _, _ = rules(t, false).NextStep(s, taskObj); len(n.Flow) != 0 {
			t.Errorf("flow %+v after a refused start", n.Flow)
		}
	})
	t.Run("held back on a pending stays", func(t *testing.T) {
		held := stale
		held.HeldBack = &flow.HeldBack{Kind: flow.HeldBackPending, Ref: "p"}
		s := taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(held)}, planned)
		if n, _, _ := rules(t, true).NextStep(s, taskObj); len(n.Flow) != 0 {
			t.Errorf("flow %+v", n.Flow)
		}
	})
	t.Run("a unit awaiting its plan keeps its entry", func(t *testing.T) {
		s := taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(stale)}, unit(unitA, flow.UnitAwaitingPlan))
		if n, _, _ := rules(t, true).NextStep(s, taskObj); decoded(t, n).Origin != flow.OriginWritePlan {
			t.Errorf("step %+v", n)
		}
	})
}

// TestTaskPausedUnitCancelled checks a unit the user paused and then
// cancelled: its hold lost its effect when it ended, so the verifying task
// does not wait at row 7 for its entries; the entry about it is handed and
// its write-plan entry is taken out.
func TestTaskPausedUnitCancelled(t *testing.T) {
	cancelled := unit(unitA, flow.UnitEnded, userPause(false), func(u *core.UnitView) { u.Ledger.Status = port.StatusCancelled })
	writePlan, question := entry(1, flow.OriginWritePlan, 1, unitA), entry(2, flow.OriginQuestion, 2, unitA)
	s := taskSnap(flow.TaskVerifying, []coretest.TaskEdit{withQueue(writePlan, question)}, cancelled)
	n, ok, err := rules(t, true).NextStep(s, taskObj)
	if err != nil || !ok || n.Action == nil {
		t.Fatalf("step %+v, %v, %v, want the entry handed", n, ok, err)
	}
	if b := decoded(t, n); b.Origin != flow.OriginQuestion || !slices.Contains(b.Carried, core.CarriedItem{Kind: core.CarriedQueueEntry, No: 2}) {
		t.Errorf("brief %+v, want entry 2 handed", b)
	}
	if got := withdrawn(n.Flow); !slices.Equal(got, []int64{1}) {
		t.Errorf("withdrawn %v, want the write-plan entry", got)
	}
}

// TestTaskUnitAwaitingPlan checks the two rows of a unit awaiting its plan.
func TestTaskUnitAwaitingPlan(t *testing.T) {
	obj := core.ObjectRef{Kind: core.ObjectUnit, ID: string(unitA)}
	blocked := func(value port.ConstraintValue) coretest.UnitEdit {
		return func(u *core.UnitView) {
			u.Ledger.Dependencies = []port.DependencyValue{{
				Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Waiting: unitA, Counterpart: unitB, Until: port.UntilSubmitted, Blocks: port.BlocksPlan},
				Value:      value,
			}}
		}
	}
	snap := func(q []core.QueueEntry, edits ...coretest.UnitEdit) *core.Snapshot {
		return taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(q...)}, unit(unitA, flow.UnitAwaitingPlan, edits...))
	}
	n, ok, err := rules(t, true).NextStep(snap(nil, blocked(port.ConstraintValueNotMet)), obj)
	if err != nil || !ok || n.Wait != task.WaitPlanDependency || len(n.Queue) != 0 {
		t.Errorf("unmet dependency: %+v %v %v", n, ok, err)
	}
	n, ok, _ = rules(t, true).NextStep(snap(nil, blocked(port.ConstraintValueMet)), obj)
	if !ok || len(n.Queue) != 1 || n.Queue[0].Entry.Origin != flow.OriginWritePlan || n.Queue[0].Entry.Units[0] != unitA || !n.Queue[0].Entry.Since.Equal(at(1000)) {
		t.Errorf("queued: %+v", n)
	}
	queued := entry(4, flow.OriginWritePlan, 1, unitA)
	queued.Taken = archRun
	if n, _, _ = rules(t, true).NextStep(snap([]core.QueueEntry{queued}), obj); len(n.Queue) != 0 || n.Wait != task.WaitPlanQueued {
		t.Errorf("already handled: %+v", n)
	}
	if err := n.Validate(); err != nil {
		t.Errorf("Validate: %v", err)
	}
}

func stallWrites(ws []core.FlowWrite) []core.StallWrite {
	var out []core.StallWrite
	for _, w := range ws {
		if sw, ok := w.(core.StallWrite); ok {
			out = append(out, sw)
		}
	}
	return out
}

// TestTaskNextStallsAtLimit checks each row that resumes the architect: when
// the session's runs without a valid result, counted with the runs marked as
// not concluding, have reached the limit and no no-valid-result stall about
// the task is open, the step records that stall about the session's latest
// run and waits instead of resuming; below the limit and with no limit set it
// resumes; with the stall open it records no second one (design-flow "启动、
// 恢复和结束会话", "交给 architect 的事和它的结论").
func TestTaskNextStallsAtLimit(t *testing.T) {
	handed := entry(7, flow.OriginQuestion, 1, unitA)
	handed.Taken = archRun
	question := func(tv *core.TaskView) {
		tv.Deliveries = []core.Delivery{{Kind: core.DeliveryQuestion, Ref: "q1", Session: architect}}
	}
	rows := []struct {
		name  string
		state flow.TaskState
		edits []coretest.TaskEdit
		ended bool
	}{
		{"row 3", flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(handed)}, false},
		{"row 4", flow.TaskDecomposing, nil, false},
		{"row 9", flow.TaskVerifying, nil, false},
		{"row 10", flow.TaskEnded, []coretest.TaskEdit{question}, true},
	}
	open := coretest.WithStall(core.StallView{Kind: flow.StallNoValidResult, Object: taskObj, Run: otherRun, Session: architect})
	cases := []struct {
		name           string
		limit, invalid int
		opts           []coretest.Option
		stalls         bool
	}{
		{"at the limit", 2, 2, nil, true},
		{"below the limit", 2, 1, nil, false},
		{"no limit", 0, 3, nil, false},
		{"stall open", 2, 2, []coretest.Option{open}, false},
	}
	for _, row := range rows {
		for _, tc := range cases {
			t.Run(row.name+"/"+tc.name, func(t *testing.T) {
				opts := append([]coretest.Option{
					limits(0, tc.limit),
					coretest.WithSession(architect, port.SessionKindArchitect, taskObj, func(v *core.SessionView) { v.InvalidRuns, v.Ended = tc.invalid, row.ended }),
					coretest.WithSessionRun(architect, archRun, func(r *core.RunView) { r.Ended = true }),
				}, tc.opts...)
				n, ok, err := rules(t, true).NextStep(taskSnap(row.state, row.edits, opts...), taskObj)
				if err != nil || !ok {
					t.Fatalf("NextStep: %+v %v %v", n, ok, err)
				}
				got := stallWrites(n.Flow)
				if !tc.stalls {
					if len(got) != 0 {
						t.Errorf("stalls %+v, want none", got)
					}
					if tc.opts == nil && n.Action == nil {
						t.Errorf("wait %q, want the resume", n.Wait)
					}
					return
				}
				if n.Action != nil || n.Wait != task.WaitArchitectAtLimit {
					t.Errorf("action %v, wait %q, want the wait at the limit", n.Action, n.Wait)
				}
				if len(got) != 1 || got[0].Kind != flow.StallNoValidResult || got[0].Object != taskObj || got[0].Run != archRun || got[0].Cleared {
					t.Errorf("stalls %+v, want one no-valid-result about the latest run", got)
				}
			})
		}
	}
}
