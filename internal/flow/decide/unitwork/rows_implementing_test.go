package unitwork_test

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	inSubmitOrReport core.TableInput = "可以送审或报告"
	inCheckResult    core.TableInput = "送审核对的结果"
	inStuck          core.TableInput = "做不下去"
	inBranchGone     core.TableInput = "工作分支不在了"
	inNeverMet       core.TableInput = "依赖或等待不会满足"
	inQuota          core.TableInput = "名额或策略参数变化"
)

// implementing adds unitA in 实施中 with its plan handed over.
func implementing(edits ...coretest.UnitEdit) coretest.Option {
	return coretest.WithUnit(unitA, flow.UnitImplementing, append([]coretest.UnitEdit{coretest.OfTask(task)}, edits...)...)
}

func items(ks ...flow.EngineerItemKind) coretest.UnitEdit {
	return func(u *core.UnitView) {
		for _, k := range ks {
			u.Flow.ForEngineer = append(u.Flow.ForEngineer, core.EngineerItem{Kind: k, Since: now.Add(-time.Minute)})
		}
	}
}

func engine(edit func(*core.EngineRecord)) coretest.UnitEdit {
	return func(u *core.UnitView) { edit(&u.Flow.Engine) }
}

func lookAt(d time.Duration) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Flow.NextLook = at(d) }
}

func heldFor(p port.PendingValue) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Ledger.Pendings = append(u.Ledger.Pendings, p)
		u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{
			ID: "hold-pending", Item: unitA, Reason: string(flow.HoldAwaitingPending), Awaiting: port.HoldAwaiting{Pending: p.ID}, PlacedAt: now.Add(-time.Hour),
		})
	}
}

func withTrain(t core.TrainRecord) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Flow.Train = &t }
}

var engineerSession = coretest.WithSession("engineer", port.SessionKindEngineer, unitRef(unitA))

func question(answered bool) coretest.UnitEdit {
	return func(u *core.UnitView) {
		u.Flow.Deliveries = append(u.Flow.Deliveries, core.Delivery{Kind: core.DeliveryQuestion, Ref: "q1", Session: "engineer", Delivered: true})
		if answered {
			u.Flow.Deliveries = append(u.Flow.Deliveries, core.Delivery{Kind: core.DeliveryAnswer, Ref: "q1", Session: "engineer", Delivered: true})
		}
	}
}

func flowWrites[T core.FlowWrite](writes []core.FlowWrite) []T {
	var out []T
	for _, w := range writes {
		if v, ok := w.(T); ok {
			out = append(out, v)
		}
	}
	return out
}

func carriedKinds(b core.SessionBrief) []flow.EngineerItemKind {
	var out []flow.EngineerItemKind
	for _, c := range b.Carried {
		out = append(out, c.Engineer)
	}
	return out
}

func TestNextImplementing(t *testing.T) {
	yielded := core.TrainRecord{Unboard: core.UnboardYielded, Worktree: core.WorktreeWithEngine}
	tests := []struct {
		name    string
		allow   bool
		opts    []coretest.Option
		wait    core.WaitReason
		carried []flow.EngineerItemKind
		version int
		none    bool
	}{
		{
			name: "unboard not yielded yet", allow: true, wait: "unboard-yield",
			opts: []coretest.Option{implementing(items(flow.EngineerItemWorkUnfinished), withTrain(core.TrainRecord{Unboard: core.UnboardEffective, Worktree: core.WorktreeWithTrain}))},
		},
		{
			name: "worktree still with train", allow: true, wait: "unboard-yield",
			opts: []coretest.Option{implementing(engine(func(e *core.EngineRecord) { e.HandedPlanVersion = 0 }), withTrain(core.TrainRecord{Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain}))},
		},
		{
			name: "unboard yielded", allow: true, version: 1, carried: []flow.EngineerItemKind{flow.EngineerItemWorkUnfinished},
			opts: []coretest.Option{engineerSession, implementing(items(flow.EngineerItemWorkUnfinished), withTrain(yielded))},
		},
		{
			name: "new plan not handed", allow: true, version: 1,
			opts: []coretest.Option{engineerSession, implementing(engine(func(e *core.EngineRecord) { e.HandedPlanVersion = 0 }))},
		},
		{
			name: "new plan comes before the items", allow: true, version: 1, carried: []flow.EngineerItemKind{flow.EngineerItemCheckFailure},
			opts: []coretest.Option{engineerSession, implementing(items(flow.EngineerItemCheckFailure), engine(func(e *core.EngineRecord) { e.HandedPlanVersion = 0 }))},
		},
		{
			name: "items to hand", allow: true, version: 1, carried: []flow.EngineerItemKind{flow.EngineerItemWorkUnfinished, flow.EngineerItemAnswers},
			opts: []coretest.Option{engineerSession, implementing(items(flow.EngineerItemWorkUnfinished, flow.EngineerItemAnswers), question(true))},
		},
		{
			name: "engineer running", allow: true, none: true,
			opts: []coretest.Option{engineerSession, implementing(items(flow.EngineerItemWorkUnfinished), coretest.WithRun(flow.RunRunning))},
		},
		{
			name: "precondition refuses", allow: false, none: true,
			opts: []coretest.Option{engineerSession, implementing(items(flow.EngineerItemWorkUnfinished))},
		},
		{
			name: "waiting for answers", allow: true, wait: "awaiting-answers",
			opts: []coretest.Option{engineerSession, implementing(question(false))},
		},
		{
			name: "held for a pending item", allow: false, wait: "awaiting-answers",
			opts: []coretest.Option{engineerSession, implementing(heldFor(port.PendingValue{ID: "p1"}), lookAt(-time.Minute))},
		},
		{
			name: "held for an answered pending item", allow: false, none: true,
			opts: []coretest.Option{engineerSession, implementing(heldFor(port.PendingValue{ID: "p1", Answered: true}))},
		},
		{
			name: "look not reached", allow: true, wait: "awaiting-look",
			opts: []coretest.Option{engineerSession, implementing(lookAt(time.Hour))},
		},
		{
			name: "look reached", allow: true, none: true,
			opts: []coretest.Option{engineerSession, implementing(lookAt(-time.Minute))},
		},
		{name: "nothing to do", allow: true, none: true, opts: []coretest.Option{engineerSession, implementing()}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, ok := nextOf(t, tt.allow, branchSnap(tt.opts...), unitA)
			switch {
			case tt.none:
				if ok && (n.Action != nil || n.Wait != "") {
					t.Fatalf("next = %+v, want none", n)
				}
			case tt.wait != "":
				if !ok || n.Action != nil || n.Wait != tt.wait {
					t.Fatalf("next = %+v, %v; want wait %s", n, ok, tt.wait)
				}
			default:
				if !ok || n.Action == nil || n.Action.Kind != core.ActionStartEngineer {
					t.Fatalf("next = %+v, %v; want a resume", n, ok)
				}
				b := decodeBrief(t, n.Action)
				if b.Purpose != core.PurposeEngineerImplement || b.Session != "engineer" || b.PlanVersion != tt.version {
					t.Errorf("brief %+v, want a resume of the engineer session with plan version %d", b, tt.version)
				}
				if !slices.Equal(carriedKinds(b), tt.carried) {
					t.Errorf("carried %v, want %v", carriedKinds(b), tt.carried)
				}
				if want := branchSnap(tt.opts...).NextAdvanceKey(core.ActionStartEngineer, unitRef(unitA)); n.Action.Key != want {
					t.Errorf("key %q, want %q", n.Action.Key, want)
				}
			}
		})
	}
}

func TestResumeKeepsLook(t *testing.T) {
	for name, edits := range map[string][]coretest.UnitEdit{
		"new plan":         {engine(func(e *core.EngineRecord) { e.HandedPlanVersion = 0 })},
		"the user's words": {items(flow.EngineerItemUserMessage)},
	} {
		t.Run(name, func(t *testing.T) {
			s := branchSnap(engineerSession, implementing(append(edits, lookAt(time.Hour))...))
			n, _ := nextOf(t, true, s, unitA)
			if n.Action == nil || n.Action.Kind != core.ActionStartEngineer {
				t.Fatalf("next = %+v, want a resume", n)
			}
			if got := flowWrites[core.TimerWrite](n.Flow); len(got) != 0 {
				t.Errorf("timer writes %+v, want the look's timer kept until a resumed run begins", got)
			}
		})
	}
}

func TestNewPlanDropsPendingReturn(t *testing.T) {
	pending := engine(func(e *core.EngineRecord) {
		e.HandedPlanVersion = 0
		e.PendingReturn = &core.PendingReturn{Kind: kinds.KindEngineerSubmit, Run: "run-1", At: now.Add(-time.Minute)}
		e.CheckFailures = []core.CheckFailure{{At: now.Add(-time.Hour), Reason: "old"}}
	})
	n, _ := nextOf(t, true, branchSnap(engineerSession, implementing(pending)), unitA)
	if n.Action == nil || n.Action.Kind != core.ActionStartEngineer {
		t.Fatalf("next = %+v, want a resume, not a check", n)
	}
	writes := flowWrites[core.EngineRecordWrite](n.Flow)
	if len(writes) != 1 || writes[0].Record.PendingReturn != nil || writes[0].Unit != unitA {
		t.Fatalf("engine record writes %+v, want one without the pending return", writes)
	}
	if len(writes[0].Record.CheckFailures) != 1 {
		t.Errorf("check failures %+v changed", writes[0].Record.CheckFailures)
	}
	n, _ = nextOf(t, true, branchSnap(engineerSession, implementing(engine(func(e *core.EngineRecord) { e.HandedPlanVersion = 0 }))), unitA)
	if got := flowWrites[core.EngineRecordWrite](n.Flow); len(got) != 0 {
		t.Errorf("without a pending return, engine record writes %+v", got)
	}
}

func TestResumeCarriesRetakenStart(t *testing.T) {
	met := port.ConstraintValueMet
	moved := items(flow.EngineerItemMoveToNewStart)
	ready := coretest.WithWorktree(readyWorktree(tipC))
	dep := func(value port.ConstraintValue) coretest.UnitEdit { return dependOn(unitB, port.UntilSubmitted, value) }
	source := counterpart(unitB, submitted("s1", tipA, -time.Hour))
	t.Run("the start to take", func(t *testing.T) {
		n, _ := nextOf(t, true, branchSnap(engineerSession, source, implementing(moved, ready, dep(met))), unitA)
		want := &core.BranchStart{Commit: tipA, Source: unitB, Included: []ids.ItemID{unitB}}
		if n.Action == nil || !reflect.DeepEqual(n.Start, want) {
			t.Fatalf("next = %+v, want a resume with start %+v", n, want)
		}
		b := decodeBrief(t, n.Action)
		if !reflect.DeepEqual(b.Start, want) || !b.Worktree || !slices.Equal(carriedKinds(b), []flow.EngineerItemKind{flow.EngineerItemMoveToNewStart}) {
			t.Errorf("brief %+v", b)
		}
	})
	removed := core.EngineerItemWrite{Unit: unitA, Item: core.EngineerItem{Kind: flow.EngineerItemMoveToNewStart, Since: now.Add(-time.Minute)}, Removed: true}
	t.Run("a lone item and no start to take", func(t *testing.T) {
		n, ok := nextOf(t, true, branchSnap(engineerSession, source, implementing(moved, ready, dep(port.ConstraintValueNotMet))), unitA)
		if !ok || n.Action != nil || n.Wait != "no-start-to-take" {
			t.Fatalf("next = %+v, %v; want a wait that takes the item out", n, ok)
		}
		if got := flowWrites[core.EngineerItemWrite](n.Flow); !reflect.DeepEqual(got, []core.EngineerItemWrite{removed}) {
			t.Errorf("item writes %+v, want %+v", got, removed)
		}
	})
	t.Run("other items and no start to take", func(t *testing.T) {
		n, _ := nextOf(t, true, branchSnap(engineerSession, source, implementing(items(flow.EngineerItemMoveToNewStart, flow.EngineerItemCheckFailure), ready, dep(port.ConstraintValueNotMet))), unitA)
		if n.Action == nil {
			t.Fatalf("next = %+v, want a resume", n)
		}
		b := decodeBrief(t, n.Action)
		if b.Start != nil || !slices.Equal(carriedKinds(b), []flow.EngineerItemKind{flow.EngineerItemCheckFailure}) {
			t.Errorf("brief %+v, want the other item and no start", b)
		}
		if got := flowWrites[core.EngineerItemWrite](n.Flow); !reflect.DeepEqual(got, []core.EngineerItemWrite{removed}) {
			t.Errorf("item writes %+v, want %+v", got, removed)
		}
	})
}

func stuckRun(reason string) core.Input {
	return coretest.Run(project, now, "run-1", "engineer", "", &kinds.EngineerBlocked{Envelope: kinds.Envelope{Kind: kinds.KindEngineerBlocked}, Reason: reason})
}

func placed(p core.Plan) []port.PlaceHold {
	var out []port.PlaceHold
	for _, w := range p.Ledger {
		if h, ok := w.(port.PlaceHold); ok {
			out = append(out, h)
		}
	}
	return out
}

func originsOf(p core.Plan) []flow.QueueOrigin {
	var out []flow.QueueOrigin
	for _, q := range queueWrites(p) {
		out = append(out, q.Entry.Origin)
	}
	return out
}

func TestEngineerStuckRow(t *testing.T) {
	stuckHold := func(released bool, placedAt time.Duration) coretest.UnitEdit {
		return func(u *core.UnitView) {
			h := port.Hold{ID: port.HoldID("h" + u.Ledger.Title), Item: u.Ledger.ID, Reason: string(flow.HoldAwaitingArchitect), Detail: "engineer-stuck", PlacedAt: now.Add(placedAt)}
			if released {
				h.ReleasedAt = at(placedAt + time.Minute)
			}
			u.Ledger.Holds = append(u.Ledger.Holds, h)
		}
	}
	limit := func(n int) coretest.Option {
		return coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.Loops.EngineerStuck = n })
	}
	t.Run("a hold and an entry for the architect", func(t *testing.T) {
		p := registerOf(t, branchSnap(limit(3), implementing()), stuckRun("no way"), inStuck, unitA)
		holds := placed(p)
		if len(holds) != 1 || holds[0].Item != unitA || holds[0].Reason != string(flow.HoldAwaitingArchitect) || holds[0].Detail != "engineer-stuck" {
			t.Fatalf("holds %+v", holds)
		}
		qs := queueWrites(p)
		if len(qs) != 1 || qs[0].Task != task || qs[0].Entry.Origin != flow.OriginEngineerStuck || !slices.Equal(qs[0].Entry.Units, []ids.ItemID{unitA}) {
			t.Errorf("queue writes %+v", qs)
		}
		if len(flowWrites[core.StallWrite](p.Flow)) != 2 {
			t.Errorf("run stalls not cleared: %+v", p.Flow)
		}
	})
	t.Run("the round that reaches the limit", func(t *testing.T) {
		s := branchSnap(limit(2), implementing(titled("1"), stuckHold(true, -time.Hour)))
		p := registerOf(t, s, stuckRun("again"), inStuck, unitA)
		holds := placed(p)
		if len(holds) != 1 || holds[0].Reason != string(flow.HoldIterationLimit) || holds[0].Detail != core.LoopEngineerStuck.String() {
			t.Fatalf("holds %+v, want the iteration-limit hold only", holds)
		}
		if got := originsOf(p); !slices.Equal(got, []flow.QueueOrigin{flow.OriginIterationLimit}) {
			t.Errorf("origins %v, want one iteration-limit entry", got)
		}
	})
	t.Run("rounds before the last release do not count", func(t *testing.T) {
		limitHold := func(u *core.UnitView) {
			u.Ledger.Holds = append(u.Ledger.Holds, port.Hold{ID: "lim", Item: unitA, Reason: string(flow.HoldIterationLimit), PlacedAt: now.Add(-3 * time.Hour), ReleasedAt: at(-2 * time.Hour)})
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"lim": {Loop: core.LoopEngineerStuck}}
		}
		s := branchSnap(limit(2), implementing(titled("1"), stuckHold(true, -4*time.Hour), limitHold))
		p := registerOf(t, s, stuckRun("again"), inStuck, unitA)
		if got := placed(p); len(got) != 1 || got[0].Reason != string(flow.HoldAwaitingArchitect) {
			t.Errorf("holds %+v, want the ordinary hold", got)
		}
	})
	t.Run("a hold already placed", func(t *testing.T) {
		p := registerOf(t, branchSnap(limit(3), implementing(titled("1"), stuckHold(false, -time.Minute))), stuckRun("again"), inStuck, unitA)
		if got := placed(p); len(got) != 0 {
			t.Errorf("holds %+v, want none", got)
		}
	})
	t.Run("another result", func(t *testing.T) {
		in := coretest.Run(project, now, "run-1", "engineer", "", &kinds.EngineerWait{Envelope: kinds.Envelope{Kind: kinds.KindEngineerWait}})
		p := registerOf(t, branchSnap(implementing()), in, inStuck, unitA)
		if len(placed(p)) != 0 || len(queueWrites(p)) != 0 {
			t.Errorf("plan %+v, want no hold and no entry", p)
		}
	})
}

func TestEngineerStuckImpossible(t *testing.T) {
	for _, state := range []flow.UnitState{flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain} {
		s := branchSnap(coretest.WithUnit(unitA, state, coretest.OfTask(task)))
		p := registerOf(t, s, stuckRun("no way"), inStuck, unitA)
		if p.Verdict != core.VerdictStall || p.Row != "design-flow#不会出现的输入|做不下去" {
			t.Errorf("%s: plan %+v, want a stall of the impossible row", state, p)
		}
	}
}

func TestNeverMetRow(t *testing.T) {
	never := func(dv port.DependencyValue) core.Input {
		return constraintChange(port.LedgerChangeConstraintNeverMet, unitA, dv.Dependency)
	}
	startDep := constraint(port.ConstraintKindDependency, port.BlocksStart, project, port.ConstraintValueNeverMet)
	boardDep := constraint(port.ConstraintKindDependency, port.BlocksBoard, project, port.ConstraintValueNeverMet)
	wait := constraint(port.ConstraintKindWait, "", project, port.ConstraintValueNeverMet)
	mailbox := func(p core.Plan) []core.MailboxWrite { return flowWrites[core.MailboxWrite](p.Flow) }
	t.Run("step not passed", func(t *testing.T) {
		s := branchSnap(coretest.WithUnit(unitA, flow.UnitAwaitingStart, coretest.OfTask(task), withConstraints(startDep)))
		p := registerOf(t, s, never(startDep), inNeverMet, unitA)
		qs := queueWrites(p)
		if len(qs) != 1 || qs[0].Entry.Origin != flow.OriginNeverMet || qs[0].Entry.Dependency == nil || *qs[0].Entry.Dependency != startDep.Dependency {
			t.Fatalf("queue writes %+v", qs)
		}
		if len(mailbox(p)) != 0 {
			t.Errorf("mailbox writes %+v", mailbox(p))
		}
	})
	t.Run("a wait of a unit awaiting its start", func(t *testing.T) {
		p := registerOf(t, branchSnap(coretest.WithUnit(unitA, flow.UnitAwaitingStart, coretest.OfTask(task), withConstraints(wait))), never(wait), inNeverMet, unitA)
		if got := originsOf(p); !slices.Equal(got, []flow.QueueOrigin{flow.OriginNeverMet}) {
			t.Errorf("origins %v", got)
		}
	})
	t.Run("step passed goes to the mailbox", func(t *testing.T) {
		p := registerOf(t, branchSnap(implementing(withConstraints(startDep))), never(startDep), inNeverMet, unitA)
		m := mailbox(p)
		if len(queueWrites(p)) != 0 || len(m) != 1 || m[0].Task != task || m[0].Entry.Kind != flow.MailboxNeverMet || !slices.Equal(m[0].Entry.Units, []ids.ItemID{unitA}) {
			t.Fatalf("plan %+v", p)
		}
	})
	t.Run("branch cut from the counterpart", func(t *testing.T) {
		w := readyWorktree(tipA)
		w.StartUnit = unitX
		p := registerOf(t, branchSnap(implementing(withConstraints(startDep), withWorktree(w))), never(startDep), inNeverMet, unitA)
		if got := originsOf(p); !slices.Equal(got, []flow.QueueOrigin{flow.OriginNeverMet}) {
			t.Errorf("origins %v, want a queue entry", got)
		}
	})
	t.Run("a wait of a started unit goes to the mailbox", func(t *testing.T) {
		p := registerOf(t, branchSnap(implementing(withConstraints(wait))), never(wait), inNeverMet, unitA)
		if len(mailbox(p)) != 1 {
			t.Errorf("plan %+v, want a mailbox entry", p)
		}
	})
	t.Run("a dependency limiting boarding is not passed before landing", func(t *testing.T) {
		p := registerOf(t, branchSnap(implementing(withConstraints(boardDep))), never(boardDep), inNeverMet, unitA)
		if got := originsOf(p); !slices.Equal(got, []flow.QueueOrigin{flow.OriginNeverMet}) {
			t.Errorf("origins %v", got)
		}
	})
	t.Run("already queued", func(t *testing.T) {
		p := registerOf(t, branchSnap(queued(flow.OriginNeverMet, &startDep.Dependency), coretest.WithUnit(unitA, flow.UnitAwaitingStart, coretest.OfTask(task), withConstraints(startDep))), never(startDep), inNeverMet, unitA)
		if len(queueWrites(p)) != 0 {
			t.Errorf("queue writes %+v", queueWrites(p))
		}
	})
	t.Run("every unended state", func(t *testing.T) {
		for _, state := range []flow.UnitState{flow.UnitAwaitingPlan, flow.UnitPlanPending, flow.UnitAwaitingStart, flow.UnitImplementing, flow.UnitInReview, flow.UnitApproved, flow.UnitOnTrain, flow.UnitHandlingTrainReport} {
			s := branchSnap(coretest.WithUnit(unitA, state, coretest.OfTask(task), withConstraints(startDep)))
			if p := registerOf(t, s, never(startDep), inNeverMet, unitA); p.Verdict != core.VerdictApply || p.Row != "design-flow#各状态通用的规定|依赖或等待不会满足" {
				t.Errorf("%s: plan %+v", state, p)
			}
		}
	})
}

func TestLateRow(t *testing.T) {
	ended := branchSnap(coretest.WithUnit(unitA, flow.UnitEnded, coretest.OfTask(task)))
	row := "design-flow#迟到或重复的输入|依赖或等待变为满足、依赖或等待不再满足、依赖或等待不会满足、定义冲突的对方结束、名额或策略参数变化"
	dep := constraint(port.ConstraintKindDependency, port.BlocksStart, project, port.ConstraintValueMet).Dependency
	for _, c := range []struct {
		input core.TableInput
		in    core.Input
	}{
		{inMet, constraintChange(port.LedgerChangeConstraintMet, unitA, dep)},
		{inUnmetInput, constraintChange(port.LedgerChangeConstraintUnmet, unitA, dep)},
		{inNeverMet, constraintChange(port.LedgerChangeConstraintNeverMet, unitA, dep)},
		{"定义冲突的对方结束", constraintChange(port.LedgerChangeConstraintMet, unitA, dep)},
		{inQuota, constraintChange(port.LedgerChangeConstraintMet, unitA, dep)},
	} {
		if p := registerOf(t, ended, c.in, c.input, unitA); p.Verdict != core.VerdictDiscard || p.Row != row {
			t.Errorf("%s: plan %+v, want a discard of the late row", c.input, p)
		}
	}
}
