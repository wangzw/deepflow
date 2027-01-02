package loops_test

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000f01"
	unit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000f02"
	task    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000f03"
)

var now = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)

func at(d time.Duration) *time.Time { t := now.Add(d); return &t }

func hold(id string, reason flow.HoldReason, released *time.Time) port.Hold {
	return port.Hold{ID: port.HoldID(id), Reason: string(reason), PlacedAt: now.Add(-time.Hour), ReleasedAt: released}
}

// unitWith returns a snapshot with an implementing unit of task holding the
// ledger holds, and the marks of some of them.
func unitWith(holds []port.Hold, marks map[port.HoldID]core.HoldMark, opts ...coretest.Option) *core.Snapshot {
	edit := func(u *core.UnitView) {
		u.Ledger.Holds = holds
		u.Flow.Engine.Holds = marks
	}
	return coretest.NewSnapshot(project, now, append(opts,
		coretest.WithTask(task, flow.TaskAwaitingUnits),
		coretest.WithUnit(unit, flow.UnitImplementing, coretest.OfTask(task), edit),
	)...)
}

func taskWith(holds ...port.Hold) *core.Snapshot {
	return coretest.NewSnapshot(project, now, coretest.WithTask(task, flow.TaskAwaitingUnits,
		func(t *core.TaskView) { t.Ledger.Holds = holds }))
}

// TestSince checks that a unit counts from the release of its latest
// released iteration-limit hold marked with the loop, and a task from the
// latest released one of any loop.
func TestSince(t *testing.T) {
	marks := map[port.HoldID]core.HoldMark{
		"a": {Loop: core.LoopReviewReturns},
		"b": {Loop: core.LoopReviewReturns},
		"c": {Loop: core.LoopEngineerStuck},
		"d": {Loop: core.LoopReviewReturns},
		"e": {Loop: core.LoopReviewReturns},
	}
	limit := flow.HoldIterationLimit
	for _, tc := range []struct {
		name string
		s    *core.Snapshot
		item ids.ItemID
		loop core.LoopKind
		want time.Time
	}{
		{"unit without holds", unitWith(nil, nil), unit, core.LoopReviewReturns, time.Time{}},
		{"latest of the loop", unitWith([]port.Hold{
			hold("a", limit, at(-30*time.Minute)), hold("b", limit, at(-10*time.Minute)), hold("c", limit, at(-time.Minute)),
		}, marks), unit, core.LoopReviewReturns, now.Add(-10 * time.Minute)},
		{"other loop", unitWith([]port.Hold{
			hold("a", limit, at(-30*time.Minute)), hold("c", limit, at(-time.Minute)),
		}, marks), unit, core.LoopEngineerStuck, now.Add(-time.Minute)},
		{"loop never reached", unitWith([]port.Hold{hold("a", limit, at(-time.Minute))}, marks), unit, core.LoopEngineerStuck, time.Time{}},
		{"unreleased", unitWith([]port.Hold{hold("a", limit, at(-30*time.Minute)), hold("b", limit, nil)}, marks), unit, core.LoopReviewReturns, now.Add(-30 * time.Minute)},
		{"other reason with the mark", unitWith([]port.Hold{hold("d", flow.HoldAwaitingArchitect, at(-time.Minute))}, marks), unit, core.LoopReviewReturns, time.Time{}},
		{"hold without a mark", unitWith([]port.Hold{hold("z", limit, at(-time.Minute))}, marks), unit, core.LoopReviewReturns, time.Time{}},
		{"task, any loop", taskWith(hold("a", limit, at(-30*time.Minute)), hold("c", limit, at(-5*time.Minute))), task, core.LoopReviewReturns, now.Add(-5 * time.Minute)},
		{"task, unreleased and other reasons", taskWith(hold("a", limit, nil), hold("b", flow.HoldUserPause, at(-time.Minute))), task, core.LoopPlanRoundTrips, time.Time{}},
		{"unknown item", taskWith(), "0190a0b2-0000-7000-8000-000000000f09", core.LoopReviewReturns, time.Time{}},
	} {
		if got := loops.Since(tc.s, tc.item, tc.loop); !got.Equal(tc.want) {
			t.Errorf("%s: Since = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// TestReachedBefore checks that any iteration-limit hold of the item, of any
// loop, released or not, counts, and nothing else does.
func TestReachedBefore(t *testing.T) {
	limit := flow.HoldIterationLimit
	for _, tc := range []struct {
		name string
		s    *core.Snapshot
		item ids.ItemID
		want bool
	}{
		{"unit, none", unitWith(nil, nil), unit, false},
		{"unit, other reasons", unitWith([]port.Hold{hold("a", flow.HoldHalted, at(-time.Minute)), hold("b", flow.HoldAwaitingArchitect, nil)}, nil), unit, false},
		{"unit, released limit", unitWith([]port.Hold{hold("a", limit, at(-time.Minute))}, nil), unit, true},
		{"unit, open limit", unitWith([]port.Hold{hold("a", limit, nil)}, nil), unit, true},
		{"unit, limit of any loop", unitWith([]port.Hold{hold("a", limit, at(-time.Minute))}, map[port.HoldID]core.HoldMark{"a": {Loop: core.LoopActionRetries}}), unit, true},
		{"task, none", taskWith(), task, false},
		{"task, limit", taskWith(hold("a", limit, at(-time.Minute))), task, true},
		{"task, other reason", taskWith(hold("a", flow.HoldUserPause, at(-time.Minute))), task, false},
		{"unknown item", taskWith(hold("a", limit, nil)), "0190a0b2-0000-7000-8000-000000000f09", false},
	} {
		if got := loops.ReachedBefore(tc.s, tc.item); got != tc.want {
			t.Errorf("%s: ReachedBefore = %v, want %v", tc.name, got, tc.want)
		}
	}
}

var by = port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "limit"}

// apply applies the fragment's writes as the line does, with fake results:
// ledger write i gives hold "hold-i" and pending "pending-i", the bound
// ledger writes continue the numbering. It returns the ledger writes applied
// in order and the flow writes, the bound ones in their place.
func apply(t *testing.T, f core.Fragment) (ledger []port.LedgerWrite, flows []core.FlowWrite) {
	t.Helper()
	var results []port.WriteResult
	write := func(w port.LedgerWrite) {
		n := len(results)
		results = append(results, port.WriteResult{Hold: port.HoldID("hold-" + string(rune('0'+n))), Pending: ids.PendingID("pending-" + string(rune('0'+n)))})
		ledger = append(ledger, w)
	}
	next := 0
	for i, w := range f.Ledger {
		write(w)
		for ; next < len(f.Bound) && f.Bound[next].After == i; next++ {
			b := f.Bound[next]
			if b.Ledger != nil {
				w, err := b.Ledger(results)
				if err != nil {
					t.Fatalf("bound ledger write: %v", err)
				}
				write(w)
				continue
			}
			w, err := b.Flow(results)
			if err != nil {
				t.Fatalf("bound flow write: %v", err)
			}
			flows = append(flows, w)
		}
	}
	return ledger, append(flows, f.Flow...)
}

// checkPendingText checks the fields design-ledger "决策和待定事项" requires
// of a pending item: a question and a background, and at least one option,
// the question and each option on one line.
func checkPendingText(t *testing.T, p port.RaisePending) {
	t.Helper()
	if strings.TrimSpace(p.Background) == "" {
		t.Errorf("pending item has no background: %+v", p)
	}
	if len(p.Options) == 0 {
		t.Errorf("pending item has no options: %+v", p)
	}
	for _, s := range append([]string{p.Question}, p.Options...) {
		if strings.TrimSpace(s) == "" || strings.ContainsAny(s, "\r\n") {
			t.Errorf("question or option %q is empty or not one line", s)
		}
	}
}

// sameMark reports whether a and b are equal field by field, a nil and an
// empty Credentials slice counting as equal.
func sameMark(a, b core.HoldMark) bool {
	return a.Report == b.Report && a.ReReview == b.ReReview && a.Loop == b.Loop && slices.Equal(a.Credentials, b.Credentials)
}

// TestOnLimit checks the writes for a unit reaching a limit the first and the
// second time, and for a task.
func TestOnLimit(t *testing.T) {
	limit := flow.HoldIterationLimit
	mark := core.HoldMark{Report: 4}
	t.Run("unit, first time", func(t *testing.T) {
		s := unitWith([]port.Hold{hold("old", flow.HoldAwaitingArchitect, at(-time.Minute))}, map[port.HoldID]core.HoldMark{"old": {Report: 1}})
		f := loops.OnLimit(s, unit, core.LoopReviewReturns, mark, now, by)
		ledger, flows := apply(t, f)
		if len(ledger) != 1 {
			t.Fatalf("%d ledger writes, want the hold only: %v", len(ledger), ledger)
		}
		h, ok := ledger[0].(port.PlaceHold)
		if !ok || h.Item != unit || h.Reason != string(limit) || h.By != by || h.Awaiting != (port.HoldAwaiting{}) {
			t.Errorf("ledger write = %+v, want a PlaceHold of the unit with reason iteration-limit", ledger[0])
		}
		if len(flows) != 2 {
			t.Fatalf("%d flow writes, want the mark and the queue entry: %v", len(flows), flows)
		}
		rec, ok := flows[0].(core.EngineRecordWrite)
		if !ok || rec.Unit != unit || rec.Ended {
			t.Fatalf("first flow write = %+v, want the unit's engine record", flows[0])
		}
		if got := rec.Record.Holds["hold-0"]; !sameMark(got, core.HoldMark{Report: 4, Loop: core.LoopReviewReturns}) {
			t.Errorf("mark of the placed hold = %+v", got)
		}
		if got := rec.Record.Holds["old"]; !sameMark(got, core.HoldMark{Report: 1}) {
			t.Errorf("mark of the earlier hold = %+v, want it kept", got)
		}
		if _, marked := s.Units[unit].Flow.Engine.Holds["hold-0"]; marked {
			t.Error("OnLimit wrote into the snapshot's marks")
		}
		q, ok := flows[1].(core.QueueWrite)
		if !ok || q.Task != task || q.Removed || q.Entry.Origin != flow.OriginIterationLimit ||
			len(q.Entry.Units) != 1 || q.Entry.Units[0] != unit || !q.Entry.Since.Equal(now) || q.Entry.No != 0 {
			t.Errorf("second flow write = %+v, want an iteration-limit entry of the task naming the unit", flows[1])
		}
	})
	t.Run("unit, second time", func(t *testing.T) {
		s := unitWith([]port.Hold{hold("first", limit, at(-time.Minute))}, map[port.HoldID]core.HoldMark{"first": {Loop: core.LoopEngineerStuck}})
		f := loops.OnLimit(s, unit, core.LoopReviewReturns, core.HoldMark{}, now, by)
		ledger, flows := apply(t, f)
		if len(ledger) != 2 {
			t.Fatalf("%d ledger writes, want the pending item and the hold: %v", len(ledger), ledger)
		}
		p, ok := ledger[0].(port.RaisePending)
		if !ok || p.Subject != (port.PendingSubject{Project: project, Item: unit}) || p.By != by || p.Question == "" || !p.Kind.Valid() || !p.Stops.Valid() {
			t.Errorf("first ledger write = %+v, want a pending item about the unit", ledger[0])
		}
		checkPendingText(t, p)
		h, ok := ledger[1].(port.PlaceHold)
		if !ok || h.Item != unit || h.Reason != string(limit) || h.Awaiting.Pending != "pending-0" || h.Awaiting.Change != "" {
			t.Errorf("second ledger write = %+v, want a hold awaiting pending-0", ledger[1])
		}
		if len(flows) != 1 {
			t.Fatalf("%d flow writes, want the mark only: %v", len(flows), flows)
		}
		rec, ok := flows[0].(core.EngineRecordWrite)
		if !ok || !sameMark(rec.Record.Holds["hold-1"], core.HoldMark{Loop: core.LoopReviewReturns}) {
			t.Errorf("flow write = %+v, want the mark on the hold placed second", flows[0])
		}
		if rec.Record.Holds["first"].Loop != core.LoopEngineerStuck {
			t.Errorf("the earlier mark was lost: %+v", rec.Record.Holds)
		}
	})
	t.Run("task, first time", func(t *testing.T) {
		s := taskWith()
		f := loops.OnLimit(s, task, core.LoopPlanRoundTrips, core.HoldMark{}, now, by)
		ledger, flows := apply(t, f)
		h, ok := ledger[0].(port.PlaceHold)
		if len(ledger) != 1 || !ok || h.Item != task || h.Reason != string(limit) {
			t.Fatalf("ledger writes = %v, want the task's hold", ledger)
		}
		q, ok := flows[0].(core.QueueWrite)
		if len(flows) != 1 || !ok || q.Task != task || q.Entry.Origin != flow.OriginIterationLimit || len(q.Entry.Units) != 0 {
			t.Errorf("flow writes = %+v, want one iteration-limit entry of the task, naming no unit", flows)
		}
	})
	t.Run("task, second time", func(t *testing.T) {
		s := taskWith(hold("first", limit, at(-time.Minute)))
		f := loops.OnLimit(s, task, core.LoopPlanRoundTrips, core.HoldMark{}, now, by)
		ledger, flows := apply(t, f)
		p, ok := ledger[0].(port.RaisePending)
		if len(ledger) != 2 || !ok || p.Subject.Item != task {
			t.Fatalf("ledger writes = %v, want a pending item about the task and a hold", ledger)
		}
		checkPendingText(t, p)
		if h, ok := ledger[1].(port.PlaceHold); !ok || h.Item != task || h.Awaiting.Pending != "pending-0" {
			t.Errorf("second ledger write = %+v", ledger[1])
		}
		if len(flows) != 0 {
			t.Errorf("flow writes = %v, want none", flows)
		}
	})
	t.Run("unknown item", func(t *testing.T) {
		f := loops.OnLimit(taskWith(), "0190a0b2-0000-7000-8000-000000000f09", core.LoopReviewReturns, core.HoldMark{}, now, by)
		if len(f.Ledger)+len(f.Bound)+len(f.Flow)+len(f.Actions) != 0 {
			t.Errorf("fragment = %+v, want empty", f)
		}
	})
	t.Run("in a plan", func(t *testing.T) {
		s := unitWith(nil, nil)
		var p core.Plan
		p.Row, p.Verdict = "design-flow#上限和策略参数|limit", core.VerdictApply
		p.Ledger = []port.LedgerWrite{port.ReleaseHold{Hold: "x"}}
		loops.OnLimit(s, unit, core.LoopReviewReturns, core.HoldMark{}, now, by).AppendTo(&p)
		if err := p.Validate(); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		ledger, flows := apply(t, core.Fragment{Ledger: p.Ledger, Bound: p.Bound, Flow: p.Flow})
		if len(ledger) != 2 || len(flows) != 2 {
			t.Fatalf("%d ledger and %d flow writes", len(ledger), len(flows))
		}
		if rec := flows[0].(core.EngineRecordWrite); rec.Record.Holds["hold-1"].Loop != core.LoopReviewReturns {
			t.Errorf("after the plan's own write the mark is on %+v, want hold-1", rec.Record.Holds)
		}
	})
}
