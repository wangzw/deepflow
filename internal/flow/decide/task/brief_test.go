package task_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestTaskBriefRoundTrip checks the brief of a take: its carried items, its
// reason after a run that stopped or that gave no conclusion, and that the
// action decodes and validates.
func TestTaskBriefRoundTrip(t *testing.T) {
	mail := core.MailboxEntry{Kind: flow.MailboxLanded, Since: at(3)}
	withMail := func(tv *core.TaskView) {
		tv.Mailbox = []core.MailboxEntry{mail}
		tv.Deliveries = []core.Delivery{
			{Kind: core.DeliveryAnswer, Ref: "a1"},
			{Kind: core.DeliveryAnswer, Ref: "a2", Held: true},
			{Kind: core.DeliveryAnswer, Ref: "a3", Delivered: true},
		}
	}
	e := entry(9, flow.OriginEngineerStuck, 1, unitA)
	e.Ref = "ref-1"
	s := taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(e), withMail}, withSession())
	n, _, err := rules(t, true).NextStep(s, taskObj)
	if err != nil {
		t.Fatal(err)
	}
	b := decoded(t, n)
	want := []core.CarriedItem{
		{Kind: core.CarriedQueueEntry, No: 9},
		{Kind: core.CarriedMailboxEntry, Mailbox: flow.MailboxLanded, Since: at(3)},
		{Kind: core.CarriedDelivery, Delivery: core.DeliveryAnswer, Ref: "a1"},
	}
	if len(b.Carried) != len(want) || b.Carried[0] != want[0] || b.Carried[1] != want[1] || b.Carried[2] != want[2] {
		t.Errorf("carried %+v, want %+v", b.Carried, want)
	}
	if b.Ref != "ref-1" || b.Reason != "" || b.Session != architect || b.Matter != "engineer-stuck" {
		t.Errorf("brief %+v", b)
	}
	if n.Action.For != "engineer-stuck/9" {
		t.Errorf("For %q", n.Action.For)
	}

	reason := func(kind port.OutcomeKind) string {
		taken := e
		taken.Taken = archRun
		s := taskSnap(flow.TaskAwaitingUnits, []coretest.TaskEdit{withQueue(taken)}, withSession(),
			coretest.WithSessionRun(architect, archRun, func(r *core.RunView) { r.Ended = true; r.Outcome = &port.Outcome{Kind: kind} }))
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		return decoded(t, n).Reason
	}
	if got := reason(port.OutcomeStopped); got != "previous-run-stopped" {
		t.Errorf("after a stop: %q", got)
	}
	if got := reason(port.OutcomeValidResult); got != "conclusion-missing" {
		t.Errorf("after a result: %q", got)
	}
}

// TestTaskActionKeys checks that the key of a start follows the task's
// sequence of advancing actions: a start that is due again after one was
// recorded gets a fresh key, with no change of the clock.
func TestTaskActionKeys(t *testing.T) {
	key := func(advanced int) string {
		s := taskSnap(flow.TaskDecomposing, []coretest.TaskEdit{func(tv *core.TaskView) { tv.Advanced = advanced }})
		n, _, _ := rules(t, true).NextStep(s, taskObj)
		if n.Action == nil {
			t.Fatal("no action")
		}
		if want := s.NextAdvanceKey(core.ActionStartArchitect, taskObj); n.Action.Key != want || want == "" {
			t.Fatalf("key %q, want %q", n.Action.Key, want)
		}
		return string(n.Action.Key)
	}
	if a, b := key(0), key(1); a == b || key(1) != b {
		t.Errorf("keys %q and %q: must differ with the sequence and repeat with it", a, b)
	}
}
