package intake

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ FlowItemControls  = (*fakeFlowItemControls)(nil)
	_ ReconcileControls = (*fakeReconcileControls)(nil)
)

// controlItemCall is one call fakeFlowItemControls received.
type controlItemCall struct {
	// Method is the name of the FlowItemControls method called.
	Method string
	Origin ControlOrigin
	// Args are the arguments after the origin, in order.
	Args []any
}

// fakeFlowItemControls answers each method with replies[method], CancelUnit
// with cancelled, or with errs[method] when that is set, and records every
// call.
type fakeFlowItemControls struct {
	mu        sync.Mutex
	replies   map[string]ControlReply
	cancelled ControlCancelReply
	errs      map[string]error
	calls     []controlItemCall
}

func (f *fakeFlowItemControls) answer(method string, o ControlOrigin, args ...any) (ControlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, controlItemCall{Method: method, Origin: o, Args: args})
	if err := f.errs[method]; err != nil {
		return ControlReply{}, err
	}
	return f.replies[method], nil
}

func (f *fakeFlowItemControls) HoldItem(_ context.Context, o ControlOrigin, item ids.ItemID) (ControlReply, error) {
	return f.answer("HoldItem", o, item)
}

func (f *fakeFlowItemControls) ReleaseHold(_ context.Context, o ControlOrigin, item ids.ItemID) (ControlReply, error) {
	return f.answer("ReleaseHold", o, item)
}

func (f *fakeFlowItemControls) PauseProject(_ context.Context, o ControlOrigin, project ids.ProjectID) (ControlReply, error) {
	return f.answer("PauseProject", o, project)
}

func (f *fakeFlowItemControls) ResumeProject(_ context.Context, o ControlOrigin, project ids.ProjectID) (ControlReply, error) {
	return f.answer("ResumeProject", o, project)
}

func (f *fakeFlowItemControls) HaltUnit(_ context.Context, o ControlOrigin, unit ids.ItemID) (ControlReply, error) {
	return f.answer("HaltUnit", o, unit)
}

func (f *fakeFlowItemControls) AlightUnit(_ context.Context, o ControlOrigin, unit ids.ItemID) (ControlReply, error) {
	return f.answer("AlightUnit", o, unit)
}

func (f *fakeFlowItemControls) SetPriority(_ context.Context, o ControlOrigin, unit ids.ItemID, priority string) (ControlReply, error) {
	return f.answer("SetPriority", o, unit, priority)
}

func (f *fakeFlowItemControls) ChangeDependency(_ context.Context, o ControlOrigin, c ControlDependencyChange) (ControlReply, error) {
	return f.answer("ChangeDependency", o, c)
}

func (f *fakeFlowItemControls) CancelUnit(_ context.Context, o ControlOrigin, unit ids.ItemID) (ControlCancelReply, error) {
	if _, err := f.answer("CancelUnit", o, unit); err != nil {
		return ControlCancelReply{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.cancelled, nil
}

func (f *fakeFlowItemControls) ReopenTask(_ context.Context, o ControlOrigin, task ids.ItemID) (ControlReply, error) {
	return f.answer("ReopenTask", o, task)
}

func (f *fakeFlowItemControls) Retry(_ context.Context, o ControlOrigin, t ControlRetryTarget) (ControlReply, error) {
	return f.answer("Retry", o, t)
}

func (f *fakeFlowItemControls) DiscardSession(_ context.Context, o ControlOrigin, session ids.SessionID) (ControlReply, error) {
	return f.answer("DiscardSession", o, session)
}

func (f *fakeFlowItemControls) InterruptRun(_ context.Context, o ControlOrigin, run ids.RunID) (ControlReply, error) {
	return f.answer("InterruptRun", o, run)
}

func (f *fakeFlowItemControls) TerminateRun(_ context.Context, o ControlOrigin, run ids.RunID) (ControlReply, error) {
	return f.answer("TerminateRun", o, run)
}

func (f *fakeFlowItemControls) CorrectLedger(_ context.Context, o ControlOrigin, c ControlLedgerCorrection) (ControlReply, error) {
	return f.answer("CorrectLedger", o, c)
}

func (f *fakeFlowItemControls) DeleteEvent(_ context.Context, o ControlOrigin, event ids.EventID, reason string) (ControlReply, error) {
	return f.answer("DeleteEvent", o, event, reason)
}

func (f *fakeFlowItemControls) itemCalls() []controlItemCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// controlMarkKnownCall is one call fakeReconcileControls received.
type controlMarkKnownCall struct {
	Anomaly string
	Reason  string
}

// fakeReconcileControls answers MarkKnown with reply, or with err when that
// is set, and records every call.
type fakeReconcileControls struct {
	mu    sync.Mutex
	reply ControlReply
	err   error
	calls []controlMarkKnownCall
}

func (f *fakeReconcileControls) MarkKnown(_ context.Context, anomaly, reason string) (ControlReply, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, controlMarkKnownCall{Anomaly: anomaly, Reason: reason})
	if f.err != nil {
		return ControlReply{}, f.err
	}
	return f.reply, nil
}

func (f *fakeReconcileControls) markKnownCalls() []controlMarkKnownCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// TestItemControlDoublesRecordWhatTheyReceive checks that the doubles of
// FlowItemControls and ReconcileControls answer as programmed and record
// every call with its origin and arguments.
func TestItemControlDoublesRecordWhatTheyReceive(t *testing.T) {
	ctx := context.Background()
	conv := ids.New[ids.ConversationID]()
	origin := ControlOrigin{Key: ids.IdempotencyKey(string(conv) + ":k1"), Conversation: conv, Words: "words"}
	boom := errors.New("boom")

	t.Run("flow item controls", func(t *testing.T) {
		item, unit, task := ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID]()
		project, session := ids.New[ids.ProjectID](), ids.New[ids.SessionID]()
		run, event := ids.New[ids.RunID](), ids.New[ids.EventID]()
		why := "why"
		change := ControlDependencyChange{
			Unit:   unit,
			Add:    []ControlDependency{{On: task, Until: "completed", Blocks: "start", Reason: "needs it"}},
			Remove: []ControlDependency{{On: item, Until: "landed", Blocks: "board"}},
		}
		target := ControlRetryTarget{Session: session}
		correction := ControlLedgerCorrection{
			Reason:   "typo",
			Event:    event,
			EventFix: &ControlEventFix{Reason: &why, Cause: &ControlEventCause{TrainReport: 3}, IssueTexts: map[string]string{"i1": "text"}},
		}
		f := &fakeFlowItemControls{
			replies:   map[string]ControlReply{},
			cancelled: ControlCancelReply{ControlReply: ControlReply{Outcome: ControlNotApplied, Reason: "landed"}, Landed: true},
			errs:      map[string]error{"TerminateRun": boom},
		}
		cases := []struct {
			method string
			call   func() (ControlReply, error)
			args   []any
		}{
			{"HoldItem", func() (ControlReply, error) { return f.HoldItem(ctx, origin, item) }, []any{item}},
			{"ReleaseHold", func() (ControlReply, error) { return f.ReleaseHold(ctx, origin, item) }, []any{item}},
			{"PauseProject", func() (ControlReply, error) { return f.PauseProject(ctx, origin, project) }, []any{project}},
			{"ResumeProject", func() (ControlReply, error) { return f.ResumeProject(ctx, origin, project) }, []any{project}},
			{"HaltUnit", func() (ControlReply, error) { return f.HaltUnit(ctx, origin, unit) }, []any{unit}},
			{"AlightUnit", func() (ControlReply, error) { return f.AlightUnit(ctx, origin, unit) }, []any{unit}},
			{"SetPriority", func() (ControlReply, error) { return f.SetPriority(ctx, origin, unit, "high") }, []any{unit, "high"}},
			{"ChangeDependency", func() (ControlReply, error) { return f.ChangeDependency(ctx, origin, change) }, []any{change}},
			{"CancelUnit", func() (ControlReply, error) {
				r, err := f.CancelUnit(ctx, origin, unit)
				if err == nil && !r.Landed {
					t.Errorf("CancelUnit = %+v, want the programmed Landed", r)
				}
				return r.ControlReply, err
			}, []any{unit}},
			{"ReopenTask", func() (ControlReply, error) { return f.ReopenTask(ctx, origin, task) }, []any{task}},
			{"Retry", func() (ControlReply, error) { return f.Retry(ctx, origin, target) }, []any{target}},
			{"DiscardSession", func() (ControlReply, error) { return f.DiscardSession(ctx, origin, session) }, []any{session}},
			{"InterruptRun", func() (ControlReply, error) { return f.InterruptRun(ctx, origin, run) }, []any{run}},
			{"TerminateRun", func() (ControlReply, error) { return f.TerminateRun(ctx, origin, run) }, []any{run}},
			{"CorrectLedger", func() (ControlReply, error) { return f.CorrectLedger(ctx, origin, correction) }, []any{correction}},
			{"DeleteEvent", func() (ControlReply, error) { return f.DeleteEvent(ctx, origin, event, "duplicate") }, []any{event, "duplicate"}},
		}
		for _, c := range cases {
			if c.method != "CancelUnit" {
				f.replies[c.method] = ControlReply{Outcome: ControlNotApplied, Reason: c.method}
			}
		}
		for _, c := range cases {
			got, err := c.call()
			want := ControlReply{Outcome: ControlNotApplied, Reason: c.method}
			switch c.method {
			case "TerminateRun":
				if !errors.Is(err, boom) || got != (ControlReply{}) {
					t.Fatalf("%s = %+v, %v, want boom", c.method, got, err)
				}
				continue
			case "CancelUnit":
				want = f.cancelled.ControlReply
			}
			if err != nil || got != want {
				t.Fatalf("%s = %+v, %v, want %+v", c.method, got, err, want)
			}
		}
		calls := f.itemCalls()
		if len(calls) != len(cases) {
			t.Fatalf("recorded %d calls, want %d", len(calls), len(cases))
		}
		for i, c := range cases {
			if calls[i].Method != c.method || calls[i].Origin != origin || !reflect.DeepEqual(calls[i].Args, c.args) {
				t.Fatalf("call %d = %+v, want %s with origin %+v and args %v", i, calls[i], c.method, origin, c.args)
			}
		}
	})

	t.Run("reconcile controls", func(t *testing.T) {
		f := &fakeReconcileControls{reply: ControlReply{Outcome: ControlApplied}}
		if got, err := f.MarkKnown(ctx, "anomaly-1", " known "); err != nil || got != (ControlReply{Outcome: ControlApplied}) {
			t.Fatalf("MarkKnown = %+v, %v", got, err)
		}
		f.err = boom
		if got, err := f.MarkKnown(ctx, "anomaly-2", "again"); !errors.Is(err, boom) || got != (ControlReply{}) {
			t.Fatalf("failing MarkKnown = %+v, %v, want boom", got, err)
		}
		want := []controlMarkKnownCall{{Anomaly: "anomaly-1", Reason: " known "}, {Anomaly: "anomaly-2", Reason: "again"}}
		if got := f.markKnownCalls(); !slices.Equal(got, want) {
			t.Fatalf("calls = %+v, want %+v", got, want)
		}
	})

	t.Run("harness", func(t *testing.T) {
		h := newControlHarness("")
		if h.deps.Items != h.items || h.deps.Reconcile != h.reconcile || h.items == nil || h.reconcile == nil {
			t.Fatalf("harness deps = %+v, want the item and reconcile doubles", h.deps)
		}
	})
}
