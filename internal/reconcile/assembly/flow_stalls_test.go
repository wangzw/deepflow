package assembly

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// TestFlowStallKeys checks the key, object and affected items of each kind of
// stall record, service-level records included, and which records fail the
// read.
func TestFlowStallKeys(t *testing.T) {
	r := newRig(t)
	unit := ref(flow.ObjectUnit, projA, string(unit1))
	r.flow.SetStalls([]flow.StallRecord{
		{
			ID: "s1", Kind: flow.StallDispatchStop, Project: projA, Object: ref(flow.ObjectProject, projA, ""), Since: at(1),
			StopsDispatch: true, Reason: flow.DispatchStopLoginExpired,
		},
		{ID: "s2", Kind: flow.StallRunSilent, Project: projA, Object: unit, Run: run1, Session: sess1, Since: at(2)},
		{ID: "s3", Kind: flow.StallRunNotStopping, Project: projA, Object: unit, Run: run1, Session: sess1, Since: at(3)},
		{ID: "s4", Kind: flow.StallAssistantInvalid, Object: ref(flow.ObjectSession, "", string(sess2)), Session: sess2, Since: at(4)},
		{
			ID: "s5", Kind: flow.StallDeferredInput, Project: projA, Object: ref(flow.ObjectProject, projA, ""), Since: at(5),
			Affected: []flow.ObjectRef{unit, ref(flow.ObjectTask, projA, string(task1)), unit},
			Deferred: &flow.DeferredInput{Source: flow.SourceLedger, Input: "42", Attempts: 3, RetryAt: at(9)},
		},
		{ID: "s6", Kind: flow.StallRetryLimit, Project: projA, Object: ref(flow.ObjectAction, projA, "k1"), Since: at(6)},
		{ID: "s7", Kind: flow.StallNoValidResult, Project: projA, Object: ref(flow.ObjectSession, projA, string(sess1)), Since: at(7)},
		{ID: "s8", Kind: flow.StallImpossible, Project: projA, Object: ref(flow.ObjectTargetBranch, projA, "main"), Since: at(8)},
		{ID: "s9", Kind: flow.StallTrainRefused, Project: projA, Object: ref(flow.ObjectUnit, projA, string(unit2)), Since: at(9)},
		{ID: "s10", Kind: flow.StallPlanCopyMismatch, Project: projA, Object: ref(flow.ObjectReport, projA, "rep-1"), Since: at(10)},
		{ID: "s11", Kind: flow.StallSandboxRebuildFailed, Project: projB, Object: ref(flow.ObjectProject, projB, ""), Since: at(11)},
		{ID: "s12", Kind: flow.StallDeferredInput, Object: ref(flow.ObjectService, "", ""), Since: at(12)},
		{ID: "s13", Kind: flow.StallImpossible, Project: projA, Object: ref(flow.ObjectRequirement, projA, "req-1"), Since: at(13)},
	})
	item := obj(reconcile.ObjectItem, projA, string(unit1))
	want := []reconcile.StallFact{
		{Key: reconcile.CauseLoginExpired, Object: obj(reconcile.ObjectProject, projA, ""), Since: at(1), StopsDispatch: true},
		{Key: reconcile.CauseKey("run-silent:" + string(run1)), Object: item, Since: at(2)},
		{Key: reconcile.CauseKey("run-not-stopping:" + string(run1)), Object: item, Since: at(3)},
		{Key: reconcile.CauseKey("stall-assistant-invalid:" + string(sess2)), Object: obj(reconcile.ObjectSession, "", string(sess2)), Since: at(4)},
		{
			Key: reconcile.CauseKey("stall-deferred-input:" + string(projA)), Object: obj(reconcile.ObjectProject, projA, ""), Since: at(5),
			Affected:      []reconcile.Affected{{Object: item, Since: at(5)}, {Object: obj(reconcile.ObjectItem, projA, string(task1)), Since: at(5)}},
			DeferredInput: true,
		},
		{Key: "stall-retry-limit:k1", Object: obj(reconcile.ObjectAction, projA, "k1"), Since: at(6)},
		{Key: reconcile.CauseKey("stall-no-valid-result:" + string(sess1)), Object: obj(reconcile.ObjectSession, projA, string(sess1)), Since: at(7)},
		{Key: reconcile.CauseKey("stall-impossible:" + string(projA) + ":main"), Object: obj(reconcile.ObjectTargetBranch, projA, "main"), Since: at(8)},
		{Key: reconcile.CauseKey("stall-train-refused:" + string(unit2)), Object: obj(reconcile.ObjectItem, projA, string(unit2)), Since: at(9)},
		{Key: "stall-plan-copy-mismatch:rep-1", Object: obj(reconcile.ObjectReport, projA, "rep-1"), Since: at(10)},
		{Key: reconcile.CauseKey("stall-sandbox-rebuild-failed:" + string(projB)), Object: obj(reconcile.ObjectProject, projB, ""), Since: at(11)},
		{Key: "stall-deferred-input:service", Object: obj(reconcile.ObjectService, "", ""), Since: at(12), DeferredInput: true},
		{Key: "stall-impossible:req-1", Object: obj(reconcile.ObjectRequirement, projA, "req-1"), Since: at(13)},
	}
	if got := r.facts().Stalls; !reflect.DeepEqual(got, want) {
		t.Errorf("Stalls:\n got %+v\nwant %+v", got, want)
	}

	for _, c := range []struct {
		name   string
		record flow.StallRecord
	}{
		{"unknown object kind", flow.StallRecord{ID: "s-bad", Kind: flow.StallImpossible, Project: projA, Object: ref("ticket", projA, "t1"), Since: at(1)}},
		{"unknown affected kind", flow.StallRecord{
			ID: "s-bad", Kind: flow.StallDeferredInput, Project: projA, Object: ref(flow.ObjectProject, projA, ""), Since: at(1),
			Affected: []flow.ObjectRef{ref("ticket", projA, "t1")},
		}},
		{"unknown stop reason", flow.StallRecord{
			ID: "s-bad", Kind: flow.StallDispatchStop, Project: projA, Object: ref(flow.ObjectProject, projA, ""), Since: at(1),
			StopsDispatch: true, Reason: "disk-full",
		}},
		{"stalled run without its run", flow.StallRecord{ID: "s-bad", Kind: flow.StallRunSilent, Project: projA, Object: unit, Since: at(1)}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			r.flow.SetStalls([]flow.StallRecord{c.record})
			r.refused("s-bad")
		})
	}
}

// TestStallSinkSituations checks that the two situations reconcile proposes
// reach flow as flow's, that another is refused without calling flow, and
// that flow's error comes back unchanged.
func TestStallSinkSituations(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	f := &flowtest.Fake{}
	sink := newStallSink(f)
	steps := []struct {
		propose bool
		s       reconcile.Situation
	}{
		{true, reconcile.SituationNoOutput},
		{false, reconcile.SituationNotStopping},
		{true, reconcile.SituationNotStopping},
		{false, reconcile.SituationNoOutput},
	}
	for _, st := range steps {
		call := sink.ClearStall
		if st.propose {
			call = sink.ProposeStall
		}
		if err := call(ctx, run1, st.s); err != nil {
			t.Fatalf("situation %s: %v", st.s, err)
		}
	}
	for _, s := range []reconcile.Situation{reconcile.SituationUnknown, reconcile.Situation(9)} {
		if err := sink.ProposeStall(ctx, run1, s); err == nil {
			t.Errorf("ProposeStall accepted situation %d", s)
		}
		if err := sink.ClearStall(ctx, run1, s); err == nil {
			t.Errorf("ClearStall accepted situation %d", s)
		}
	}
	want := []flowtest.Call{
		{Method: "ProposeStall", TxNil: true, Run: run1, Situation: flow.SituationNoOutput},
		{Method: "ClearStall", TxNil: true, Run: run1, Situation: flow.SituationNotStopping},
		{Method: "ProposeStall", TxNil: true, Run: run1, Situation: flow.SituationNotStopping},
		{Method: "ClearStall", TxNil: true, Run: run1, Situation: flow.SituationNoOutput},
	}
	if got := f.Calls(); !reflect.DeepEqual(got, want) {
		t.Errorf("flow calls:\n got %+v\nwant %+v", got, want)
	}

	boom := errors.New("flow failed")
	f.FailMethod("ProposeStall", boom)
	f.FailMethod("ClearStall", boom)
	if err := sink.ProposeStall(ctx, run1, reconcile.SituationNoOutput); !errors.Is(err, boom) {
		t.Errorf("ProposeStall: %v, want %v", err, boom)
	}
	if err := sink.ClearStall(ctx, run1, reconcile.SituationNoOutput); !errors.Is(err, boom) {
		t.Errorf("ClearStall: %v, want %v", err, boom)
	}
}

// TestStallSourceServiceLevel checks that the stall source returns the
// records of every project and of the service level, converted as the flow
// source converts them.
func TestStallSourceServiceLevel(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	f := &flowtest.Fake{}
	f.SetStalls([]flow.StallRecord{
		{ID: "p", Kind: flow.StallImpossible, Project: projA, Object: ref(flow.ObjectUnit, projA, string(unit1)), Since: at(1)},
		{ID: "s", Kind: flow.StallDeferredInput, Object: ref(flow.ObjectService, "", ""), Since: at(2)},
	})
	got, err := newStallSource(f).Stalls(ctx, &gorm.DB{})
	if err != nil {
		t.Fatalf("Stalls: %v", err)
	}
	want := []reconcile.StallFact{
		{Key: reconcile.CauseKey("stall-impossible:" + string(unit1)), Object: obj(reconcile.ObjectItem, projA, string(unit1)), Since: at(1)},
		{Key: "stall-deferred-input:service", Object: obj(reconcile.ObjectService, "", ""), Since: at(2), DeferredInput: true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Stalls:\n got %+v\nwant %+v", got, want)
	}
	if calls := f.Calls(); len(calls) != 1 || calls[0].Method != "Stalls" || calls[0].TxNil {
		t.Errorf("flow calls %+v, want one Stalls in the caller's tx", calls)
	}
}
