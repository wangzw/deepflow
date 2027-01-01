package core_test

import (
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

func TestStopRunAction(t *testing.T) {
	project, session, run := ids.New[ids.ProjectID](), ids.New[ids.SessionID](), ids.New[ids.RunID]()
	a := core.StopRunAction(project, session, run)
	if !reflect.DeepEqual(a, core.StopRunAction(project, session, run)) {
		t.Error("equal arguments give different actions")
	}
	if err := a.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if a.Kind != core.ActionStopRun || a.Object != (core.ObjectRef{Kind: core.ObjectSession, ID: string(session)}) {
		t.Errorf("kind %s object %+v", a.Kind, a.Object)
	}
	if want := ids.IdempotencyKey("stop-run/" + string(run)); a.Key != want {
		t.Errorf("key %q, want %q", a.Key, want)
	}
	if p, err := core.DecodeStopRun(a); err != nil || p.Run != run {
		t.Errorf("DecodeStopRun = %+v, %v", p, err)
	}
	if other := core.StopRunAction(project, session, ids.New[ids.RunID]()); other.Key == a.Key {
		t.Error("two runs share a key")
	}
	service := core.StopRunAction("", session, run)
	if err := service.Validate(); err != nil {
		t.Errorf("service-level session refused: %v", err)
	}
	for name, bad := range map[string]core.Action{
		"another kind":  core.EndSessionAction(project, session),
		"no payload":    {Kind: core.ActionStopRun},
		"no run":        {Kind: core.ActionStopRun, Payload: []byte(`{}`)},
		"not an object": {Kind: core.ActionStopRun, Payload: []byte(`"x"`)},
	} {
		if _, err := core.DecodeStopRun(bad); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s: DecodeStopRun = %v, want ErrInvalid", name, err)
		}
	}
}

func TestEndSessionAction(t *testing.T) {
	project, session := ids.New[ids.ProjectID](), ids.New[ids.SessionID]()
	a := core.EndSessionAction(project, session)
	if !reflect.DeepEqual(a, core.EndSessionAction(project, session)) {
		t.Error("equal arguments give different actions")
	}
	if err := a.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
	if a.Kind != core.ActionEndSession || a.Object != (core.ObjectRef{Kind: core.ObjectSession, ID: string(session)}) {
		t.Errorf("kind %s object %+v", a.Kind, a.Object)
	}
	if want := ids.IdempotencyKey("end-session/" + string(session)); a.Key != want {
		t.Errorf("key %q, want %q", a.Key, want)
	}
	if len(a.Payload) != 0 {
		t.Errorf("payload %s", a.Payload)
	}
	if err := core.EndSessionAction("", session).Validate(); err != nil {
		t.Errorf("service-level session refused: %v", err)
	}
	if other := core.EndSessionAction(project, ids.New[ids.SessionID]()); other.Key == a.Key {
		t.Error("two sessions share a key")
	}
}

func TestRetryLimitStall(t *testing.T) {
	object := core.ObjectRef{Kind: core.ObjectUnit, ID: string(ids.New[ids.ItemID]())}
	result := func(status core.ActionStatus) core.Input {
		p := core.ActionResultInput{
			Action:  core.ActionRef{Kind: core.ActionPrepareWorktree, Key: "prepare-worktree/1", Object: object},
			Outcome: core.ActionOutcome{Status: status}, Try: 3,
		}
		return core.Input{Kind: core.InputActionResult, Identity: p.Identity(), Project: ids.New[ids.ProjectID](), At: briefAt, Payload: p}
	}
	got := core.RetryLimitStall(result(core.StatusRetryLimit))
	want := []core.FlowWrite{core.StallWrite{Kind: flow.StallRetryLimit, Object: object, Detail: string(core.ActionPrepareWorktree)}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("retry-limit result gave %+v, want %+v", got, want)
	}
	if sw := got[0].(core.StallWrite); sw.Validate() != nil || sw.Cleared {
		t.Errorf("stall write %+v", sw)
	}
	for _, status := range core.ActionStatus("").Values() {
		if status != core.StatusRetryLimit && core.RetryLimitStall(result(status)) != nil {
			t.Errorf("status %s gave a stall", status)
		}
	}
	other := result(core.StatusRetryLimit)
	other.Kind = core.InputSituationNotStopping
	if core.RetryLimitStall(other) != nil {
		t.Error("another input kind gave a stall")
	}
	if core.RetryLimitStall(core.Input{}) != nil {
		t.Error("an empty input gave a stall")
	}
}
