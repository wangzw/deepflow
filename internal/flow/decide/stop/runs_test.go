package stop_test

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/stop"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestStopRuns checks that StopRuns asks each run of the object's sessions
// to stop once: a run already asked gets no second action, runs of other
// objects and ended runs get none, and the actions come in the order of the
// runs' start.
func TestStopRuns(t *testing.T) {
	asked := func(v *core.RunView) { v.StopAsked = true }
	later := func(v *core.RunView) { v.StartedAt = now.Add(time.Minute) }
	s := coretest.NewSnapshot(project, now, opts(
		unitIn(flow.UnitImplementing),
		running("s-late", port.SessionKindEngineer, unitRef, later),
		running("s-first", port.SessionKindReviewer, unitRef),
		running("s-asked", port.SessionKindEngineer, unitRef, asked),
		running("s-other", port.SessionKindArchitect, taskRef),
		running("s-ended", port.SessionKindEngineer, unitRef, func(v *core.RunView) { v.Ended = true }),
	)...)
	want := []core.Action{
		core.StopRunAction(project, "s-first", "run-s-first"),
		core.StopRunAction(project, "s-late", "run-s-late"),
	}
	if got := stop.StopRuns(s, unitRef); !reflect.DeepEqual(got, want) {
		t.Errorf("StopRuns(unit) = %+v, want %+v", got, want)
	}
	if got := stop.StopRuns(s, taskRef); len(got) != 1 || got[0].Key != ids.IdempotencyKey("stop-run/run-s-other") {
		t.Errorf("StopRuns(task) = %+v, want the architect's run", got)
	}
	if got := stop.StopRuns(s, projectRef); len(got) != 0 {
		t.Errorf("StopRuns(project) = %+v, want none", got)
	}
	for _, a := range stop.StopRuns(s, unitRef) {
		if err := a.Validate(); err != nil {
			t.Errorf("action %+v: %v", a, err)
		}
	}
}
