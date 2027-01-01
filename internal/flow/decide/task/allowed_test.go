package task_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/decide/task"
)

// TestTaskEndAllowed checks each condition of EndAllowed.
func TestTaskEndAllowed(t *testing.T) {
	paused := coretest.WithProjectView(func(p *core.ProjectView) { since := at(5); p.PausedSince = &since })
	stopped := coretest.WithProjectView(func(p *core.ProjectView) { p.DispatchStops = []core.DispatchStop{{}} })
	tests := []struct {
		name  string
		state flow.TaskState
		edits []coretest.TaskEdit
		opts  []coretest.Option
		want  bool
	}{
		{"idle", flow.TaskVerifying, nil, nil, true},
		{"dispatch stop does not hold it back", flow.TaskVerifying, nil, []coretest.Option{stopped}, true},
		{"architect running", flow.TaskVerifying, []coretest.TaskEdit{func(tv *core.TaskView) { tv.Run = flow.RunRunning }}, nil, false},
		{"stop of the architect requested", flow.TaskVerifying, []coretest.TaskEdit{func(tv *core.TaskView) { tv.Run = flow.RunStopRequested }}, nil, false},
		{"status not valid", flow.TaskVerifying, []coretest.TaskEdit{func(tv *core.TaskView) { tv.Ledger.Status = "no-such-status" }}, nil, false},
		{"unfinished advancing action", flow.TaskVerifying, []coretest.TaskEdit{func(tv *core.TaskView) {
			tv.Advancing = &core.ActionRef{Kind: core.ActionStartArchitect}
		}}, nil, false},
		{"task paused by the user", flow.TaskVerifying, []coretest.TaskEdit{hold(flow.HoldUserPause)}, nil, false},
		{"project paused", flow.TaskVerifying, nil, []coretest.Option{paused}, false},
		{"already ended", flow.TaskEnded, nil, nil, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := task.EndAllowed(taskSnap(tc.state, tc.edits, tc.opts...), theTask); got != tc.want {
				t.Errorf("EndAllowed = %v, want %v", got, tc.want)
			}
		})
	}
	if task.EndAllowed(taskSnap(flow.TaskVerifying, nil), unitA) {
		t.Error("EndAllowed for a task the snapshot does not hold")
	}
}
