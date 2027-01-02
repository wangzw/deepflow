package modelcheck

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
)

// TestEndedTaskArchitectOnlyAnswers checks property 13 on an ended task
// whose architect runs: the run passes when the latest start of the
// architect that began a run, one executing or ended done or with its result
// unknown, resumed it only to answer, and fails when that start was for
// other work or no start began it.
func TestEndedTaskArchitectOnlyAnswers(t *testing.T) {
	const (
		project ids.ProjectID = "0190a0b2-0000-7000-8000-0000000000d1"
		task    ids.ItemID    = "0190a0b2-0000-7000-8000-0000000000d2"
		run     ids.RunID     = "0190a0b2-0000-7000-8000-0000000000d3"
	)
	ref := core.ObjectRef{Kind: core.ObjectTask, ID: string(task)}
	start := func(p core.RunPurpose, phase Phase, status core.ActionStatus) ActionRecord {
		payload, err := core.EncodeSessionBrief(core.SessionBrief{Purpose: p})
		if err != nil {
			t.Fatal(err)
		}
		a := core.Action{Kind: core.ActionStartArchitect, Project: project, Object: ref, Key: ids.IdempotencyKey("start/" + string(p)), Payload: payload}
		return ActionRecord{Action: a, Phase: phase, Status: status, Begun: phase == PhaseBegun}
	}
	work, answer := core.PurposeArchitectWork, core.PurposeArchitectReplyOnly
	done := func(p core.RunPurpose) ActionRecord { return start(p, PhaseFinished, core.StatusDone) }
	for _, tc := range []struct {
		name    string
		actions []ActionRecord
		fails   bool
	}{
		{"resumed only to answer, done", []ActionRecord{done(work), done(answer)}, false},
		{"resumed only to answer, executing", []ActionRecord{done(work), start(answer, PhaseBegun, "")}, false},
		{"resumed only to answer, result unknown", []ActionRecord{done(work), start(answer, PhaseRecorded, core.StatusStartUnknown)}, false},
		{"resumed for work", []ActionRecord{done(answer), done(work)}, true},
		{"an answering start not executed", []ActionRecord{done(work), start(answer, PhaseFinished, core.StatusNotExecuted)}, true},
		{"an answering start without a sandbox place", []ActionRecord{done(work), start(answer, PhaseRecorded, core.StatusNoSandboxPlace)}, true},
		{"no start", nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := &World{
				Snapshot: coretest.NewSnapshot(project, time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC), coretest.WithTask(task, flow.TaskEnded)),
				Runs:     map[Session]ids.RunID{{Role: RoleArchitect, Object: ref}: run},
				Actions:  tc.actions,
			}
			err := endedTasks(w)
			if (err != nil) != tc.fails || err != nil && !strings.Contains(err.Error(), "ended while its architect runs") {
				t.Errorf("endedTasks = %v, want a failure: %t", err, tc.fails)
			}
		})
	}
}
