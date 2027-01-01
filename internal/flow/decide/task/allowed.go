package task

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// idle reports whether the architect of task is not running and no advancing
// action of the task is unfinished.
func idle(t *core.TaskView) bool {
	return t.Run != flow.RunRunning && t.Run != flow.RunStopRequested && t.Advancing == nil
}

// EndAllowed reports whether the ledger-only end of task may be registered
// (design-flow "任务的判定表", the premise before the table): the task has not
// ended, its architect is not running, no advancing action of it is
// unfinished, and neither the task nor the project is paused by the user. A
// stop of dispatch does not hold it back. Withdrawing tasks are not asked.
func EndAllowed(s *core.Snapshot, task ids.ItemID) bool {
	t := s.Tasks[task]
	if t == nil || !idle(t) || s.ProjectView.PausedSince != nil || core.UserPaused(s, taskObject(task)) {
		return false
	}
	state, err := s.TaskState(task)
	return err == nil && state != flow.TaskEnded
}
