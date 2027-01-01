package stop

import "github.com/wangzw/deepflow/internal/flow/core"

// StopRuns returns one stop-run action for each run of object's sessions
// that has not been asked to stop, in the order the runs started. A run
// already asked gets none: the message to stop is not withdrawn or repeated
// (design-flow "停下来的办法").
func StopRuns(s *core.Snapshot, object core.ObjectRef) []core.Action {
	var actions []core.Action
	for _, r := range s.RunsOf(object) {
		if !r.StopAsked {
			actions = append(actions, core.StopRunAction(s.Project, r.Session, r.ID))
		}
	}
	return actions
}
