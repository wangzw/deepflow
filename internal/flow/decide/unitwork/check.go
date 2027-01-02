package unitwork

import (
	"encoding/json"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// unitDir is the directory of a unit's exports and command-record files,
// relative to the project root.
func unitDir(unit ids.ItemID) string { return ".workflow/units/" + string(unit) }

// lastSubmission returns the latest submission of u that was not deleted.
func lastSubmission(u *core.UnitView) (port.Submission, bool) {
	var last port.Submission
	found := false
	for _, s := range u.Ledger.Submissions {
		if !s.Deleted && (!found || s.RegisteredAt.After(last.RegisteredAt)) {
			last, found = s, true
		}
	}
	return last, found
}

func submissionByID(u *core.UnitView, id ids.SubmissionID) (port.Submission, bool) {
	i := slices.IndexFunc(u.Ledger.Submissions, func(s port.Submission) bool { return s.ID == id })
	if i < 0 {
		return port.Submission{}, false
	}
	return u.Ledger.Submissions[i], true
}

// starting reports whether a start of u's engineer is unfinished: until its
// result is processed, the plan version of the session it starts or resumes
// may still be an earlier start's.
func starting(u *core.UnitView) bool {
	return u.Flow.Advancing != nil && u.Flow.Advancing.Kind == core.ActionStartEngineer
}

// returnedSession returns the session whose run returned the pending return:
// the run's session, or the unit's engineer session when s no longer holds
// the run; nil when neither is held.
func returnedSession(s *core.Snapshot, object core.ObjectRef, run ids.RunID) *core.SessionView {
	if r := s.Runs[run]; r != nil {
		return s.Sessions[r.Session]
	}
	_, v, _ := s.SessionOf(object, port.SessionKindEngineer)
	return v
}

// checkRow records the check of the return the engineer made or of the
// submission the architect's conclusion left to the engine. A return waits
// while a start of the engineer is unfinished, and is dropped once the start
// has finished when its session was handed a version that is not current:
// the return row keeps a return whose version it could not read yet.
func checkRow(s *core.Snapshot, object core.ObjectRef) (core.Next, bool) {
	unit := ids.ItemID(object.ID)
	u := s.Units[unit]
	if u == nil {
		return core.Next{}, false
	}
	rec := u.Flow.Engine
	at := row(headingNext, textCheck)
	if p := rec.PendingReturn; p != nil {
		if starting(u) {
			return core.Next{}, false
		}
		if v := returnedSession(s, object, p.Run); v != nil && v.PlanVersion != u.Ledger.Current {
			rec.PendingReturn = nil
			return core.Next{Object: object, Row: at, Flow: []core.FlowWrite{core.EngineRecordWrite{Unit: unit, Record: rec}}}, true
		}
	}
	// PlanVersion is the version handed to the engineer, from the engine
	// record: by the time a check falls due the start result that records it
	// has been processed, and the engine's own check has no returning session
	// whose version could be read instead.
	args := core.CheckSubmissionArgs{
		PlanVersion: rec.HandedPlanVersion, ExportDir: unitDir(unit), Timeout: s.ProjectView.Policy.StepTimeout,
		Since: u.Ledger.StatusSince,
	}
	if last, ok := lastSubmission(u); ok {
		args.Since = last.RegisteredAt
	}
	if w := u.Flow.Worktree; w != nil {
		args.StartCommit, args.Path, args.Branch = w.StartCommit, w.Path, w.Branch
	}
	var ref string
	switch {
	case rec.PendingReturn != nil:
		p := rec.PendingReturn
		args.Kind, args.Run, args.Commits = p.Kind, p.Run, p.Kind == kinds.KindEngineerSubmit
		ref = string(p.Run)
	case rec.EngineCheck != nil:
		args.Submission = rec.EngineCheck.Submission
		if sub, ok := submissionByID(u, args.Submission); ok && sub.Commits != nil {
			args.Tip, args.Commits = sub.Commits.Tip, true
		}
		ref = string(args.Submission)
	default:
		return core.Next{}, false
	}
	raw, err := json.Marshal(args)
	if err != nil {
		return core.Next{Object: object, Wait: waitBriefInvalid, Row: at}, true
	}
	action := core.Action{
		Kind: core.ActionCheckSubmission, Project: s.Project, Object: object,
		Key: s.NextAdvanceKey(core.ActionCheckSubmission, object), For: "check-submission/" + ref, Payload: raw,
	}
	return core.Next{Object: object, Action: &action, Row: at}, true
}

// approvable reports whether a passing check of the tip in d approves the
// last submission as it is: commits with the same tip and plan version, and
// no review issue in force.
func approvable(u *core.UnitView, d core.SubmissionChecked, last port.Submission, haveLast bool) bool {
	return haveLast && d.Commits != nil && last.Commits != nil && last.Commits.Tip == d.Commits.Tip &&
		last.PlanVersion == d.PlanVersion && len(u.Ledger.OpenIssues) == 0
}

// failureReason says in words why a check did not pass.
func failureReason(d core.SubmissionChecked) string {
	if len(d.Problems) > 0 {
		return strings.Join(d.Problems, "; ")
	}
	if d.Passed {
		return "work items of the unit have not ended"
	}
	return "the submission check did not pass"
}

// engineCheckReason says in words why the engine's own check of the last
// submission, passing or not, did not approve it.
func engineCheckReason(d core.SubmissionChecked, pass bool) string {
	if pass {
		return "the check passed, but the last submission cannot be approved as it is; return the work again"
	}
	return failureReason(d)
}
