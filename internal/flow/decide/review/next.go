package review

import (
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// The reasons a unit waits instead of starting a session.
const (
	WaitRun            core.WaitReason = "run-in-progress"
	WaitTrainWorktree  core.WaitReason = "worktree-with-train"
	WaitTrainYield     core.WaitReason = "train-yield-not-read"
	WaitUnansweredAsks core.WaitReason = "awaiting-answers"
)

// nextCollate is row 18 of design-flow "单元的下一步": the engineer compares
// the new plan.
func nextCollate(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(o.ID)]
	if u == nil || u.Ledger.Current == 0 || u.Flow.Engine.HandedPlanVersion == u.Ledger.Current {
		return core.Next{}, false
	}
	switch {
	case hasRun(u):
		return waitAt(o, rowNextCollate, WaitRun), true
	case withTrain(s, ids.ItemID(o.ID)) && (u.Flow.Train == nil || u.Flow.Train.Hold != core.TrainHoldYielded):
		return waitAt(o, rowNextCollate, WaitTrainYield), true
	case awaitsAnswers(u):
		return waitAt(o, rowNextCollate, WaitUnansweredAsks), true
	}
	brief := core.SessionBrief{Purpose: core.PurposeEngineerCollate, PlanVersion: u.Ledger.Current}
	if id, _, ok := s.SessionOf(o, port.SessionKindEngineer); ok {
		brief.Session = id
	}
	return startSession(s, o, u, core.ActionStartEngineer, rowNextCollate, "", brief), true
}

// nextReReview is row 20: a unit held for the re-review starts it, against
// the current plan version.
func nextReReview(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(o.ID)]
	if u == nil {
		return core.Next{}, false
	}
	hold, held := openHold(u, flow.HoldAwaitingReReview)
	if !held {
		return core.Next{}, false
	}
	switch {
	case hasRun(u):
		return waitAt(o, rowNextReReview, WaitRun), true
	case u.Flow.Train != nil && u.Flow.Train.Worktree == core.WorktreeWithTrain:
		return waitAt(o, rowNextReReview, WaitTrainWorktree), true
	}
	return startReview(s, o, u, core.PurposeReReview, u.Ledger.Current, hold.PlacedAt, rowNextReReview), true
}

// nextReview is row 21: a unit in review whose current plan was handed starts
// the review, against the plan version of its submission.
func nextReview(s *core.Snapshot, o core.ObjectRef) (core.Next, bool) {
	u := s.Units[ids.ItemID(o.ID)]
	if u == nil || u.Ledger.Current == 0 || u.Flow.Engine.HandedPlanVersion != u.Ledger.Current {
		return core.Next{}, false
	}
	sub := validSubmission(u)
	if sub == nil {
		return core.Next{}, false
	}
	if hasRun(u) {
		return waitAt(o, rowNextReview, WaitRun), true
	}
	return startReview(s, o, u, core.PurposeReview, sub.PlanVersion, sub.RegisteredAt, rowNextReview), true
}

func waitAt(o core.ObjectRef, row string, why core.WaitReason) core.Next {
	return core.Next{Object: o, Wait: why, Row: row}
}

// startReview returns the step that starts the review session of purpose for
// the unit's valid submission. It resumes the reviewer session that has not
// ended only when that session was opened for this review, which began at
// since: the registration of the valid submission for a review, the placing
// of the hold for a re-review. Otherwise the review starts a new session
// (design-flow "启动、恢复和结束会话": 每次评审各另起一个).
func startReview(s *core.Snapshot, o core.ObjectRef, u *core.UnitView, purpose core.RunPurpose, version int, since time.Time, row string) core.Next {
	brief := core.SessionBrief{Purpose: purpose, Submission: u.Ledger.ValidSubmission, PlanVersion: version}
	if id, _, ok := s.SessionOf(o, port.SessionKindReviewer); ok && openedFor(s, u, id, since) {
		brief.Session = id
	}
	return startSession(s, o, u, core.ActionStartReview, row, u.Ledger.ValidSubmission, brief)
}

// openedFor reports whether the reviewer session id serves the review that
// began at since: its newest run started no earlier, the engine has not
// processed a conclusion of it, and that run did not stop without a result.
// A session whose conclusion was processed is to end, and one that stopped
// without a conclusion is ended, not resumed. A session enters the snapshot
// only with its runs, so one without a run is met only in tests.
func openedFor(s *core.Snapshot, u *core.UnitView, id ids.SessionID, since time.Time) bool {
	r := newestRun(s, id)
	switch {
	case r == nil || r.StartedAt.Before(since) || id == u.Flow.Engine.Concluded:
		return false
	case r.Outcome != nil && r.Outcome.Kind == port.OutcomeStopped && r.Outcome.Result == nil:
		return false
	}
	return true
}

// newestRun returns the run of session id that started last, equal starts
// going to the greater identifier, nil when the snapshot holds none.
func newestRun(s *core.Snapshot, id ids.SessionID) *core.RunView {
	var newest *core.RunView
	for _, r := range s.Runs {
		if r == nil || r.Session != id {
			continue
		}
		if newest == nil || r.StartedAt.After(newest.StartedAt) || r.StartedAt.Equal(newest.StartedAt) && r.ID > newest.ID {
			newest = r
		}
	}
	return newest
}

// startSession returns the step whose action is the start of a session for
// the unit with brief. The session reads the unit's worktree when it has one
// and the shared checkout otherwise.
func startSession(s *core.Snapshot, o core.ObjectRef, u *core.UnitView, kind core.ActionKind, row string, sub ids.SubmissionID, brief core.SessionBrief) core.Next {
	brief.Worktree = u.Flow.Worktree != nil && u.Flow.Worktree.Needed
	brief.Checkout = !brief.Worktree
	payload, err := core.EncodeSessionBrief(brief)
	if err != nil {
		return waitAt(o, row, core.WaitReason("invalid-brief"))
	}
	return core.Next{
		Object: o,
		Row:    row,
		Action: &core.Action{
			Kind: kind, Project: s.Project, Object: o,
			Key: s.NextAdvanceKey(kind, o), For: string(sub), Payload: payload,
		},
	}
}

// StartPayload is what a start-review action says of the review: whether it
// is the re-review of an approved submission, and the plan version it judges
// the submission against. The rest of the brief is core.SessionBrief's.
type StartPayload struct {
	ReReview    bool `json:"rereview,omitempty"`
	PlanVersion int  `json:"plan_version"`
}

// DecodeStart returns the re-review flag and plan version of a start-review
// action, or an error wrapping core.ErrInvalid for another kind of action and
// for a payload that is not the brief of a review.
func DecodeStart(a core.Action) (StartPayload, error) {
	if a.Kind != core.ActionStartReview {
		return StartPayload{}, fmt.Errorf("%w: action %s is not %s", core.ErrInvalid, a.Kind, core.ActionStartReview)
	}
	b, err := core.DecodeSessionBrief(a)
	if err != nil {
		return StartPayload{}, err
	}
	if b.Purpose != core.PurposeReview && b.Purpose != core.PurposeReReview {
		return StartPayload{}, fmt.Errorf("%w: purpose %s is not a review", core.ErrInvalid, b.Purpose)
	}
	return StartPayload{ReReview: b.Purpose == core.PurposeReReview, PlanVersion: b.PlanVersion}, nil
}

// hasRun reports whether the unit has a run of its engineer or a review
// session: one is started only when the unit has none (design-flow "并发与
// 事务边界").
func hasRun(u *core.UnitView) bool {
	return u.Flow.Run == flow.RunRunning || u.Flow.Run == flow.RunStopRequested
}
