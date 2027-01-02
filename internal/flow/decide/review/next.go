package review

import (
	"fmt"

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
	if _, held := openHold(u, flow.HoldAwaitingReReview); !held {
		return core.Next{}, false
	}
	switch {
	case hasRun(u):
		return waitAt(o, rowNextReReview, WaitRun), true
	case u.Flow.Train != nil && u.Flow.Train.Worktree == core.WorktreeWithTrain:
		return waitAt(o, rowNextReReview, WaitTrainWorktree), true
	}
	return startReview(s, o, u, core.PurposeReReview, u.Ledger.Current, rowNextReReview), true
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
	return startReview(s, o, u, core.PurposeReview, sub.PlanVersion, rowNextReview), true
}

func waitAt(o core.ObjectRef, row string, why core.WaitReason) core.Next {
	return core.Next{Object: o, Wait: why, Row: row}
}

// startReview returns the step that starts the review session of purpose for
// the unit's valid submission, resuming the reviewer session that has not
// ended unless the engine processed its conclusion: that session is to end,
// and the review starts a new one.
func startReview(s *core.Snapshot, o core.ObjectRef, u *core.UnitView, purpose core.RunPurpose, version int, row string) core.Next {
	brief := core.SessionBrief{Purpose: purpose, Submission: u.Ledger.ValidSubmission, PlanVersion: version}
	if id, _, ok := s.SessionOf(o, port.SessionKindReviewer); ok && id != u.Flow.Engine.Concluded {
		brief.Session = id
	}
	return startSession(s, o, u, core.ActionStartReview, row, u.Ledger.ValidSubmission, brief)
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
