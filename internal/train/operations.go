package train

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"unicode"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Operations are the changes flow asks of the merge train. Each runs in train's
// own transaction, serialized with the processing of the project's train state,
// and returns after it commits. Actions on the platform and sandboxes happen
// afterwards; their results appear as events. When ctx carries no tenant, the
// methods return an error wrapping tenant.ErrNoTenantInContext of speed's
// tenant package.
type Operations interface {
	SetParams(ctx context.Context, project ids.ProjectID, p Params) error
	Submit(ctx context.Context, req SubmitRequest) (SubmitResult, error)
	Update(ctx context.Context, req UpdateRequest) (Outcome, error)
	Answer(ctx context.Context, req AnswerRequest) (Outcome, error)
	Alight(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (Outcome, error)
	Hold(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (Outcome, error)
	Release(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (Outcome, error)
	Pause(ctx context.Context, project ids.ProjectID) error
	Resume(ctx context.Context, project ids.ProjectID) error
}

// SubmitRequest hands an approved unit to the train. BuildLocation is the unit's
// worktree, an absolute clean host path.
type SubmitRequest struct {
	Project       ids.ProjectID
	Unit          ids.ItemID
	Approval      ids.ApprovalID
	Target        string
	Urgent        bool
	Priority      Priority
	Range         CommitRange
	Dependencies  []Dependency
	BuildLocation string
}

// SubmitResult is the result of a Submit that was not rejected. Entry is the
// boarding entry's identifier and Seq its sequence number; both are zero for
// OutcomeLanded.
type SubmitResult struct {
	Outcome Outcome
	Entry   EntryID
	Seq     int64
}

// UpdateRequest changes the urgency, priority and dependencies of a unit's latest boarding entry.
type UpdateRequest struct {
	Project      ids.ProjectID
	Unit         ids.ItemID
	Urgent       bool
	Priority     Priority
	Dependencies []Dependency
}

// AnswerRequest answers a train report.
type AnswerRequest struct {
	Project ids.ProjectID
	Report  ReportNumber
	Answer  Answer
}

// Answer is an answer to a train report. Its implementations are FixAnswer,
// RetryAnswer, WaiveAnswer, WaitAheadAnswer, RebuildAnswer and LandAsLandedAnswer.
type Answer interface {
	Kind() AnswerKind
	answer()
}

// FixAnswer reports a fixed segment: its base and tip, and which of its commits are appended fixes.
type FixAnswer struct {
	Base, Tip Commit
	Fixes     []Commit
}

// RetryAnswer asks for the failed check to be retried.
type RetryAnswer struct{}

// WaiveAnswer lets the entry land despite the report, with the reason and who waived.
type WaiveAnswer struct {
	Reason string
	By     ids.RunID
}

// WaitAheadAnswer waits for the segments ahead on the train.
type WaitAheadAnswer struct{}

// RebuildAnswer asks for the segment to be rebuilt.
type RebuildAnswer struct{}

// LandAsLandedAnswer ends the entry as landed because its content is already on the base.
type LandAsLandedAnswer struct{}

// Kind returns AnswerFix.
func (FixAnswer) Kind() AnswerKind { return AnswerFix }

// Kind returns AnswerRetry.
func (RetryAnswer) Kind() AnswerKind { return AnswerRetry }

// Kind returns AnswerWaive.
func (WaiveAnswer) Kind() AnswerKind { return AnswerWaive }

// Kind returns AnswerWaitAhead.
func (WaitAheadAnswer) Kind() AnswerKind { return AnswerWaitAhead }

// Kind returns AnswerRebuild.
func (RebuildAnswer) Kind() AnswerKind { return AnswerRebuild }

// Kind returns AnswerLandAsLanded.
func (LandAsLandedAnswer) Kind() AnswerKind { return AnswerLandAsLanded }

func (FixAnswer) answer()          {}
func (RetryAnswer) answer()        {}
func (WaiveAnswer) answer()        {}
func (WaitAheadAnswer) answer()    {}
func (RebuildAnswer) answer()      {}
func (LandAsLandedAnswer) answer() {}

// Validate applies the checks that need only the request: ErrInvalidRequest
// naming every malformed field, or ErrEmptyRange when the range is empty.
func (r SubmitRequest) Validate() error {
	var bad []string
	bad = checkID[ids.ProjectID](bad, "Project", string(r.Project))
	bad = checkID[ids.ItemID](bad, "Unit", string(r.Unit))
	bad = checkID[ids.ApprovalID](bad, "Approval", string(r.Approval))
	bad = checkTarget(bad, r.Target)
	bad = checkPriority(bad, r.Priority)
	bad = checkCommit(bad, "Range.From", r.Range.From)
	bad = checkCommit(bad, "Range.To", r.Range.To)
	bad = checkDependencies(bad, r.Unit, r.Dependencies)
	if !filepath.IsAbs(r.BuildLocation) || filepath.Clean(r.BuildLocation) != r.BuildLocation {
		bad = append(bad, "BuildLocation must be an absolute clean path")
	}
	if err := invalid("submit", bad); err != nil {
		return err
	}
	if r.Range.To == r.Range.From {
		return ErrEmptyRange
	}
	return nil
}

// Validate applies the checks that need only the request: ErrInvalidRequest naming every malformed field.
func (r UpdateRequest) Validate() error {
	var bad []string
	bad = checkID[ids.ProjectID](bad, "Project", string(r.Project))
	bad = checkID[ids.ItemID](bad, "Unit", string(r.Unit))
	bad = checkPriority(bad, r.Priority)
	bad = checkDependencies(bad, r.Unit, r.Dependencies)
	return invalid("update", bad)
}

// Validate applies the checks that need only the request: ErrInvalidRequest
// naming every malformed field, or a *NotApplicableError with WaiveIncomplete
// for a waive answer that lacks its reason or who waived.
func (r AnswerRequest) Validate() error {
	var bad []string
	bad = checkID[ids.ProjectID](bad, "Project", string(r.Project))
	waiveIncomplete := false
	switch a := r.Answer.(type) {
	case nil:
		bad = append(bad, "Answer is nil")
	case FixAnswer:
		bad = checkCommit(bad, "Answer.Base", a.Base)
		bad = checkCommit(bad, "Answer.Tip", a.Tip)
		if a.Tip == a.Base {
			bad = append(bad, "Answer.Tip equals Answer.Base")
		}
		seen := make(map[Commit]bool, len(a.Fixes))
		for i, c := range a.Fixes {
			bad = checkCommit(bad, fmt.Sprintf("Answer.Fixes[%d]", i), c)
			if seen[c] {
				bad = append(bad, fmt.Sprintf("Answer.Fixes[%d] repeats an earlier fix", i))
			}
			seen[c] = true
		}
	case WaiveAnswer:
		if a.By != "" {
			bad = checkID[ids.RunID](bad, "Answer.By", string(a.By))
		}
		waiveIncomplete = strings.TrimSpace(a.Reason) == "" || a.By == ""
	case RetryAnswer, WaitAheadAnswer, RebuildAnswer, LandAsLandedAnswer:
	default:
		bad = append(bad, fmt.Sprintf("Answer has unsupported type %T", a))
	}
	if err := invalid("answer", bad); err != nil {
		return err
	}
	if waiveIncomplete {
		return &NotApplicableError{Reason: WaiveIncomplete}
	}
	return nil
}

func invalid(what string, bad []string) error {
	if len(bad) == 0 {
		return nil
	}
	return fmt.Errorf("%w: %s: %s", ErrInvalidRequest, what, strings.Join(bad, "; "))
}

func checkID[T ids.ID](bad []string, field, s string) []string {
	if _, err := ids.Parse[T](s); err != nil {
		return append(bad, fmt.Sprintf("%s is not a canonical identifier", field))
	}
	return bad
}

func checkTarget(bad []string, target string) []string {
	if target == "" {
		return append(bad, "Target is empty")
	}
	for _, c := range target {
		if unicode.IsSpace(c) || unicode.IsControl(c) {
			return append(bad, "Target contains a space or control character")
		}
	}
	return bad
}

func checkPriority(bad []string, p Priority) []string {
	if p != PriorityHigh && p != PriorityNormal {
		return append(bad, fmt.Sprintf("Priority %q is not a priority", p))
	}
	return bad
}

func checkCommit(bad []string, field string, c Commit) []string {
	if n := len(c); n != 40 && n != 64 {
		return append(bad, field+" is not a full commit")
	}
	for i := 0; i < len(c); i++ {
		if ch := c[i]; (ch < '0' || ch > '9') && (ch < 'a' || ch > 'f') {
			return append(bad, field+" is not a full commit")
		}
	}
	return bad
}

func checkDependencies(bad []string, unit ids.ItemID, deps []Dependency) []string {
	seen := make(map[ids.ItemID]bool, len(deps))
	for i, d := range deps {
		field := fmt.Sprintf("Dependencies[%d]", i)
		bad = checkID[ids.ItemID](bad, field+".Unit", string(d.Unit))
		if d.Until != StepBoarded && d.Until != StepLanded {
			bad = append(bad, fmt.Sprintf("%s.Until %q is not a step", field, d.Until))
		}
		if d.Unit == unit {
			bad = append(bad, field+" depends on the unit itself")
		} else if seen[d.Unit] {
			bad = append(bad, field+" repeats an earlier dependency")
		}
		seen[d.Unit] = true
	}
	return bad
}
