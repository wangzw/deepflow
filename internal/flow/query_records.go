package flow

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// RequirementQuery selects requirements for RecordQueries.Requirements; an
// empty Project selects every project.
type RequirementQuery struct {
	Project ids.ProjectID
	// Cursor is the Next of an earlier page of the same list, empty for the
	// first page.
	Cursor string
	// Limit is the page size and must be positive.
	Limit int
}

// Validate returns nil when q's Project is empty or an identifier and its
// Limit is positive; otherwise ErrInvalidRequest naming the field. Only
// Requirements can tell a cursor it did not give out.
func (q RequirementQuery) Validate() error { return validListQuery(q.Project, q.Limit) }

func validListQuery(project ids.ProjectID, limit int) error {
	if err := validIDIfSet("project", project); err != nil {
		return err
	}
	if limit < 1 {
		return invalid("limit: %d is not positive", limit)
	}
	return nil
}

// ReportQuery selects reports for RecordQueries.Reports; an empty Project
// selects every project.
type ReportQuery struct {
	Project ids.ProjectID
	// Cursor is the Next of an earlier page of the same list, empty for the
	// first page.
	Cursor string
	// Limit is the page size and must be positive.
	Limit int
}

// Validate returns nil when q's Project is empty or an identifier and its
// Limit is positive; otherwise ErrInvalidRequest naming the field. Only
// Reports can tell a cursor it did not give out.
func (q ReportQuery) Validate() error { return validListQuery(q.Project, q.Limit) }

// GrantQuery selects grants for RecordQueries.Grants; an empty Project
// selects every project.
type GrantQuery struct {
	Project ids.ProjectID
	// Cursor is the Next of an earlier page of the same list, empty for the
	// first page.
	Cursor string
	// Limit is the page size and must be positive.
	Limit int
}

// Validate returns nil when q's Project is empty or an identifier and its
// Limit is positive; otherwise ErrInvalidRequest naming the field. Only
// Grants can tell a cursor it did not give out.
func (q GrantQuery) Validate() error { return validListQuery(q.Project, q.Limit) }

// RequirementPage is one page of requirements.
type RequirementPage struct {
	Requirements []RequirementView
	// Next is the cursor of the next page, empty on the last page.
	Next string
}

// ReportPage is one page of reports.
type ReportPage struct {
	Reports []ReportView
	// Next is the cursor of the next page, empty on the last page.
	Next string
}

// GrantPage is one page of grants.
type GrantPage struct {
	Grants []GrantView
	// Next is the cursor of the next page, empty on the last page.
	Next string
}

// RequirementView is one submitted requirement, withdrawn ones included, with
// its tasks and progress (design-flow "给 `intake`、`dashboard` 和 `reconcile`
// 的查询", the bullet on requirements; "核心数据结构", row 需求).
type RequirementView struct {
	ID      ids.RequirementID
	Project ids.ProjectID
	// Words are the user's words of the submission and Statement the
	// assistant session's statement; DesignDocument, TargetBranch and
	// CompletionCriteria may be empty.
	Words, Statement, DesignDocument, TargetBranch, CompletionCriteria string
	// Conversation is the conversation the requirement was submitted in and
	// Control the control that submitted it.
	Conversation ids.ConversationID
	Control      ids.IdempotencyKey
	// Tasks are the tasks that originate in the requirement.
	Tasks       []ids.ItemID
	Progress    RequirementProgress
	SubmittedAt time.Time
	// WithdrawnAt is when the requirement was withdrawn, nil while it is not.
	WithdrawnAt *time.Time
	// EndedAt is when the last of the tasks ended, nil while any task is
	// open, while there are no tasks and for a withdrawn requirement.
	EndedAt *time.Time
}

// Validate returns nil when v is well formed: identifiers for ID and Project,
// and for Conversation when it is set; a key for Control when it is set; a
// Statement; tasks that are identifiers, none named twice; a known Progress,
// RequirementWithdrawn exactly when WithdrawnAt is set and RequirementDone
// only with tasks; a SubmittedAt, and a WithdrawnAt not before it; an EndedAt
// only for a done requirement, and not before SubmittedAt. Otherwise it
// returns ErrInvalidRequest naming the field.
func (v RequirementView) Validate() error {
	if err := firstError(
		validID("id", v.ID), validID("project", v.Project), validIDIfSet("conversation", v.Conversation),
		validKeyIfSet("control", v.Control), required("statement", v.Statement), validItems("tasks", v.Tasks),
	); err != nil {
		return err
	}
	withdrawn := v.WithdrawnAt != nil
	switch {
	case !v.Progress.Valid():
		return invalid("progress: unknown %q", v.Progress)
	case withdrawn && v.Progress != RequirementWithdrawn:
		return invalid("progress: %s for a withdrawn requirement", v.Progress)
	case !withdrawn && v.Progress == RequirementWithdrawn:
		return invalid("progress: withdrawn without a withdrawal time")
	case v.Progress == RequirementDone && len(v.Tasks) == 0:
		return invalid("progress: done without tasks")
	case v.SubmittedAt.IsZero():
		return invalid("submitted at: required")
	case withdrawn && v.WithdrawnAt.Before(v.SubmittedAt):
		return invalid("withdrawn at: before the submission")
	case v.EndedAt != nil && v.Progress != RequirementDone:
		return invalid("ended at: set for a requirement that is %s", v.Progress)
	case v.EndedAt != nil && v.EndedAt.Before(v.SubmittedAt):
		return invalid("ended at: before the submission")
	}
	return nil
}

func validKeyIfSet(field string, k ids.IdempotencyKey) error {
	if k == "" {
		return nil
	}
	if _, err := ids.ParseKey(string(k)); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrInvalidRequest, field, err)
	}
	return nil
}

func validItems(field string, items []ids.ItemID) error {
	for i, item := range items {
		if err := validID(field, item); err != nil {
			return err
		}
		if slices.Contains(items[:i], item) {
			return invalid("%s: %s named more than once", field, item)
		}
	}
	return nil
}

// ReportView is one cross-project report, seen alike from the project that
// received it and the one that sent it (design-flow "给 `intake`、`dashboard`
// 和 `reconcile` 的查询", the bullet on reports; "跨项目的报告和受理").
type ReportView struct {
	ID ids.ReportID
	// Project is the receiving project and From the sending one; FromTask is
	// the sending project's task the report comes from.
	Project, From ids.ProjectID
	FromTask      ids.ItemID
	// Follows is the earlier report, not accepted, that this one continues;
	// it is empty for a first report.
	Follows ids.ReportID
	Content string
	// Existing are the items of the receiving project the sender found and
	// named.
	Existing []string
	// Basis are the decisions the report rests on.
	Basis []ids.DecisionID
	// Conclusion is the conclusion of the triage and UserAnswer the user's
	// answer to it, each as stored; each is empty until it is given.
	Conclusion, UserAnswer json.RawMessage
	Progress               ReportProgress
	// ReceivedAt is when the report was received and Since when its record
	// last changed.
	ReceivedAt, Since time.Time
	// Tasks are the tasks that originate in the report.
	Tasks []ids.ItemID
	// Waits lists each thing the report waits for.
	Waits []WaitRecord
}

// Validate returns nil when v is well formed: identifiers for ID, Project and
// From, and for FromTask and Follows when they are set, Follows not the
// report itself; a Content; existing items that are not empty; decisions
// that are identifiers; a Conclusion and a UserAnswer that are JSON when they
// are set; a known Progress; a ReceivedAt, and a Since not before it; tasks
// that are identifiers, none named twice; and waits that each pass
// WaitRecord.Validate. Otherwise it returns ErrInvalidRequest naming the
// field.
func (v ReportView) Validate() error {
	if err := firstError(
		validID("id", v.ID), validID("project", v.Project), validID("from", v.From),
		validIDIfSet("from task", v.FromTask), validIDIfSet("follows", v.Follows), required("content", v.Content),
		validItems("tasks", v.Tasks),
	); err != nil {
		return err
	}
	if v.Follows == v.ID {
		return invalid("follows: the report itself")
	}
	for i, e := range v.Existing {
		if e == "" {
			return invalid("existing[%d]: empty", i)
		}
	}
	for _, d := range v.Basis {
		if err := validID("basis", d); err != nil {
			return err
		}
	}
	if len(v.Conclusion) > 0 && !json.Valid(v.Conclusion) {
		return invalid("conclusion: not JSON")
	}
	if len(v.UserAnswer) > 0 && !json.Valid(v.UserAnswer) {
		return invalid("user answer: not JSON")
	}
	switch {
	case !v.Progress.Valid():
		return invalid("progress: unknown %q", v.Progress)
	case v.ReceivedAt.IsZero():
		return invalid("received at: required")
	case v.Since.Before(v.ReceivedAt):
		return invalid("since: before the report was received")
	}
	for _, w := range v.Waits {
		if err := w.Validate(); err != nil {
			return err
		}
	}
	return nil
}

// GrantSource says how a grant was given.
type GrantSource string

// The grant sources.
const (
	// GrantSourceUser is a grant the user gave with a control.
	GrantSourceUser GrantSource = "user"
	// GrantSourcePendingAnswer is a grant given with the answer to a pending
	// item.
	GrantSourcePendingAnswer GrantSource = "pending-answer"
)

var grantSources = []GrantSource{GrantSourceUser, GrantSourcePendingAnswer}

// Valid reports whether s is one of the constants.
func (s GrantSource) Valid() bool { return slices.Contains(grantSources, s) }

// String returns the text of s.
func (s GrantSource) String() string { return string(s) }

// ParseGrantSource accepts exactly the texts of the constants; any other text
// is ErrInvalidRequest.
func ParseGrantSource(s string) (GrantSource, error) {
	return parseEnum("grant source", grantSources, s)
}

// GrantView is one grant of a project, expired and revoked ones included
// (design-flow "给 `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on
// grants; "授权和对外动作"). Terms name credentials, never their values.
type GrantView struct {
	ID      GrantID
	Project ids.ProjectID
	// Words are the user's words of the grant.
	Words  string
	Terms  GrantTerms
	Source GrantSource
	// Pending is the pending item whose answer gave the grant, empty for a
	// grant of GrantSourceUser.
	Pending ids.PendingID
	// Control is the control that gave the grant and RevokeControl the one
	// that revoked it; either is empty when flow did not keep it.
	Control ids.IdempotencyKey
	GivenAt time.Time
	// RevokedAt is when the grant was revoked, nil while it is not.
	RevokedAt     *time.Time
	RevokeControl ids.IdempotencyKey
}

// Active reports whether g holds at now: it is not revoked at now, and it
// lasts until it is revoked or ends after now.
func (g GrantView) Active(now time.Time) bool {
	if g.RevokedAt != nil && !g.RevokedAt.After(now) {
		return false
	}
	return g.Terms.UntilRevoked || g.Terms.Until != nil && g.Terms.Until.After(now)
}

// InstructionView is one instruction of a project that is not deleted
// (design-flow "给 `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on
// instructions; "项目的指示").
type InstructionView struct {
	ID      InstructionID
	Project ids.ProjectID
	// Words are the user's own words of the instruction.
	Words string
	// Control is the control that added the instruction, empty when flow did
	// not keep it.
	Control ids.IdempotencyKey
	AddedAt time.Time
}

// TrainBlocker is a unit on the merge train whose holds stop the train
// (design-flow "给 `intake`、`dashboard` 和 `reconcile` 的查询", the bullet on
// the units that block the merge train). How long it blocks and how many
// segments wait behind it is train's state.
type TrainBlocker struct {
	Unit    ids.ItemID
	Project ids.ProjectID
	// Holds are the unit's holds that stop the train.
	Holds []HoldView
}

// IneffectiveCancel is a unit the user cancelled while it was landing, whose
// change is already on the target branch, so that removing it needs another
// unit (design-flow "给 `intake`、`dashboard` 和 `reconcile` 的查询", the
// bullet on cancels that did not take effect).
type IneffectiveCancel struct {
	Unit    ids.ItemID
	Project ids.ProjectID
	// Controls are the user's cancels of the unit that did not take effect;
	// Controls.Control reads each with its conversation and words.
	Controls []ids.IdempotencyKey
	// LandedAt is when the unit landed.
	LandedAt time.Time
}

// RecordQueries reads the records flow keeps of requirements, reports, grants
// and instructions, and the units that block the merge train or that the user
// cancelled too late (design-flow "给 `intake`、`dashboard` 和 `reconcile`
// 的查询"). Each method follows the rules of StateQueries on transactions,
// projects and validation.
type RecordQueries interface {
	// Requirements returns one page of the requirements q selects in the order
	// they were submitted; a cursor that no earlier page returned is
	// ErrInvalidRequest.
	Requirements(ctx context.Context, tx *gorm.DB, q RequirementQuery) (RequirementPage, error)
	// Reports returns one page of the reports that the projects q selects
	// received or sent, with the cursor rule of Requirements.
	Reports(ctx context.Context, tx *gorm.DB, q ReportQuery) (ReportPage, error)
	// Grants returns one page of the grants q selects, with the cursor rule of
	// Requirements.
	Grants(ctx context.Context, tx *gorm.DB, q GrantQuery) (GrantPage, error)
	// Instructions returns the instructions of project, or of every project.
	Instructions(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]InstructionView, error)
	// TrainBlockers returns the units of project, or of every project, that
	// block the merge train.
	TrainBlockers(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]TrainBlocker, error)
	// IneffectiveCancels returns the user's cancels in project, or in every
	// project, that did not take effect, one entry per unit.
	IneffectiveCancels(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]IneffectiveCancel, error)
}
