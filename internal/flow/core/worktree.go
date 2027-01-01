package core

import (
	"encoding/json"
	"time"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// WorktreeChecked is what the worktree check of a started unit found. The
// check is the first step of the actions that use the unit's worktree, and
// their data embeds it (design-flow "单元从开工到批准").
type WorktreeChecked struct {
	// WorkBranchGone says the work branch is gone, so the action did
	// nothing else.
	WorkBranchGone bool `json:"work_branch_gone,omitempty"`
	// WorktreeRebuilt says the missing worktree was rebuilt from the work
	// branch.
	WorktreeRebuilt bool `json:"worktree_rebuilt,omitempty"`
}

// WorkBranchGone reports whether o is a done outcome whose data says the work
// branch is gone.
func WorkBranchGone(o ActionOutcome) bool {
	var c WorktreeChecked
	return o.Status == StatusDone && json.Unmarshal(o.Data, &c) == nil && c.WorkBranchGone
}

// Validate returns ErrInvalid when s lies on a unit's submission and names no
// commit.
func (s BranchStart) Validate() error {
	if s.Source != "" && s.Commit == "" {
		return invalid("start on unit %s names no commit", s.Source)
	}
	return nil
}

// PrepareWorktreeArgs is the payload of a prepare-worktree action.
type PrepareWorktreeArgs struct {
	// Target is the target branch of the unit's task.
	Target string `json:"target"`
	// Path is the worktree's path relative to the project root; Branch is
	// the work branch.
	Path   string `json:"path"`
	Branch string `json:"branch"`
	// Start is the work branch start to take.
	Start BranchStart `json:"start"`
	// Replace is the old start of an unstarted branch prepared again, empty
	// for none.
	Replace port.Commit `json:"replace,omitempty"`
	// OpenIssue says the unit's issue is opened first, with IssueTitle.
	OpenIssue  bool   `json:"open_issue,omitempty"`
	IssueTitle string `json:"issue_title,omitempty"`
	// Timeout is the script step timeout of the policy parameters.
	Timeout time.Duration `json:"timeout"`
}

// WorktreePrepared is the data of a done prepare-worktree, with what the
// handler echoes from the arguments, because the action result carries only
// the action's reference.
type WorktreePrepared struct {
	// Issue is the issue opened first, nil when none was opened.
	Issue       *port.IssueRef `json:"issue,omitempty"`
	Path        string         `json:"path"`
	Branch      string         `json:"branch"`
	StartCommit port.Commit    `json:"start_commit"`
	StartUnit   ids.ItemID     `json:"start_unit,omitempty"`
	// AlreadyPresent says the branch and the worktree were already at the
	// start; Replaced says the branch was moved from Replace.
	AlreadyPresent bool `json:"already_present,omitempty"`
	Replaced       bool `json:"replaced,omitempty"`
}

// CheckSubmissionArgs is the payload of a check-submission action: the
// engineer's return, or the engine's own check of Submission with its tip as
// the evidence.
type CheckSubmissionArgs struct {
	// Kind is kinds.KindEngineerSubmit or kinds.KindEngineerReport, and Run
	// the run that returned it; both empty for the engine's check.
	Kind       kinds.Name       `json:"kind,omitempty"`
	Run        ids.RunID        `json:"run,omitempty"`
	Submission ids.SubmissionID `json:"submission,omitempty"`
	Tip        port.Commit      `json:"tip,omitempty"`
	// StartCommit, Path and Branch are the worktree's, empty without one.
	StartCommit port.Commit `json:"start_commit,omitempty"`
	Path        string      `json:"path,omitempty"`
	Branch      string      `json:"branch,omitempty"`
	PlanVersion int         `json:"plan_version"`
	// Commits says the check expects commits on the work branch.
	Commits bool `json:"commits,omitempty"`
	// Since is where the engineer's command records start.
	Since time.Time `json:"since"`
	// ExportDir is the directory, relative to the project root, of the
	// export or command-record file, which is named after the execution key.
	ExportDir string `json:"export_dir"`
	// Timeout is the script step timeout of the policy parameters.
	Timeout time.Duration `json:"timeout"`
}

// SubmissionChecked is the data of a done check-submission, with what the
// handler echoes from the arguments.
type SubmissionChecked struct {
	WorktreeChecked
	Passed bool `json:"passed"`
	// Problems are the items of the check that did not pass.
	Problems []string `json:"problems,omitempty"`
	// Commits are the commits from the start to the tip, nil for a report;
	// Export is the exported change, or a report's command-record file.
	Commits     *port.CommitRange `json:"commits,omitempty"`
	Evidence    *port.Artifact    `json:"evidence,omitempty"`
	Report      *port.Artifact    `json:"report,omitempty"`
	Export      *port.Artifact    `json:"export,omitempty"`
	Size        *port.ChangeSize  `json:"size,omitempty"`
	Kind        kinds.Name        `json:"kind,omitempty"`
	Run         ids.RunID         `json:"run,omitempty"`
	Submission  ids.SubmissionID  `json:"submission,omitempty"`
	PlanVersion int               `json:"plan_version"`
}
