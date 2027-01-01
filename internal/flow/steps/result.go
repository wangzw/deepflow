package steps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// Outcome is how a step's run ended.
type Outcome string

// The outcomes of the steps.
const (
	OutcomeOK          Outcome = "ok"
	OutcomeCheckFailed Outcome = "check_failed"
	OutcomeError       Outcome = "error"
)

// Reason is why a step ended with OutcomeError; the caller acts on it.
type Reason string

// The reasons of error documents.
const (
	// ReasonUsage reports a missing or invalid argument.
	ReasonUsage Reason = "usage"
	// ReasonUnsafeConfig reports repository configuration that stepkit refuses.
	ReasonUnsafeConfig Reason = "unsafe-config"
	// ReasonFetchFailed reports a failed fetch from the registered URL.
	ReasonFetchFailed Reason = "fetch-failed"
	// ReasonTargetMissing reports a target without a remote-tracking ref to work from.
	ReasonTargetMissing Reason = "target-missing"
	// ReasonObjectError reports a given commit that is absent or an object that cannot be
	// read.
	ReasonObjectError Reason = "object-error"
	// ReasonRemoteUnreachable reports a failed git ls-remote with the registered URL.
	ReasonRemoteUnreachable Reason = "remote-unreachable"
	// ReasonBranchExists reports a work branch at a commit the request does not allow.
	ReasonBranchExists Reason = "branch-exists"
	// ReasonBranchMissing reports a work branch that does not exist.
	ReasonBranchMissing Reason = "branch-missing"
	// ReasonWorktreeMissing reports that no worktree of the main clone is at the path.
	ReasonWorktreeMissing Reason = "worktree-missing"
	// ReasonPathOccupied reports a path that holds something other than the worktree or
	// checkout the step works on.
	ReasonPathOccupied Reason = "path-occupied"
	// ReasonWorktreeFailed reports that adding, repairing or removing a worktree failed.
	ReasonWorktreeFailed Reason = "worktree-failed"
	// ReasonCheckoutFailed reports that moving or creating the shared checkout failed.
	ReasonCheckoutFailed Reason = "checkout-failed"
	// ReasonRefUpdateFailed reports that creating or moving the work branch failed.
	ReasonRefUpdateFailed Reason = "ref-update-failed"
	// ReasonRefDeleteFailed reports that deleting the work branch failed.
	ReasonRefDeleteFailed Reason = "ref-delete-failed"
	// ReasonStatusFailed reports that reading the worktree's status failed.
	ReasonStatusFailed Reason = "status-failed"
	// ReasonRangeInvalid reports an approved range whose start is not an ancestor of its end.
	ReasonRangeInvalid Reason = "range-invalid"
	// ReasonSegmentInvalid reports a fixed segment whose base is not an ancestor of its tip.
	ReasonSegmentInvalid Reason = "segment-invalid"
	// ReasonFixNotInSegment reports a listed fix that is not a commit of the fixed segment.
	ReasonFixNotInSegment Reason = "fix-not-in-segment"
	// ReasonExportFailed reports that writing the export file failed.
	ReasonExportFailed Reason = "export-failed"
)

// Problem is a check of flow-verify-submission that did not pass.
type Problem string

// The problems of a check_failed document.
const (
	// ProblemNoCommits reports a submission of commits without a commit after the start.
	ProblemNoCommits Problem = "no-commits"
	// ProblemHasCommits reports a report without commits that has commits after the start.
	ProblemHasCommits Problem = "has-commits"
	// ProblemStartNotAncestor reports a start that is not an ancestor of the branch's tip.
	ProblemStartNotAncestor Problem = "start-not-ancestor"
	// ProblemTipMismatch reports an evidence commit that is not the branch's tip.
	ProblemTipMismatch Problem = "tip-mismatch"
	// ProblemWorktreeNotOnBranch reports a worktree with another branch or no branch
	// checked out.
	ProblemWorktreeNotOnBranch Problem = "worktree-not-on-branch"
	// ProblemWorktreeDirty reports uncommitted changes in the worktree; ignored files do
	// not count.
	ProblemWorktreeDirty Problem = "worktree-dirty"
)

var knownProblems = []Problem{
	ProblemNoCommits, ProblemHasCommits, ProblemStartNotAncestor, ProblemTipMismatch,
	ProblemWorktreeNotOnBranch, ProblemWorktreeDirty,
}

const schemaVersion = 1

// Document is the result of one run of a step, written by the step as one JSON object on
// its standard output. Reason and Detail are set only for OutcomeError. An OutcomeOK or
// OutcomeCheckFailed document carries exactly the result pointer of its step; an
// OutcomeError document carries none.
type Document struct {
	// Schema is the version of the document's form, 1.
	Schema int
	// Step is the subcommand that wrote the document.
	Step Name
	// Outcome is how the run ended; it matches the exit code.
	Outcome Outcome
	// Reason is what the caller acts on for OutcomeError.
	Reason Reason
	// Detail describes an error for people, at most 64 KiB; never used for a decision.
	Detail           string
	CheckTarget      *CheckTargetResult
	Fetch            *FetchResult
	Checkout         *CheckoutResult
	WorktreeCreate   *WorktreeCreateResult
	WorktreeCheck    *WorktreeCheckResult
	WorktreeRemove   *WorktreeRemoveResult
	VerifySubmission *VerifySubmissionResult
	ExportFix        *ExportFixResult
	ChangeSize       *ChangeSizeResult
	LsRemote         *LsRemoteResult
}

// CheckTargetResult is the result of flow-check-target.
type CheckTargetResult struct {
	// Target is the branch checked.
	Target string `json:"target"`
	// Exists reports that the remote has the branch.
	Exists bool `json:"exists"`
	// Commit is the target's remote-tracking ref after the fetch; empty unless Exists.
	Commit string `json:"commit"`
	// Path is the path checked; empty when the request gave none.
	Path string `json:"path"`
	// PathExists reports that Path names an entry of Commit's tree; false when no path was
	// given or the branch does not exist.
	PathExists bool `json:"path_exists"`
}

// FetchResult is the result of flow-fetch.
type FetchResult struct {
	// Targets has one entry per requested target, in the request's order.
	Targets []FetchedTarget `json:"targets"`
}

// FetchedTarget is one target of flow-fetch.
type FetchedTarget struct {
	// Target is the branch fetched.
	Target string `json:"target"`
	// Exists reports that the remote has the branch; when it does not, the remote-tracking
	// ref is left as it was.
	Exists bool `json:"exists"`
	// Commit is the remote-tracking ref after the step and Previous before it; each is empty
	// when the ref is absent.
	Commit   string `json:"commit"`
	Previous string `json:"previous"`
	// Changed reports that Commit differs from Previous.
	Changed bool `json:"changed"`
	// Contains are the requested tips reachable from Commit, in the request's order; empty
	// unless Exists. A tip absent from the repository is on no target.
	Contains []string `json:"contains"`
}

// CheckoutResult is the result of flow-checkout.
type CheckoutResult struct {
	// Target is the branch of the checkout.
	Target string `json:"target"`
	// Path is the shared checkout.
	Path string `json:"path"`
	// Commit is where the checkout now is: the target's remote-tracking ref after the step.
	Commit string `json:"commit"`
	// Fetched reports that the target was fetched. When the fetch failed or the remote has
	// no such branch, git's message went to standard error and the checkout moved to the
	// remote-tracking ref as it was.
	Fetched bool `json:"fetched"`
	// Created reports that the checkout did not exist and the step created it.
	Created bool `json:"created"`
}

// WorktreeCreateResult is the result of flow-worktree-create.
type WorktreeCreateResult struct {
	// Branch is the work branch and Path the worktree.
	Branch string `json:"branch"`
	Path   string `json:"path"`
	// Start is the commit the branch and the worktree are at: the request's start, or the
	// target's tip after the fetch.
	Start string `json:"start"`
	// AlreadyPresent reports that the branch and the worktree were at Start before the step
	// changed anything.
	AlreadyPresent bool `json:"already_present"`
	// Replaced reports that the branch was at the request's Replace and was moved to Start.
	Replaced bool `json:"replaced"`
}

// WorktreeCheckResult is the result of flow-worktree-check.
type WorktreeCheckResult struct {
	// Branch is the work branch and Path the worktree.
	Branch string `json:"branch"`
	Path   string `json:"path"`
	// BranchExists reports that the work branch exists; Tip is its commit, empty when it
	// does not.
	BranchExists bool   `json:"branch_exists"`
	Tip          string `json:"tip"`
	// WorktreeExisted reports that a worktree of the branch was at Path when the step
	// started.
	WorktreeExisted bool `json:"worktree_existed"`
	// Rebuilt reports that the step added the missing worktree from the branch.
	Rebuilt bool `json:"rebuilt"`
}

// WorktreeRemoveResult is the result of flow-worktree-remove. An absent worktree or
// branch counts as removed.
type WorktreeRemoveResult struct {
	// Branch is the work branch and Path the worktree.
	Branch string `json:"branch"`
	Path   string `json:"path"`
	// WorktreeRemoved reports that the step removed a worktree; false when there was none.
	WorktreeRemoved bool `json:"worktree_removed"`
	// BranchDeleted reports that the step deleted the branch; false when it did not exist.
	BranchDeleted bool `json:"branch_deleted"`
}

// VerifySubmissionResult is the result of flow-verify-submission for OutcomeOK and
// OutcomeCheckFailed.
type VerifySubmissionResult struct {
	// Branch is the work branch.
	Branch string `json:"branch"`
	// Start is the request's start and Tip the branch's commit.
	Start string `json:"start"`
	Tip   string `json:"tip"`
	// Commits is the number of commits reachable from Tip and not from Start.
	Commits int `json:"commits"`
	// Problems are the checks that did not pass: empty for OutcomeOK, at least one for
	// OutcomeCheckFailed.
	Problems []Problem `json:"problems"`
	// Dirty are the worktree's paths with uncommitted changes, ignored files excluded, cut
	// at a bound; DirtyTotal is their number.
	Dirty      []string `json:"dirty"`
	DirtyTotal int      `json:"dirty_total"`
	// Size is the change size between Start and Tip; set for OutcomeOK of a submission of
	// commits.
	Size *Size `json:"size"`
	// Export is the file the change was written to; set for OutcomeOK when the request
	// named one.
	Export *ExportFile `json:"export"`
}

// ExportFixResult is the result of flow-export-fix.
type ExportFixResult struct {
	// Export is the file the fixes and the conflict resolution were written to.
	Export ExportFile `json:"export"`
}

// ChangeSizeResult is the result of flow-change-size.
type ChangeSizeResult struct {
	// Size is the change size between the request's base and tip.
	Size Size `json:"size"`
}

// LsRemoteResult is the result of flow-ls-remote.
type LsRemoteResult struct {
	// Refs is the number of refs the remote listed; an empty repository lists none.
	Refs int `json:"refs"`
}

// ExportFile is a file a step wrote.
type ExportFile struct {
	// Path is the file's absolute path.
	Path string `json:"path"`
	// SHA256 is the lowercase hex SHA-256 of the file's content and Bytes its length.
	SHA256 string `json:"sha256"`
	Bytes  int64  `json:"bytes"`
}

// Size is a change size: the number of files that differ and the lines added and deleted
// in each class of file. Every changed file is in exactly one class; a binary file adds
// no lines.
type Size struct {
	Files            int `json:"files"`
	CodeAdded        int `json:"code_added"`
	CodeDeleted      int `json:"code_deleted"`
	TestAdded        int `json:"test_added"`
	TestDeleted      int `json:"test_deleted"`
	DocAdded         int `json:"doc_added"`
	DocDeleted       int `json:"doc_deleted"`
	GeneratedAdded   int `json:"generated_added"`
	GeneratedDeleted int `json:"generated_deleted"`
}

// columns gives each step the outcomes it reports besides OutcomeError and the reasons of
// its error documents.
var columns = map[Name]struct {
	outcomes []Outcome
	reasons  []Reason
}{
	CheckTarget: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonFetchFailed, ReasonObjectError,
	}},
	Fetch: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonFetchFailed, ReasonObjectError,
	}},
	Checkout: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonTargetMissing, ReasonPathOccupied, ReasonCheckoutFailed,
	}},
	WorktreeCreate: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonFetchFailed, ReasonTargetMissing, ReasonObjectError,
		ReasonBranchExists, ReasonPathOccupied, ReasonRefUpdateFailed, ReasonWorktreeFailed,
	}},
	WorktreeCheck: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonPathOccupied, ReasonWorktreeFailed,
	}},
	WorktreeRemove: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonPathOccupied, ReasonWorktreeFailed, ReasonRefDeleteFailed,
	}},
	VerifySubmission: {[]Outcome{OutcomeOK, OutcomeCheckFailed}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonBranchMissing, ReasonWorktreeMissing, ReasonObjectError,
		ReasonStatusFailed, ReasonExportFailed,
	}},
	ExportFix: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonObjectError, ReasonRangeInvalid, ReasonSegmentInvalid,
		ReasonFixNotInSegment, ReasonExportFailed,
	}},
	ChangeSize: {[]Outcome{OutcomeOK}, []Reason{ReasonUsage, ReasonUnsafeConfig, ReasonObjectError}},
	LsRemote:   {[]Outcome{OutcomeOK}, []Reason{ReasonUsage, ReasonUnsafeConfig, ReasonRemoteUnreachable}},
}

var exitCodes = map[Outcome]stepkit.ExitCode{
	OutcomeOK:          stepkit.ExitOK,
	OutcomeError:       stepkit.ExitStepError,
	OutcomeCheckFailed: stepkit.ExitCheckFailed,
}

// ErrNoResult reports that a step's exit code and standard output do not form a result:
// the caller treats the step as ended without one.
var ErrNoResult = errors.New("steps: the step ended without a result")

// Decode reads the result of a run of step from its exit code and standard output. It
// returns an error wrapping ErrNoResult unless the exit code is one of the step's, stdout
// is exactly one JSON object of the step's form followed by nothing but white space, its
// schema is 1, its step is step, its outcome is the one the exit code gives, an error
// document's reason is one of the step's, the document carries the result pointer its
// outcome calls for and no other, and a flow-verify-submission result lists known
// problems, at least one exactly when the outcome is OutcomeCheckFailed.
func Decode(step Name, exitCode int, stdout []byte) (Document, error) {
	cols, known := columns[step]
	if !known {
		return Document{}, noResult("unknown step %q", step)
	}
	var outcome Outcome
	for o, code := range exitCodes {
		if int(code) == exitCode {
			outcome = o
		}
	}
	if outcome == "" || outcome != OutcomeError && !slices.Contains(cols.outcomes, outcome) {
		return Document{}, noResult("exit code %d is not an outcome of %s", exitCode, step)
	}
	if body := bytes.TrimLeft(stdout, jsonSpace); len(body) == 0 || body[0] != '{' {
		return Document{}, noResult("standard output holds no JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(stdout))
	dec.DisallowUnknownFields()
	d, err := decodeWire(step, dec)
	if err != nil {
		return Document{}, noResult("the document does not decode: %v", err)
	}
	if rest := bytes.TrimLeft(stdout[dec.InputOffset():], jsonSpace); len(rest) != 0 {
		return Document{}, noResult("text follows the document")
	}
	switch {
	case d.Schema != schemaVersion:
		return Document{}, noResult("schema %d is not %d", d.Schema, schemaVersion)
	case d.Step != step:
		return Document{}, noResult("the document is of step %q", d.Step)
	case d.Outcome != outcome:
		return Document{}, noResult("outcome %q does not match exit code %d", d.Outcome, exitCode)
	case outcome == OutcomeError && !slices.Contains(cols.reasons, d.Reason):
		return Document{}, noResult("reason %q is not a reason of %s", d.Reason, step)
	case outcome != OutcomeError && (d.Reason != "" || d.Detail != ""):
		return Document{}, noResult("a document with outcome %q carries a reason or detail", outcome)
	case hasResult(d) != (outcome != OutcomeError):
		return Document{}, noResult("the document's result does not match outcome %q", outcome)
	}
	if v := d.VerifySubmission; v != nil {
		for _, p := range v.Problems {
			if !slices.Contains(knownProblems, p) {
				return Document{}, noResult("problem %q is not a problem of %s", p, step)
			}
		}
		if (len(v.Problems) > 0) != (outcome == OutcomeCheckFailed) {
			return Document{}, noResult("a document with outcome %q lists %d problems", outcome, len(v.Problems))
		}
	}
	return d, nil
}

const jsonSpace = " \t\r\n"

func noResult(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrNoResult, fmt.Sprintf(format, args...))
}

// header holds the fields of every document on the wire, where the step's result fields
// sit beside them in the same object.
type header struct {
	Schema  int     `json:"schema"`
	Step    Name    `json:"step"`
	Outcome Outcome `json:"outcome"`
	Reason  Reason  `json:"reason,omitempty"`
	Detail  string  `json:"detail,omitempty"`
}

func (h header) document() Document {
	return Document{Schema: h.Schema, Step: h.Step, Outcome: h.Outcome, Reason: h.Reason, Detail: h.Detail}
}

type (
	checkTargetWire struct {
		header
		*CheckTargetResult
	}
	fetchWire struct {
		header
		*FetchResult
	}
	checkoutWire struct {
		header
		*CheckoutResult
	}
	worktreeCreateWire struct {
		header
		*WorktreeCreateResult
	}
	worktreeCheckWire struct {
		header
		*WorktreeCheckResult
	}
	worktreeRemoveWire struct {
		header
		*WorktreeRemoveResult
	}
	verifySubmissionWire struct {
		header
		*VerifySubmissionResult
	}
	exportFixWire struct {
		header
		*ExportFixResult
	}
	changeSizeWire struct {
		header
		*ChangeSizeResult
	}
	lsRemoteWire struct {
		header
		*LsRemoteResult
	}
)

// encodeDocument returns d's wire form: one JSON object with the result fields beside the
// common ones, followed by a newline.
func encodeDocument(d Document) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(wireOf(d)); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func wireOf(d Document) any {
	h := header{Schema: d.Schema, Step: d.Step, Outcome: d.Outcome, Reason: d.Reason, Detail: d.Detail}
	switch d.Step {
	case CheckTarget:
		return checkTargetWire{h, d.CheckTarget}
	case Fetch:
		return fetchWire{h, d.Fetch}
	case Checkout:
		return checkoutWire{h, d.Checkout}
	case WorktreeCreate:
		return worktreeCreateWire{h, d.WorktreeCreate}
	case WorktreeCheck:
		return worktreeCheckWire{h, d.WorktreeCheck}
	case WorktreeRemove:
		return worktreeRemoveWire{h, d.WorktreeRemove}
	case VerifySubmission:
		return verifySubmissionWire{h, d.VerifySubmission}
	case ExportFix:
		return exportFixWire{h, d.ExportFix}
	case ChangeSize:
		return changeSizeWire{h, d.ChangeSize}
	case LsRemote:
		return lsRemoteWire{h, d.LsRemote}
	}
	return h
}

// decodeWire decodes one document of a step that columns knows.
func decodeWire(step Name, dec *json.Decoder) (Document, error) {
	var d Document
	var err error
	switch step {
	case CheckTarget:
		var w checkTargetWire
		err = dec.Decode(&w)
		d, d.CheckTarget = w.document(), w.CheckTargetResult
	case Fetch:
		var w fetchWire
		err = dec.Decode(&w)
		d, d.Fetch = w.document(), w.FetchResult
	case Checkout:
		var w checkoutWire
		err = dec.Decode(&w)
		d, d.Checkout = w.document(), w.CheckoutResult
	case WorktreeCreate:
		var w worktreeCreateWire
		err = dec.Decode(&w)
		d, d.WorktreeCreate = w.document(), w.WorktreeCreateResult
	case WorktreeCheck:
		var w worktreeCheckWire
		err = dec.Decode(&w)
		d, d.WorktreeCheck = w.document(), w.WorktreeCheckResult
	case WorktreeRemove:
		var w worktreeRemoveWire
		err = dec.Decode(&w)
		d, d.WorktreeRemove = w.document(), w.WorktreeRemoveResult
	case VerifySubmission:
		var w verifySubmissionWire
		err = dec.Decode(&w)
		d, d.VerifySubmission = w.document(), w.VerifySubmissionResult
	case ExportFix:
		var w exportFixWire
		err = dec.Decode(&w)
		d, d.ExportFix = w.document(), w.ExportFixResult
	case ChangeSize:
		var w changeSizeWire
		err = dec.Decode(&w)
		d, d.ChangeSize = w.document(), w.ChangeSizeResult
	default:
		var w lsRemoteWire
		err = dec.Decode(&w)
		d, d.LsRemote = w.document(), w.LsRemoteResult
	}
	return d, err
}

func hasResult(d Document) bool {
	return d.CheckTarget != nil || d.Fetch != nil || d.Checkout != nil || d.WorktreeCreate != nil ||
		d.WorktreeCheck != nil || d.WorktreeRemove != nil || d.VerifySubmission != nil ||
		d.ExportFix != nil || d.ChangeSize != nil || d.LsRemote != nil
}
