package forge

import (
	"context"
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// Writer changes a forge.
type Writer interface {
	// Apply sends the operation once. StartCheck reuses an existing request
	// for the branch and target. The retry kinds re-run the failed part of
	// the checks and send nothing when none is left; retry-branch-check
	// does so for every run of Head on Branch that completed without
	// passing.
	Apply(ctx context.Context, repo Repo, op Op) (Outcome, error)

	// Verify looks at the forge to see whether op took effect. A nil sent
	// asks before the first send: the current state and, for the retry
	// kinds, the current re-run count. A non-nil sent asks after a send
	// without result. Per kind:
	//
	//   - open-issue waits until 15 s after sent.At, looks the marker up with
	//     Fresh lists from 5 minutes before, keeps the earliest issue and
	//     closes the others.
	//   - start-check finds the request by branch and target, open or
	//     closed, and gives external.ErrMismatch when its head differs.
	//   - fast-forward is applied when the head is Next, not applied when
	//     it is Expected, and applied with outcome head-moved otherwise.
	//   - retry-check and retry-branch-check are applied when the re-run
	//     count exceeds sent.Reruns; with a nil sent they are applied when
	//     nothing is left to re-run.
	//   - the others compare the current state with the required one.
	Verify(ctx context.Context, repo Repo, op Op, sent *Sent) (Verdict, error)
}

// OpKind is the kind of a write operation.
type OpKind string

// The operation kinds.
const (
	OpOpenIssue         OpKind = "open-issue"
	OpCloseIssue        OpKind = "close-issue"
	OpReopenIssue       OpKind = "reopen-issue"
	OpLinkSubIssue      OpKind = "link-sub-issue"
	OpUnlinkSubIssue    OpKind = "unlink-sub-issue"
	OpStartCheck        OpKind = "start-check"
	OpRetryCheck        OpKind = "retry-check"
	OpRetryBranchCheck  OpKind = "retry-branch-check"
	OpCancelCheck       OpKind = "cancel-check"
	OpCloseCheckRequest OpKind = "close-check-request"
	OpFastForward       OpKind = "fast-forward"
	OpDeleteBranch      OpKind = "delete-branch"
)

// Valid reports whether k is one of the listed kinds.
func (k OpKind) Valid() bool {
	switch k {
	case OpOpenIssue, OpCloseIssue, OpReopenIssue, OpLinkSubIssue,
		OpUnlinkSubIssue, OpStartCheck, OpRetryCheck, OpRetryBranchCheck,
		OpCancelCheck, OpCloseCheckRequest, OpFastForward, OpDeleteBranch:
		return true
	}
	return false
}

// Op is a write operation. Only the fields of its Kind are set.
type Op struct {
	Kind     OpKind
	Item     ids.ItemID
	Title    string
	Body     string
	Issue    external.IssueRef
	Parent   external.IssueRef
	Child    external.IssueRef
	Reason   external.CloseReason
	Branch   string
	Target   string
	Head     string
	Expected string
	Next     string
	Request  external.CheckRequestRef
}

// Outcome is what Apply returns.
type Outcome struct {
	// Issue is set by open-issue.
	Issue external.IssueRef
	// Request is set by start-check.
	Request external.CheckRequestRef
	// FastForward is set by fast-forward.
	FastForward external.FastForwardResult
}

// Sent describes an earlier send of an operation.
type Sent struct {
	// At is when the operation was sent.
	At time.Time
	// Reruns is the re-run count before a retry kind was sent.
	Reruns int
}

// Verdict is the result of Verify.
type Verdict struct {
	// Applied is true when the operation took effect.
	Applied bool
	// Outcome is what the forge shows of the operation.
	Outcome Outcome
	// Reruns is the current re-run count, set for the retry kinds.
	Reruns int
}

// fieldSet names the fields of Op that a kind uses.
type fieldSet struct {
	required, optional []string
}

var opFields = map[OpKind]fieldSet{
	OpOpenIssue:         {required: []string{"Item", "Title"}, optional: []string{"Body"}},
	OpCloseIssue:        {required: []string{"Issue", "Reason"}},
	OpReopenIssue:       {required: []string{"Issue"}},
	OpLinkSubIssue:      {required: []string{"Parent", "Child"}},
	OpUnlinkSubIssue:    {required: []string{"Parent", "Child"}},
	OpStartCheck:        {required: []string{"Branch", "Target", "Head"}},
	OpRetryCheck:        {required: []string{"Request"}},
	OpRetryBranchCheck:  {required: []string{"Branch", "Head"}},
	OpCancelCheck:       {required: []string{"Request"}},
	OpCloseCheckRequest: {required: []string{"Request"}},
	OpFastForward:       {required: []string{"Branch", "Expected", "Next"}},
	OpDeleteBranch:      {required: []string{"Branch"}},
}

// opFieldOrder is the order in which Validate examines fields.
var opFieldOrder = []string{
	"Item", "Title", "Body", "Issue", "Parent", "Child", "Reason", "Branch",
	"Target", "Head", "Expected", "Next", "Request",
}

func (o Op) isSet(field string) bool {
	switch field {
	case "Item":
		return o.Item != ""
	case "Title":
		return o.Title != ""
	case "Body":
		return o.Body != ""
	case "Issue":
		return o.Issue != (external.IssueRef{})
	case "Parent":
		return o.Parent != (external.IssueRef{})
	case "Child":
		return o.Child != (external.IssueRef{})
	case "Reason":
		return o.Reason != ""
	case "Branch":
		return o.Branch != ""
	case "Target":
		return o.Target != ""
	case "Head":
		return o.Head != ""
	case "Expected":
		return o.Expected != ""
	case "Next":
		return o.Next != ""
	case "Request":
		return o.Request != (external.CheckRequestRef{})
	}
	return false
}

// Validate checks that the required fields of the kind are non-empty and
// every field the kind does not use is zero. The error wraps
// external.ErrInvalid and names the first offending field. Body of
// open-issue may be empty.
func (o Op) Validate() error {
	fs, ok := opFields[o.Kind]
	if !ok {
		return fmt.Errorf("%w: unknown operation kind %q", external.ErrInvalid, string(o.Kind))
	}
	used := make(map[string]bool, len(fs.required)+len(fs.optional))
	for _, f := range fs.required {
		used[f] = true
	}
	for _, f := range fs.optional {
		used[f] = true
	}
	for _, f := range opFieldOrder {
		if !used[f] && o.isSet(f) {
			return fmt.Errorf("%w: field %s is not used by %s", external.ErrInvalid, f, o.Kind)
		}
	}
	for _, f := range fs.required {
		if !o.isSet(f) {
			return fmt.Errorf("%w: field %s is required by %s", external.ErrInvalid, f, o.Kind)
		}
	}
	return nil
}
