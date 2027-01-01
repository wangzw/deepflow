package kinds

import "github.com/wangzw/deepflow/internal/base/ids"

// The result kinds of a reviewer session.
const (
	KindReviewerApprove        Name = "reviewer.approve"
	KindReviewerReturn         Name = "reviewer.return"
	KindReviewerRereviewPass   Name = "reviewer.rereview_pass"
	KindReviewerRereviewReturn Name = "reviewer.rereview_return"
	KindReviewerFixPass        Name = "reviewer.fix_pass" //nolint:gosec // G101: a result kind name, not a credential
	KindReviewerFixFail        Name = "reviewer.fix_fail"
)

// IssueOwner tells whose problem a review issue is.
type IssueOwner string

// The owners of a review issue.
const (
	IssueOwnerImplementation IssueOwner = "implementation"
	IssueOwnerPlan           IssueOwner = "plan"
	IssueOwnerOtherUnits     IssueOwner = "other_units"
)

// Values returns the values of IssueOwner.
func (IssueOwner) Values() []string { return []string{"implementation", "plan", "other_units"} }

// Issue is a problem a review found. ID is a label the reviewer assigns, unique
// within the list that holds the issue.
type Issue struct {
	ID    string     `json:"id"`
	Owner IssueOwner `json:"owner"`
	Text  string     `json:"text"`
}

// ReviewerApprove approves a submission.
type ReviewerApprove struct {
	Envelope
	Submission ids.SubmissionID `json:"submission"`
}

// ReviewerReturn returns a submission with issues.
type ReviewerReturn struct {
	Envelope
	Submission ids.SubmissionID `json:"submission"`
	Issues     []Issue          `json:"issues"`
}

// ReviewerRereviewPass passes a submission on a second review.
type ReviewerRereviewPass struct {
	Envelope
	Submission ids.SubmissionID `json:"submission"`
}

// ReviewerRereviewReturn returns a submission with issues on a second review.
type ReviewerRereviewReturn struct {
	Envelope
	Submission ids.SubmissionID `json:"submission"`
	Issues     []Issue          `json:"issues"`
}

// ReviewerFixPass judges that the fix answering a merge train report is sound.
type ReviewerFixPass struct {
	Envelope
	Report int64  `json:"report"`
	Reason string `json:"reason"`
}

// ReviewerFixFail judges that the fix answering a merge train report is not
// sound.
type ReviewerFixFail struct {
	Envelope
	Report int64  `json:"report"`
	Reason string `json:"reason"`
}

// ResultKind returns KindReviewerApprove.
func (*ReviewerApprove) ResultKind() Name { return KindReviewerApprove }

// ResultKind returns KindReviewerReturn.
func (*ReviewerReturn) ResultKind() Name { return KindReviewerReturn }

// ResultKind returns KindReviewerRereviewPass.
func (*ReviewerRereviewPass) ResultKind() Name { return KindReviewerRereviewPass }

// ResultKind returns KindReviewerRereviewReturn.
func (*ReviewerRereviewReturn) ResultKind() Name { return KindReviewerRereviewReturn }

// ResultKind returns KindReviewerFixPass.
func (*ReviewerFixPass) ResultKind() Name { return KindReviewerFixPass }

// ResultKind returns KindReviewerFixFail.
func (*ReviewerFixFail) ResultKind() Name { return KindReviewerFixFail }

func (r *ReviewerReturn) checkDuplicates() error { return checkIssueIDs(r.Issues) }

func (r *ReviewerRereviewReturn) checkDuplicates() error { return checkIssueIDs(r.Issues) }

func checkIssueIDs(issues []Issue) error {
	seen := newUniqueValues("id")
	for i, is := range issues {
		if err := seen.add(is.ID, pointer("", "issues", i, "id")); err != nil {
			return err
		}
	}
	return nil
}

var (
	_ = registerKind[ReviewerApprove](KindReviewerApprove, repliesOptional)
	_ = registerKind[ReviewerReturn](KindReviewerReturn, repliesOptional)
	_ = registerKind[ReviewerRereviewPass](KindReviewerRereviewPass, repliesOptional)
	_ = registerKind[ReviewerRereviewReturn](KindReviewerRereviewReturn, repliesOptional)
	_ = registerKind[ReviewerFixPass](KindReviewerFixPass, repliesOptional)
	_ = registerKind[ReviewerFixFail](KindReviewerFixFail, repliesOptional)

	_ = declareRules[ReviewerReturn](atLeastOne("issues"))
	_ = declareRules[ReviewerRereviewReturn](atLeastOne("issues"))
	_ = declareRules[ReviewerFixPass](positive("report"))
	_ = declareRules[ReviewerFixFail](positive("report"))
)
