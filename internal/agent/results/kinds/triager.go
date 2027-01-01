package kinds

import "github.com/wangzw/deepflow/internal/base/ids"

// The result kinds of a triager session.
const (
	KindTriagerAccept       Name = "triager.accept"
	KindTriagerRecommend    Name = "triager.recommend"
	KindTriagerExisting     Name = "triager.existing"
	KindTriagerDecline      Name = "triager.decline"
	KindTriagerInsufficient Name = "triager.insufficient"
)

// TriagerAccept accepts a report as a task, relying on Grant.
type TriagerAccept struct {
	Envelope
	Scope        string `json:"scope"`
	DoneCriteria string `json:"done_criteria"`
	TargetBranch string `json:"target_branch"`
	Grant        string `json:"grant"`
}

// TriagerRecommend recommends accepting a report as a task without a grant.
type TriagerRecommend struct {
	Envelope
	Scope        string `json:"scope"`
	DoneCriteria string `json:"done_criteria"`
	TargetBranch string `json:"target_branch"`
}

// TriagerExisting answers that an existing item already covers the report.
type TriagerExisting struct {
	Envelope
	Item ids.ItemID `json:"item"`
}

// TriagerDecline declines a report, with the reason.
type TriagerDecline struct {
	Envelope
	Reason string `json:"reason"`
}

// TriagerInsufficient answers that the report lacks what a decision needs.
type TriagerInsufficient struct {
	Envelope
	Missing []string `json:"missing"`
}

// ResultKind returns KindTriagerAccept.
func (*TriagerAccept) ResultKind() Name { return KindTriagerAccept }

// ResultKind returns KindTriagerRecommend.
func (*TriagerRecommend) ResultKind() Name { return KindTriagerRecommend }

// ResultKind returns KindTriagerExisting.
func (*TriagerExisting) ResultKind() Name { return KindTriagerExisting }

// ResultKind returns KindTriagerDecline.
func (*TriagerDecline) ResultKind() Name { return KindTriagerDecline }

// ResultKind returns KindTriagerInsufficient.
func (*TriagerInsufficient) ResultKind() Name { return KindTriagerInsufficient }

var (
	_ = registerKind[TriagerAccept](KindTriagerAccept, repliesOptional)
	_ = registerKind[TriagerRecommend](KindTriagerRecommend, repliesOptional)
	_ = registerKind[TriagerExisting](KindTriagerExisting, repliesOptional)
	_ = registerKind[TriagerDecline](KindTriagerDecline, repliesOptional)
	_ = registerKind[TriagerInsufficient](KindTriagerInsufficient, repliesOptional)

	_ = declareRules[TriagerInsufficient](atLeastOne("missing"))
)
