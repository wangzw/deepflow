package porttest

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/port"
)

// External is a fake port.External. It is safe for concurrent use.
type External struct {
	ProjectFunc           func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error)
	BranchLinkFunc        func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error)
	StartCheckFunc        func(ctx context.Context, req port.StartCheckRequest) (train.CheckRequestRef, error)
	SegmentConclusionFunc func(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, head train.Commit, target string) (port.Conclusion, error)
	TipConclusionFunc     func(ctx context.Context, project ids.ProjectID, target string, tip train.Commit) (port.Conclusion, error)
	RetryCheckFunc        func(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error
	RetryTipCheckFunc     func(ctx context.Context, project ids.ProjectID, target string, tip train.Commit, key ids.IdempotencyKey) error
	CancelCheckFunc       func(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error
	CloseCheckRequestFunc func(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error
	CheckCapacityFunc     func(ctx context.Context, project ids.ProjectID) (port.Capacity, error)
	BranchTipFunc         func(ctx context.Context, project ids.ProjectID, branch string) (port.Tip, error)
	ContainsCommitFunc    func(ctx context.Context, project ids.ProjectID, branch string, commit train.Commit) (bool, error)
	FastForwardFunc       func(ctx context.Context, req port.FastForwardRequest) (port.FastForwardResult, error)
	DeleteBranchFunc      func(ctx context.Context, project ids.ProjectID, branch string, key ids.IdempotencyKey) error

	rec recorder
}

var _ port.External = (*External)(nil)

// Calls returns every call so far, in order.
func (e *External) Calls() []Call { return e.rec.snapshot() }

// Project implements port.External.
func (e *External) Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error) {
	e.rec.record("Project", project)
	if e.ProjectFunc == nil {
		return port.ProjectInfo{}, notScripted("Project")
	}
	return e.ProjectFunc(ctx, tx, project)
}

// BranchLink implements port.External.
func (e *External) BranchLink(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error) {
	e.rec.record("BranchLink", project, branch)
	if e.BranchLinkFunc == nil {
		return "", notScripted("BranchLink")
	}
	return e.BranchLinkFunc(ctx, tx, project, branch)
}

// StartCheck implements port.External.
func (e *External) StartCheck(ctx context.Context, req port.StartCheckRequest) (train.CheckRequestRef, error) {
	e.rec.record("StartCheck", req)
	if e.StartCheckFunc == nil {
		return train.CheckRequestRef{}, notScripted("StartCheck")
	}
	return e.StartCheckFunc(ctx, req)
}

// SegmentConclusion implements port.External.
func (e *External) SegmentConclusion(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, head train.Commit, target string) (port.Conclusion, error) {
	e.rec.record("SegmentConclusion", project, ref, head, target)
	if e.SegmentConclusionFunc == nil {
		return port.Conclusion{}, notScripted("SegmentConclusion")
	}
	return e.SegmentConclusionFunc(ctx, project, ref, head, target)
}

// TipConclusion implements port.External.
func (e *External) TipConclusion(ctx context.Context, project ids.ProjectID, target string, tip train.Commit) (port.Conclusion, error) {
	e.rec.record("TipConclusion", project, target, tip)
	if e.TipConclusionFunc == nil {
		return port.Conclusion{}, notScripted("TipConclusion")
	}
	return e.TipConclusionFunc(ctx, project, target, tip)
}

// RetryCheck implements port.External.
func (e *External) RetryCheck(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error {
	e.rec.record("RetryCheck", project, ref, key)
	if e.RetryCheckFunc == nil {
		return notScripted("RetryCheck")
	}
	return e.RetryCheckFunc(ctx, project, ref, key)
}

// RetryTipCheck implements port.External.
func (e *External) RetryTipCheck(ctx context.Context, project ids.ProjectID, target string, tip train.Commit, key ids.IdempotencyKey) error {
	e.rec.record("RetryTipCheck", project, target, tip, key)
	if e.RetryTipCheckFunc == nil {
		return notScripted("RetryTipCheck")
	}
	return e.RetryTipCheckFunc(ctx, project, target, tip, key)
}

// CancelCheck implements port.External.
func (e *External) CancelCheck(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error {
	e.rec.record("CancelCheck", project, ref, key)
	if e.CancelCheckFunc == nil {
		return notScripted("CancelCheck")
	}
	return e.CancelCheckFunc(ctx, project, ref, key)
}

// CloseCheckRequest implements port.External.
func (e *External) CloseCheckRequest(ctx context.Context, project ids.ProjectID, ref train.CheckRequestRef, key ids.IdempotencyKey) error {
	e.rec.record("CloseCheckRequest", project, ref, key)
	if e.CloseCheckRequestFunc == nil {
		return notScripted("CloseCheckRequest")
	}
	return e.CloseCheckRequestFunc(ctx, project, ref, key)
}

// CheckCapacity implements port.External.
func (e *External) CheckCapacity(ctx context.Context, project ids.ProjectID) (port.Capacity, error) {
	e.rec.record("CheckCapacity", project)
	if e.CheckCapacityFunc == nil {
		return port.Capacity{}, notScripted("CheckCapacity")
	}
	return e.CheckCapacityFunc(ctx, project)
}

// BranchTip implements port.External.
func (e *External) BranchTip(ctx context.Context, project ids.ProjectID, branch string) (port.Tip, error) {
	e.rec.record("BranchTip", project, branch)
	if e.BranchTipFunc == nil {
		return port.Tip{}, notScripted("BranchTip")
	}
	return e.BranchTipFunc(ctx, project, branch)
}

// ContainsCommit implements port.External.
func (e *External) ContainsCommit(ctx context.Context, project ids.ProjectID, branch string, commit train.Commit) (bool, error) {
	e.rec.record("ContainsCommit", project, branch, commit)
	if e.ContainsCommitFunc == nil {
		return false, notScripted("ContainsCommit")
	}
	return e.ContainsCommitFunc(ctx, project, branch, commit)
}

// FastForward implements port.External.
func (e *External) FastForward(ctx context.Context, req port.FastForwardRequest) (port.FastForwardResult, error) {
	e.rec.record("FastForward", req)
	if e.FastForwardFunc == nil {
		return "", notScripted("FastForward")
	}
	return e.FastForwardFunc(ctx, req)
}

// DeleteBranch implements port.External.
func (e *External) DeleteBranch(ctx context.Context, project ids.ProjectID, branch string, key ids.IdempotencyKey) error {
	e.rec.record("DeleteBranch", project, branch, key)
	if e.DeleteBranchFunc == nil {
		return notScripted("DeleteBranch")
	}
	return e.DeleteBranchFunc(ctx, project, branch, key)
}
