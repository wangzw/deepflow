package porttest

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// External is a programmable port.External. ChangesAppended is called without
// a tenant check; while ChangesAppendedFunc is unset it returns a waiter whose
// ChangeSeq is 0 and whose WaitChange blocks until ctx ends and returns
// ctx.Err().
type External struct {
	RegisterFunc        func(ctx context.Context, dir string) (port.Registration, error)
	ConfirmFunc         func(ctx context.Context, project ids.ProjectID) error
	WithdrawFunc        func(ctx context.Context, project ids.ProjectID) error
	SetObservationFunc  func(ctx context.Context, project ids.ProjectID, interval time.Duration) error
	ProjectFunc         func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error)
	RemoteURLFunc       func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
	ChangesAppendedFunc func() changeseq.Waiter
	ChangesFunc         func(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.ExternalChange, error)
	IssueStatesFunc     func(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.IssueState, error)
	OpenIssueFunc       func(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, item ids.ItemID, title, body string) (port.IssueRef, error)
	CloseIssueFunc      func(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue port.IssueRef, reason port.CloseReason) error
	ReopenIssueFunc     func(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue port.IssueRef) error
	LinkSubIssueFunc    func(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child port.IssueRef) error
	UnlinkSubIssueFunc  func(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child port.IssueRef) error

	rec recorder
}

var _ port.External = (*External)(nil)

// Calls returns every call so far in order, failed ones included.
func (x *External) Calls() []Call { return x.rec.snapshot() }

// Register implements port.External.
func (x *External) Register(ctx context.Context, dir string) (port.Registration, error) {
	f := x.RegisterFunc
	if err := x.rec.enter(ctx, "Register", nil, f != nil, dir); err != nil {
		return port.Registration{}, err
	}
	return f(ctx, dir)
}

// Confirm implements port.External.
func (x *External) Confirm(ctx context.Context, project ids.ProjectID) error {
	f := x.ConfirmFunc
	if err := x.rec.enter(ctx, "Confirm", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}

// Withdraw implements port.External.
func (x *External) Withdraw(ctx context.Context, project ids.ProjectID) error {
	f := x.WithdrawFunc
	if err := x.rec.enter(ctx, "Withdraw", nil, f != nil, project); err != nil {
		return err
	}
	return f(ctx, project)
}

// SetObservation implements port.External.
func (x *External) SetObservation(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	f := x.SetObservationFunc
	if err := x.rec.enter(ctx, "SetObservation", nil, f != nil, project, interval); err != nil {
		return err
	}
	return f(ctx, project, interval)
}

// Project implements port.External.
func (x *External) Project(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (port.ProjectInfo, error) {
	f := x.ProjectFunc
	if err := x.rec.enter(ctx, "Project", tx, f != nil, project); err != nil {
		return port.ProjectInfo{}, err
	}
	return f(ctx, tx, project)
}

// RemoteURL implements port.External.
func (x *External) RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error) {
	f := x.RemoteURLFunc
	if err := x.rec.enter(ctx, "RemoteURL", tx, f != nil, project); err != nil {
		return "", err
	}
	return f(ctx, tx, project)
}

// ChangesAppended implements port.External.
func (x *External) ChangesAppended() changeseq.Waiter {
	f := x.ChangesAppendedFunc
	x.rec.record("ChangesAppended", nil, nil)
	if f == nil {
		return idleWaiter{}
	}
	return f()
}

// Changes implements port.External.
func (x *External) Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.ExternalChange, error) {
	f := x.ChangesFunc
	if err := x.rec.enter(ctx, "Changes", tx, f != nil, project, after, limit); err != nil {
		return nil, err
	}
	return f(ctx, tx, project, after, limit)
}

// IssueStates implements port.External.
func (x *External) IssueStates(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.IssueState, error) {
	f := x.IssueStatesFunc
	if err := x.rec.enter(ctx, "IssueStates", tx, f != nil, project); err != nil {
		return nil, err
	}
	return f(ctx, tx, project)
}

// OpenIssue implements port.External.
func (x *External) OpenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, item ids.ItemID, title, body string) (port.IssueRef, error) {
	f := x.OpenIssueFunc
	if err := x.rec.enter(ctx, "OpenIssue", nil, f != nil, key, project, item, title, body); err != nil {
		return port.IssueRef{}, err
	}
	return f(ctx, key, project, item, title, body)
}

// CloseIssue implements port.External.
func (x *External) CloseIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue port.IssueRef, reason port.CloseReason) error {
	f := x.CloseIssueFunc
	if err := x.rec.enter(ctx, "CloseIssue", nil, f != nil, key, project, issue, reason); err != nil {
		return err
	}
	return f(ctx, key, project, issue, reason)
}

// ReopenIssue implements port.External.
func (x *External) ReopenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue port.IssueRef) error {
	f := x.ReopenIssueFunc
	if err := x.rec.enter(ctx, "ReopenIssue", nil, f != nil, key, project, issue); err != nil {
		return err
	}
	return f(ctx, key, project, issue)
}

// LinkSubIssue implements port.External.
func (x *External) LinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child port.IssueRef) error {
	f := x.LinkSubIssueFunc
	if err := x.rec.enter(ctx, "LinkSubIssue", nil, f != nil, key, project, parent, child); err != nil {
		return err
	}
	return f(ctx, key, project, parent, child)
}

// UnlinkSubIssue implements port.External.
func (x *External) UnlinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child port.IssueRef) error {
	f := x.UnlinkSubIssueFunc
	if err := x.rec.enter(ctx, "UnlinkSubIssue", nil, f != nil, key, project, parent, child); err != nil {
		return err
	}
	return f(ctx, key, project, parent, child)
}
