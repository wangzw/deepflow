package writes

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

var _ external.Issues = (*Service)(nil)

// OpenIssue opens an issue for item, or returns the one already recorded for
// it. An earlier key of the item whose send has no result is verified first.
func (s *Service) OpenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, item ids.ItemID, title, body string) (external.IssueRef, error) {
	out, err := s.write(ctx, write{
		key:        key,
		project:    project,
		op:         forge.Op{Kind: forge.OpOpenIssue, Item: item, Title: title, Body: body},
		known:      s.recordedIssue(project, item),
		beforeSend: s.pendingOpens(project, item, key),
	})
	if err != nil {
		return external.IssueRef{}, err
	}
	return out.Issue, nil
}

// CloseIssue leaves issue closed as reason says.
func (s *Service) CloseIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue external.IssueRef, reason external.CloseReason) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpCloseIssue, Issue: issue, Reason: reason})
}

// ReopenIssue leaves issue open.
func (s *Service) ReopenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue external.IssueRef) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpReopenIssue, Issue: issue})
}

// LinkSubIssue makes child a sub-issue of parent.
func (s *Service) LinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child external.IssueRef) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpLinkSubIssue, Parent: parent, Child: child})
}

// UnlinkSubIssue makes child no longer a sub-issue of parent.
func (s *Service) UnlinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child external.IssueRef) error {
	return s.writeOnly(ctx, key, project, forge.Op{Kind: forge.OpUnlinkSubIssue, Parent: parent, Child: child})
}

// writeOnly runs a write whose outcome carries nothing for the caller.
func (s *Service) writeOnly(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, op forge.Op) error {
	_, err := s.write(ctx, write{key: key, project: project, op: op})
	return err
}

// recordedIssue ends an open-issue write with the issue already recorded for
// the item.
func (s *Service) recordedIssue(project ids.ProjectID, item ids.ItemID) step {
	return func(ctx context.Context, _ target) (forge.Outcome, bool, error) {
		ref, ok, err := s.store.IssueOf(ctx, project, item)
		if err != nil || !ok {
			return forge.Outcome{}, false, err
		}
		return forge.Outcome{Issue: ref}, true, nil
	}
}

// pendingOpens verifies every open-issue record of the item under another key
// that was sent without result. One that took effect ends the write with its
// issue, and both records succeed; one that did not becomes failed. A Verify
// error gives an error wrapping external.ErrUnknown and leaves this key
// unrecorded.
func (s *Service) pendingOpens(project ids.ProjectID, item ids.ItemID, own ids.IdempotencyKey) step {
	return func(ctx context.Context, t target) (forge.Outcome, bool, error) {
		pending, err := s.store.PendingOpens(ctx, project, item)
		if err != nil {
			return forge.Outcome{}, false, err
		}
		for _, rec := range pending {
			if rec.Key == own {
				continue
			}
			sent := rec.Sent
			v, err := t.forge.Verify(ctx, t.repo, rec.Op, &sent)
			if err != nil {
				return forge.Outcome{}, false, unknown(err)
			}
			if v.Applied {
				out, err := s.succeed(ctx, rec, v.Outcome, true)
				return out, err == nil, err
			}
			cause := notApplied(rec.Key)
			rec.State = StateFailed
			rec.Failure = external.CauseOf(cause)
			rec.Text = cause.Error()
			if err := s.commit(ctx, rec, true); err != nil {
				return forge.Outcome{}, false, err
			}
		}
		return forge.Outcome{}, false, nil
	}
}
