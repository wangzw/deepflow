package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ledgerAdapter is port.Ledger over ledger. It registers a run's writes with
// the run as registrant: Decision takes that registrant to mean agent's
// decision tool.
type ledgerAdapter struct {
	writer ledger.SessionWriter
	reader ledger.Reader
}

var _ port.Ledger = (*ledgerAdapter)(nil)

func (a *ledgerAdapter) Item(ctx context.Context, tx *gorm.DB, id ids.ItemID) (port.ItemInfo, error) {
	items, err := a.reader.Items(ctx, tx, []ids.ItemID{id})
	if err != nil {
		return port.ItemInfo{}, ledgerError("read item", err, port.ErrUnknownItem)
	}
	if len(items) != 1 {
		return port.ItemInfo{}, errors.New("read item: ledger answered another number of items")
	}
	it := items[0]
	info := port.ItemInfo{ID: it.ID, Project: it.Project, Task: it.Task}
	switch it.Kind {
	case ledger.ItemTask:
		info.Kind = port.ItemTask
	case ledger.ItemUnit:
		info.Kind, info.Unit = port.ItemUnit, it.ID
	case ledger.ItemWorkItem:
		info.Kind, info.Unit = port.ItemWorkItem, it.Parent
	default:
		return port.ItemInfo{}, errors.New("read item: unknown item kind")
	}
	return info, nil
}

func (a *ledgerAdapter) RecordWorkItem(ctx context.Context, tx *gorm.DB, r port.WorkItemReport) (bool, error) {
	kind := ledger.EventStarted
	switch r.Event {
	case port.WorkItemStarted:
	case port.WorkItemCompleted:
		kind = ledger.EventCompleted
	default:
		return false, fmt.Errorf("%w: unknown work item event %q", agent.ErrInvalidRequest, r.Event)
	}
	res, err := a.writer.ReportWorkItem(ctx, tx, ledger.WorkItemInput{Item: r.Item, Kind: kind, Run: r.Run})
	if err != nil {
		return false, ledgerError("report work item", err, port.ErrUnknownItem)
	}
	return res.Duplicate, nil
}

func (a *ledgerAdapter) RecordDecision(ctx context.Context, tx *gorm.DB, d port.DecisionInput) (ids.DecisionID, bool, error) {
	res, err := a.writer.RecordDecision(ctx, tx, ledger.DecisionInput{
		Project: d.Project, Item: d.Item, Source: ledger.DecisionSourceSession,
		Question: d.Question, Options: d.Options, Choice: d.Choice, Rationale: d.Rationale, Undo: d.Undo,
		Basis: ledgerBasis(d.Basis), RejectedIssues: d.RejectedIssues, SessionRuns: d.SessionRuns, By: runRegistrant(d.Run, ""),
	})
	if err != nil {
		return "", false, ledgerError("record decision", err, port.ErrUnknownItem)
	}
	return res.Decision, res.Duplicate, nil
}

func (a *ledgerAdapter) Decision(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (port.DecisionRecord, error) {
	d, err := a.decision(ctx, tx, id)
	switch {
	case err != nil:
		return port.DecisionRecord{}, err
	case d.By.Registrant.Kind == ledger.RegistrantKindRun:
		return port.DecisionRecord{Run: d.By.Registrant.Run, RegisteredByTool: true}, nil
	case d.By.Cause.Kind == ledger.CauseKindRun:
		return port.DecisionRecord{Run: d.By.Cause.Run}, nil
	}
	return port.DecisionRecord{}, nil
}

// CorrectDecision sends only the fields that differ from the recorded ones.
// Ledger corrects neither rejected issues nor a basis's removal, so other
// rejected issues or a dropped basis are refused; no rejected issues keeps
// the recorded ones.
func (a *ledgerAdapter) CorrectDecision(ctx context.Context, tx *gorm.DB, c port.DecisionCorrection) error {
	d, err := a.decision(ctx, tx, c.Decision)
	if err != nil {
		return err
	}
	in := c.Content
	switch {
	case len(in.RejectedIssues) > 0 && !slices.Equal(in.RejectedIssues, d.RejectedIssues):
		return fmt.Errorf("%w: the rejected issues of a decision cannot be corrected", agent.ErrInvalidRequest)
	case in.Basis == nil && d.Basis != nil:
		return fmt.Errorf("%w: the basis of a decision cannot be removed", agent.ErrInvalidRequest)
	}
	var fix ledger.DecisionFix
	if in.Question != d.Question {
		fix.Question = &in.Question
	}
	if !slices.Equal(in.Options, d.Options) {
		fix.Options = append([]string{}, in.Options...)
	}
	if in.Choice != d.Choice {
		fix.Choice = &in.Choice
	}
	if in.Rationale != d.Rationale {
		fix.Rationale = &in.Rationale
	}
	if in.Undo != d.Undo {
		fix.Undo = &in.Undo
	}
	if b := ledgerBasis(in.Basis); b != nil && (d.Basis == nil || *b != *d.Basis) {
		fix.Basis = b
	}
	_, err = a.writer.Correct(ctx, tx, ledger.CorrectionInput{Decision: c.Decision, DecisionFix: &fix, By: runRegistrant(c.Run, c.Reason)})
	return ledgerError("correct decision", err, port.ErrUnknownDecision)
}

func (a *ledgerAdapter) decision(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (ledger.DecisionRecord, error) {
	page, err := a.reader.Decisions(ctx, tx, ledger.DecisionFilter{IDs: []ids.DecisionID{id}, Limit: 1})
	switch {
	case err != nil:
		return ledger.DecisionRecord{}, ledgerError("read decision", err, port.ErrUnknownDecision)
	case len(page.Decisions) == 0:
		return ledger.DecisionRecord{}, port.ErrUnknownDecision
	}
	return page.Decisions[0], nil
}

func runRegistrant(run ids.RunID, reason string) ledger.By {
	return ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: run}, Reason: reason}
}

func ledgerBasis(b *port.DecisionBasis) *ledger.Basis {
	if b == nil {
		return nil
	}
	v := ledger.Basis(*b)
	return &v
}

func ledgerError(op string, err, notFound error) error {
	text, isText := errors.AsType[*ledger.TextError](err)
	target, isTarget := errors.AsType[*ledger.TargetNotFoundError](err)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ledger.ErrNotFound):
		return notFound
	case isText:
		return &port.TextFormatError{Problems: []string{text.Error()}}
	case errors.Is(err, ledger.ErrForm):
		return fmt.Errorf("%w: %s: the ledger refused the input's form", agent.ErrInvalidRequest, op)
	case errors.Is(err, ledger.ErrEnded):
		return fmt.Errorf("%w: %s: the item has ended", agent.ErrInvalidRequest, op)
	case isTarget:
		return fmt.Errorf("%w: %s: the referenced %s does not exist", agent.ErrInvalidRequest, op, recordKind(target.Kind))
	}
	return classed(op+": "+ledgerClass(err), err)
}

func ledgerClass(err error) string {
	_, cycle := errors.AsType[*ledger.CycleError](err)
	switch {
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline exceeded"
	case errors.Is(err, tenant.ErrNoTenantInContext):
		return "no tenant"
	case cycle:
		return "cycle"
	}
	return "unexpected error"
}

// recordKind is the kind's name when the ledger knows it, so that no other
// text of the lower error reaches a session.
func recordKind(k ledger.RecordKind) string {
	if k.Valid() {
		return string(k)
	}
	return "record"
}
