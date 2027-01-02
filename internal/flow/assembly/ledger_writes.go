package assembly

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// Write runs w as the ledger's write of the same operation in tx. A nil tx or
// w, a w that is not one of the port's operation types, and an enum value
// outside the port's enums fail with port.ErrInvalid before the ledger is
// called; an empty enum value is passed on for the ledger's own checks. The
// ledger's errors come back through portError, so port.IsRecoverable holds
// exactly for the refusals after which the ledger wrote nothing.
func (a *ledgerAdapter) Write(ctx context.Context, tx *gorm.DB, w port.LedgerWrite) (port.WriteResult, error) {
	if tx == nil {
		return port.WriteResult{}, fmt.Errorf("%w: a ledger write needs the caller's transaction", port.ErrInvalid)
	}
	l := a.ledger
	switch w := w.(type) {
	case port.CreateItems:
		in, err := ledgerCreate(w)
		return write(ctx, tx, w, in, err, l.CreateItems, createResult)
	case port.RecordEvent:
		in, err := ledgerEvent(w)
		return write(ctx, tx, w, in, err, l.RecordEvent, eventResult)
	case port.UpdateItem:
		in, err := ledgerUpdate(w)
		return write(ctx, tx, w, in, err, l.UpdateItem, outcome)
	case port.StartWait:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.WaitInput{Unit: w.Unit, On: w.On, By: by}, err, l.StartWait, outcome)
	case port.CancelWait:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.WaitInput{Unit: w.Unit, On: w.On, By: by}, err, l.CancelWait, outcome)
	case port.PlaceHold:
		by, err := ledgerBy(w.By)
		in := ledger.HoldInput{
			Item: w.Item, Reason: w.Reason, Detail: w.Detail, Counterpart: w.Counterpart,
			Awaiting: ledger.HoldAwaiting(w.Awaiting), By: by,
		}
		return write(ctx, tx, w, in, err, l.PlaceHold, holdResult)
	case port.UpdateHold:
		by, err := ledgerBy(w.By)
		in := ledger.HoldUpdateInput{Hold: ids.HoldID(w.Hold), Awaiting: ledger.HoldAwaiting(w.Awaiting), By: by}
		return write(ctx, tx, w, in, err, l.UpdateHold, outcome)
	case port.ReleaseHold:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.HoldReleaseInput{Hold: ids.HoldID(w.Hold), By: by}, err, l.ReleaseHold, outcome)
	case port.RegisterPlanVersion:
		by, err := ledgerBy(w.By)
		in := ledger.PlanVersionInput{
			Item: w.Item, CopyPath: w.CopyPath, Digest: w.Digest, NeedsWorktree: w.NeedsWorktree,
			ChangesCode: w.ChangesCode, Credentials: w.Credentials, By: by,
		}
		return write(ctx, tx, w, in, err, l.RegisterPlanVersion, planVersionResult)
	case port.RegisterSubmission:
		by, err := ledgerBy(w.By)
		in := ledger.SubmissionInput{
			Unit: w.Unit, PlanVersion: w.PlanVersion, Commits: ledgerCommits(w.Commits),
			Evidence: (*ledger.Artifact)(w.Evidence), Report: (*ledger.Artifact)(w.Report), Export: (*ledger.Artifact)(w.Export),
			Size: ledgerSize(w.Size), By: by,
		}
		return write(ctx, tx, w, in, err, l.RegisterSubmission, submissionResult)
	case port.RepointSubmission:
		by, err := ledgerBy(w.By)
		in := ledger.RepointInput{Submission: w.Submission, PlanVersion: w.PlanVersion, By: by}
		return write(ctx, tx, w, in, err, l.RepointSubmission, outcome)
	case port.RecordSize:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.SizeInput{Event: w.Event, Size: ledger.ChangeSize(w.Size), By: by}, err, l.RecordSize, outcome)
	case port.RecordDecision:
		in, err := ledgerDecision(w)
		return write(ctx, tx, w, in, err, l.RecordDecision, decisionResult)
	case port.RaisePending:
		in, err := ledgerPending(w)
		return write(ctx, tx, w, in, err, l.RaisePending, pendingResult)
	case port.NotePending:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.PendingNoteInput{Pending: w.Pending, Text: w.Text, By: by}, err, l.NotePending, outcome)
	case port.AnswerPending:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.PendingAnswerInput{Pending: w.Pending, Text: w.Text, By: by}, err, l.AnswerPending, outcome)
	case port.WithdrawPending:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.PendingWithdrawInput{Pending: w.Pending, By: by}, err, l.WithdrawPending, outcome)
	case port.Correct:
		in, err := ledgerCorrection(w)
		return write(ctx, tx, w, in, err, l.Correct, outcome)
	case port.DeleteEvent:
		by, err := ledgerBy(w.By)
		return write(ctx, tx, w, ledger.DeleteInput{Event: w.Event, By: by}, err, l.DeleteEvent, outcome)
	case nil:
		return port.WriteResult{}, fmt.Errorf("%w: the ledger write is nil", port.ErrInvalid)
	default:
		return port.WriteResult{}, fmt.Errorf("%w: %T is not one of the port's ledger write operations", port.ErrInvalid, w)
	}
}

// write calls the ledger's method call with in unless converting w gave
// convErr, and converts the method's result with result.
func write[I, R any](ctx context.Context, tx *gorm.DB, w port.LedgerWrite, in I, convErr error,
	call func(context.Context, *gorm.DB, I) (R, error), result func(R) port.WriteResult,
) (port.WriteResult, error) {
	if convErr != nil {
		return port.WriteResult{}, convErr
	}
	r, err := call(ctx, tx, in)
	if err != nil {
		return port.WriteResult{}, portError(string(w.Op()), err)
	}
	return result(r), nil
}

// The results of the ledger's writes. A write that returns an identifier is
// not deduplicated unless its result has Duplicate, and one that succeeds has
// appended a change (design-ledger "一次写入"), so it is applied exactly when
// it is not a duplicate.

func outcome(o ledger.Outcome) port.WriteResult {
	return port.WriteResult{Changed: o.Changed, Applied: o.Applied}
}

func createResult(r ledger.CreateResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: true, Items: r.Items}
}

func eventResult(r ledger.EventResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: !r.Duplicate, Duplicate: r.Duplicate, Event: r.Event, Approval: r.Approval}
}

func holdResult(r ledger.HoldResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: true, Hold: port.HoldID(r.Hold)}
}

func planVersionResult(r ledger.PlanVersionResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: true, Event: r.Event, Version: r.Version}
}

func submissionResult(r ledger.SubmissionResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: true, Event: r.Event, Submission: r.Submission}
}

func decisionResult(r ledger.DecisionResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: !r.Duplicate, Duplicate: r.Duplicate, Decision: r.Decision}
}

func pendingResult(r ledger.PendingResult) port.WriteResult {
	return port.WriteResult{Changed: r.Changed, Applied: true, Pending: r.Pending}
}

func ledgerBy(b port.By) (ledger.By, error) {
	kind, err := registrantKindTable.ledgerOptional(b.Registrant.Kind)
	if err != nil {
		return ledger.By{}, err
	}
	cause, err := ledgerCause(b.Cause)
	if err != nil {
		return ledger.By{}, err
	}
	registrant := ledger.Registrant{Kind: kind, Run: b.Registrant.Run, Control: b.Registrant.Control}
	return ledger.By{Registrant: registrant, Cause: cause, Reason: b.Reason}, nil
}

// ledgerCause converts a cause; the zero cause, which means none, stays zero.
func ledgerCause(c port.Cause) (ledger.Cause, error) {
	kind, err := causeKindTable.ledgerOptional(c.Kind)
	if err != nil {
		return ledger.Cause{}, err
	}
	return ledger.Cause{
		Kind: kind, Event: c.Event, Decision: c.Decision, Pending: c.Pending, Run: c.Run, Report: c.Report, Control: c.Control,
	}, nil
}

func ledgerCreate(w port.CreateItems) (ledger.CreateInput, error) {
	by, err := ledgerBy(w.By)
	if err != nil {
		return ledger.CreateInput{}, err
	}
	in := ledger.CreateInput{Project: w.Project, By: by}
	for _, t := range w.Tasks {
		in.Tasks = append(in.Tasks, ledger.NewTask{
			Ref: t.Ref, Title: t.Title, Origin: ledger.Origin(t.Origin), Scope: t.Scope, DoneCriteria: t.DoneCriteria,
			TargetBranch: t.TargetBranch, Interfaces: t.Interfaces,
		})
	}
	for _, u := range w.Units {
		priority, err := priorityTable.ledgerOptional(u.Priority)
		if err != nil {
			return ledger.CreateInput{}, err
		}
		in.Units = append(in.Units, ledger.NewUnit{
			Ref: u.Ref, Task: ledger.ItemRef(u.Task), Title: u.Title, Priority: priority, Urgent: u.Urgent, Theme: u.Theme,
			Fix: u.Fix, IntroducedBy: (*ledger.IntroducedBy)(u.IntroducedBy),
		})
	}
	for _, wi := range w.WorkItems {
		in.WorkItems = append(in.WorkItems, ledger.NewWorkItem{Ref: wi.Ref, Unit: ledger.ItemRef(wi.Unit), Number: wi.Number, Title: wi.Title})
	}
	for _, d := range w.Dependencies {
		until, blocks, err := ledgerSteps(d.Until, d.Blocks)
		if err != nil {
			return ledger.CreateInput{}, err
		}
		in.Dependencies = append(in.Dependencies, ledger.NewDependency{
			Waiting: ledger.ItemRef(d.Waiting), On: ledger.ItemRef(d.On), Until: until, Blocks: blocks, Reason: d.Reason,
		})
	}
	return in, nil
}

func ledgerSteps(u port.Until, b port.Blocks) (ledger.Until, ledger.Blocks, error) {
	until, err := untilTable.ledgerOptional(u)
	if err != nil {
		return "", "", err
	}
	blocks, err := blocksTable.ledgerOptional(b)
	if err != nil {
		return "", "", err
	}
	return until, blocks, nil
}

func ledgerEvent(w port.RecordEvent) (ledger.EventInput, error) {
	by, err := ledgerBy(w.By)
	if err != nil {
		return ledger.EventInput{}, err
	}
	payload, err := ledgerPayload(w.Payload)
	if err != nil {
		return ledger.EventInput{}, err
	}
	return ledger.EventInput{Item: w.Item, Payload: payload, By: by}, nil
}

func ledgerUpdate(w port.UpdateItem) (ledger.UpdateInput, error) {
	by, err := ledgerBy(w.By)
	if err != nil {
		return ledger.UpdateInput{}, err
	}
	in := ledger.UpdateInput{
		Item: w.Item, Title: w.Title, Scope: w.Scope, DoneCriteria: w.DoneCriteria, Urgent: w.Urgent, Theme: w.Theme,
		IntroducedBy: (*ledger.IntroducedBy)(w.IntroducedBy), By: by,
	}
	if w.Priority != nil {
		var priority ledger.Priority
		if priority, err = priorityTable.ledgerOptional(*w.Priority); err != nil {
			return ledger.UpdateInput{}, err
		}
		in.Priority = &priority
	}
	if in.AddDependencies, err = ledgerSpecs(w.AddDependencies); err != nil {
		return ledger.UpdateInput{}, err
	}
	if in.RemoveDependencies, err = ledgerSpecs(w.RemoveDependencies); err != nil {
		return ledger.UpdateInput{}, err
	}
	return in, nil
}

func ledgerSpecs(specs []port.DependencySpec) ([]ledger.DependencySpec, error) {
	var out []ledger.DependencySpec
	for _, s := range specs {
		until, blocks, err := ledgerSteps(s.Until, s.Blocks)
		if err != nil {
			return nil, err
		}
		out = append(out, ledger.DependencySpec{On: s.On, Until: until, Blocks: blocks, Reason: s.Reason})
	}
	return out, nil
}

func ledgerCommits(c *port.CommitRange) *ledger.CommitRange {
	if c == nil {
		return nil
	}
	return &ledger.CommitRange{Base: ledger.Commit(c.Base), Tip: ledger.Commit(c.Tip)}
}

// ledgerDecision converts a decision. The port names no session runs, so a
// run's decision is compared only with the decisions of that run.
func ledgerDecision(w port.RecordDecision) (ledger.DecisionInput, error) {
	by, err := ledgerBy(w.By)
	if err != nil {
		return ledger.DecisionInput{}, err
	}
	source, err := decisionSourceTable.ledgerOptional(w.Source)
	if err != nil {
		return ledger.DecisionInput{}, err
	}
	return ledger.DecisionInput{
		Project: w.Project, Item: w.Item, Source: source, Question: w.Question, Options: w.Options, Choice: w.Choice,
		Rationale: w.Rationale, Undo: w.Undo, Basis: (*ledger.Basis)(w.Basis), RejectedIssues: w.RejectedIssues, By: by,
	}, nil
}

func ledgerPending(w port.RaisePending) (ledger.PendingInput, error) {
	by, err := ledgerBy(w.By)
	if err != nil {
		return ledger.PendingInput{}, err
	}
	kind, err := pendingKindTable.ledgerOptional(w.Kind)
	if err != nil {
		return ledger.PendingInput{}, err
	}
	stops, err := pendingStopsTable.ledgerOptional(w.Stops)
	if err != nil {
		return ledger.PendingInput{}, err
	}
	return ledger.PendingInput{
		Subject: ledger.PendingSubject(w.Subject), Kind: kind, Raiser: w.Raiser, Stops: stops, Question: w.Question,
		Background: w.Background, Options: w.Options, Recommendation: w.Recommendation, By: by,
	}, nil
}

func ledgerCorrection(w port.Correct) (ledger.CorrectionInput, error) {
	by, err := ledgerBy(w.By)
	if err != nil {
		return ledger.CorrectionInput{}, err
	}
	in := ledger.CorrectionInput{Event: w.Event, Decision: w.Decision, By: by}
	if f := w.EventFix; f != nil {
		in.EventFix = &ledger.EventFix{Reason: f.Reason, IssueTexts: f.IssueTexts}
		if f.Cause != nil {
			cause, err := ledgerCause(*f.Cause)
			if err != nil {
				return ledger.CorrectionInput{}, err
			}
			in.EventFix.Cause = &cause
		}
	}
	if f := w.DecisionFix; f != nil {
		in.DecisionFix = &ledger.DecisionFix{
			Question: f.Question, Options: f.Options, Choice: f.Choice, Rationale: f.Rationale, Undo: f.Undo,
			Basis: (*ledger.Basis)(f.Basis),
		}
	}
	return in, nil
}
