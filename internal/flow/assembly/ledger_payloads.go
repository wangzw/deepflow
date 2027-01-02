package assembly

import (
	"errors"
	"fmt"

	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ledgerPayload returns the ledger's payload of the same kind as p. A nil p,
// a p of a type that is not one of the port's payloads, or an enum value
// outside the port's enum fails with port.ErrInvalid.
func ledgerPayload(p port.EventPayload) (ledger.Payload, error) {
	switch p := p.(type) {
	case nil:
		return nil, fmt.Errorf("%w: the event has no payload", port.ErrInvalid)
	case port.IssueLinked:
		return ledger.IssueLinked{Issue: ledgerIssue(p.Issue)}, nil
	case port.PlanActivated:
		return ledger.PlanActivated{Version: p.Version}, nil
	case port.PlanFailed:
		failure, err := planFailureTable.ledgerOf(p.Failure)
		if err != nil {
			return nil, err
		}
		return ledger.PlanFailed{Version: p.Version, Failure: failure, Reason: p.Reason}, nil
	case port.PlanInvalidated:
		invalidation, err := planInvalidationTable.ledgerOf(p.Invalidation)
		if err != nil {
			return nil, err
		}
		return ledger.PlanInvalidated{Version: p.Version, Invalidation: invalidation}, nil
	case port.DependencyArranged:
		key, err := ledgerConstraint(p.Dependency)
		if err != nil {
			return nil, err
		}
		return ledger.DependencyArranged{Dependency: key}, nil
	case port.Started:
		return ledger.Started{}, nil
	case port.Returned:
		kind, err := returnKindTable.ledgerOf(p.ReturnKind)
		if err != nil {
			return nil, err
		}
		issues, err := ledgerIssues(p.Issues)
		if err != nil {
			return nil, err
		}
		return ledger.Returned{Submission: p.Submission, ReturnKind: kind, Issues: issues}, nil
	case port.Approved:
		return ledger.Approved{Submission: p.Submission}, nil
	case port.Reworked:
		return ledger.Reworked{Report: p.Report}, nil
	case port.Boarded:
		return ledger.Boarded{
			TargetBranch: p.TargetBranch, Segment: p.Segment, Base: ledger.Commit(p.Base), Tip: ledger.Commit(p.Tip),
		}, nil
	case port.Voided:
		return ledger.Voided{Segment: p.Segment, Reason: p.Reason}, nil
	case port.Unboarded:
		reason, err := unboardReasonTable.ledgerOf(p.Reason)
		if err != nil {
			return nil, err
		}
		return ledger.Unboarded{Reason: reason}, nil
	case port.Landed:
		return ledger.Landed{
			Base: ledger.Commit(p.Base), Tip: ledger.Commit(p.Tip), ByOtherCommits: p.ByOtherCommits, Size: ledgerSize(p.Size),
		}, nil
	case port.Completed:
		return ledger.Completed{}, nil
	case port.Cancelled:
		return ledger.Cancelled{}, nil
	case port.Reopened:
		return ledger.Reopened{}, nil
	case port.NoMoreUnits:
		return ledger.NoMoreUnits{}, nil
	case port.VerificationPassed:
		return ledger.VerificationPassed{Grounds: p.Grounds}, nil
	case port.VerificationFailed:
		return ledger.VerificationFailed{Grounds: p.Grounds}, nil
	default:
		return nil, fmt.Errorf("%w: %T is not one of the port's event payloads", port.ErrInvalid, p)
	}
}

// portPayload returns the port's payload of the same kind as p. The created,
// plan-registered and submitted payloads, which the port does not carry, fail
// naming their kind; the approval of an approved payload is dropped.
func portPayload(p ledger.Payload) (port.EventPayload, error) {
	switch p := p.(type) {
	case ledger.IssueLinked:
		return port.IssueLinked{Issue: portIssue(p.Issue)}, nil
	case ledger.PlanActivated:
		return port.PlanActivated{Version: p.Version}, nil
	case ledger.PlanFailed:
		failure, err := planFailureTable.portOf(p.Failure)
		if err != nil {
			return nil, err
		}
		return port.PlanFailed{Version: p.Version, Failure: failure, Reason: p.Reason}, nil
	case ledger.PlanInvalidated:
		invalidation, err := planInvalidationTable.portOf(p.Invalidation)
		if err != nil {
			return nil, err
		}
		return port.PlanInvalidated{Version: p.Version, Invalidation: invalidation}, nil
	case ledger.DependencyArranged:
		dependency, err := portDependency(p.Dependency)
		if err != nil {
			return nil, err
		}
		return port.DependencyArranged{Dependency: dependency}, nil
	case ledger.Started:
		return port.Started{}, nil
	case ledger.Returned:
		kind, err := returnKindTable.portOf(p.ReturnKind)
		if err != nil {
			return nil, err
		}
		issues, err := portIssues(p.Issues)
		if err != nil {
			return nil, err
		}
		return port.Returned{Submission: p.Submission, ReturnKind: kind, Issues: issues}, nil
	case ledger.Approved:
		return port.Approved{Submission: p.Submission}, nil
	case ledger.Reworked:
		return port.Reworked{Report: p.Report}, nil
	case ledger.Boarded:
		return port.Boarded{
			TargetBranch: p.TargetBranch, Segment: p.Segment, Base: port.Commit(p.Base), Tip: port.Commit(p.Tip),
		}, nil
	case ledger.Voided:
		return port.Voided{Segment: p.Segment, Reason: p.Reason}, nil
	case ledger.Unboarded:
		reason, err := unboardReasonTable.portOf(p.Reason)
		if err != nil {
			return nil, err
		}
		return port.Unboarded{Reason: reason}, nil
	case ledger.Landed:
		return port.Landed{
			Base: port.Commit(p.Base), Tip: port.Commit(p.Tip), ByOtherCommits: p.ByOtherCommits, Size: portSize(p.Size),
		}, nil
	case ledger.Completed:
		return port.Completed{}, nil
	case ledger.Cancelled:
		return port.Cancelled{}, nil
	case ledger.Reopened:
		return port.Reopened{}, nil
	case ledger.NoMoreUnits:
		return port.NoMoreUnits{}, nil
	case ledger.VerificationPassed:
		return port.VerificationPassed{Grounds: p.Grounds}, nil
	case ledger.VerificationFailed:
		return port.VerificationFailed{Grounds: p.Grounds}, nil
	case nil:
		return nil, errors.New("the ledger's event has no payload")
	default:
		return nil, fmt.Errorf("ledger event kind %q has no port payload", p.Kind())
	}
}

// ledgerConstraint returns the ledger's key of d; a wait's empty Until and
// Blocks stay empty.
func ledgerConstraint(d port.Dependency) (ledger.ConstraintKey, error) {
	kind, err := constraintKindTable.ledgerOf(d.Kind)
	if err != nil {
		return ledger.ConstraintKey{}, err
	}
	until, err := untilTable.ledgerOptional(d.Until)
	if err != nil {
		return ledger.ConstraintKey{}, err
	}
	blocks, err := blocksTable.ledgerOptional(d.Blocks)
	if err != nil {
		return ledger.ConstraintKey{}, err
	}
	return ledger.ConstraintKey{Kind: kind, Waiting: d.Waiting, Counterpart: d.Counterpart, Until: until, Blocks: blocks}, nil
}

// portDependency returns the port's dependency named by k; a wait's empty
// Until and Blocks stay empty.
func portDependency(k ledger.ConstraintKey) (port.Dependency, error) {
	kind, err := constraintKindTable.portOf(k.Kind)
	if err != nil {
		return port.Dependency{}, err
	}
	until, err := untilTable.portOptional(k.Until)
	if err != nil {
		return port.Dependency{}, err
	}
	blocks, err := blocksTable.portOptional(k.Blocks)
	if err != nil {
		return port.Dependency{}, err
	}
	return port.Dependency{Kind: kind, Waiting: k.Waiting, Counterpart: k.Counterpart, Until: until, Blocks: blocks}, nil
}

func ledgerIssues(issues []port.ReviewIssue) ([]ledger.ReviewIssue, error) {
	if issues == nil {
		return nil, nil
	}
	out := make([]ledger.ReviewIssue, len(issues))
	for i, issue := range issues {
		owner, err := issueOwnerTable.ledgerOf(issue.Owner)
		if err != nil {
			return nil, err
		}
		out[i] = ledger.ReviewIssue{ID: issue.ID, Owner: owner, Text: issue.Text}
	}
	return out, nil
}

func portIssues(issues []ledger.ReviewIssue) ([]port.ReviewIssue, error) {
	if issues == nil {
		return nil, nil
	}
	out := make([]port.ReviewIssue, len(issues))
	for i, issue := range issues {
		owner, err := issueOwnerTable.portOf(issue.Owner)
		if err != nil {
			return nil, err
		}
		out[i] = port.ReviewIssue{ID: issue.ID, Owner: owner, Text: issue.Text}
	}
	return out, nil
}

func ledgerIssue(r port.IssueRef) ledger.IssueRef { return ledger.IssueRef{Ref: r.Ref, Link: r.URL} }

func portIssue(r ledger.IssueRef) port.IssueRef { return port.IssueRef{Ref: r.Ref, URL: r.Link} }

func ledgerSize(s *port.ChangeSize) *ledger.ChangeSize {
	if s == nil {
		return nil
	}
	size := ledger.ChangeSize(*s)
	return &size
}

func portSize(s *ledger.ChangeSize) *port.ChangeSize {
	if s == nil {
		return nil
	}
	size := port.ChangeSize(*s)
	return &size
}

func ledgerBasis(b *port.Basis) *ledger.Basis {
	if b == nil {
		return nil
	}
	basis := ledger.Basis(*b)
	return &basis
}

func portBasis(b *ledger.Basis) *port.Basis {
	if b == nil {
		return nil
	}
	basis := port.Basis(*b)
	return &basis
}
