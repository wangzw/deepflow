package assembly

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

type payloadCase struct {
	name   string
	port   port.EventPayload
	ledger ledger.Payload
}

func payloadCases() []payloadCase {
	return []payloadCase{
		{
			"issue-linked",
			port.IssueLinked{Issue: port.IssueRef{Ref: "issue-7", URL: "https://example.test/issues/7"}},
			ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "issue-7", Link: "https://example.test/issues/7"}},
		},
		{"plan-activated", port.PlanActivated{Version: 2}, ledger.PlanActivated{Version: 2}},
		{
			"plan-failed",
			port.PlanFailed{Version: 3, Failure: port.PlanFailureComparison, Reason: "names another unit"},
			ledger.PlanFailed{Version: 3, Failure: ledger.PlanFailureComparison, Reason: "names another unit"},
		},
		{
			"plan-invalidated",
			port.PlanInvalidated{Version: 4, Invalidation: port.PlanInvalidationContinueAsPlanned},
			ledger.PlanInvalidated{Version: 4, Invalidation: ledger.PlanInvalidationContinueAsPlanned},
		},
		{
			"dependency-arranged dependency",
			port.DependencyArranged{Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: "u-1", Counterpart: "u-2",
				Until: port.UntilBoarded, Blocks: port.BlocksBoard,
			}},
			ledger.DependencyArranged{Dependency: ledger.ConstraintKey{
				Kind: ledger.ConstraintDependency, Waiting: "u-1", Counterpart: "u-2",
				Until: ledger.UntilBoarded, Blocks: ledger.BlocksBoard,
			}},
		},
		{
			"dependency-arranged wait",
			port.DependencyArranged{Dependency: port.Dependency{Kind: port.ConstraintKindWait, Waiting: "u-1", Counterpart: "u-3"}},
			ledger.DependencyArranged{Dependency: ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: "u-1", Counterpart: "u-3"}},
		},
		{"started", port.Started{}, ledger.Started{}},
		{
			"returned",
			port.Returned{Submission: "s-1", ReturnKind: port.ReturnKindReReview, Issues: []port.ReviewIssue{
				{ID: "i-1", Owner: port.IssueOwnerOtherUnits, Text: "the export misses a file"},
				{ID: "i-2", Owner: port.IssueOwnerPlan, Text: "the plan names no test"},
			}},
			ledger.Returned{Submission: "s-1", ReturnKind: ledger.ReturnKindReReview, Issues: []ledger.ReviewIssue{
				{ID: "i-1", Owner: ledger.IssueOwnerOtherUnits, Text: "the export misses a file"},
				{ID: "i-2", Owner: ledger.IssueOwnerPlan, Text: "the plan names no test"},
			}},
		},
		{"approved", port.Approved{Submission: "s-2"}, ledger.Approved{Submission: "s-2"}},
		{"reworked", port.Reworked{Report: 12}, ledger.Reworked{Report: 12}},
		{
			"boarded",
			port.Boarded{TargetBranch: "main", Segment: "seg-3", Base: "b0", Tip: "t9"},
			ledger.Boarded{TargetBranch: "main", Segment: "seg-3", Base: "b0", Tip: "t9"},
		},
		{
			"voided",
			port.Voided{Segment: "seg-3", Reason: "the base moved"},
			ledger.Voided{Segment: "seg-3", Reason: "the base moved"},
		},
		{"unboarded", port.Unboarded{Reason: port.UnboardReasonWait}, ledger.Unboarded{Reason: ledger.UnboardReasonWait}},
		{
			"landed with size",
			port.Landed{Base: "b1", Tip: "t2", ByOtherCommits: true, Size: &port.ChangeSize{
				Files: 1, CodeAdded: 2, CodeDeleted: 3, TestAdded: 4, TestDeleted: 5,
				DocAdded: 6, DocDeleted: 7, GeneratedAdded: 8, GeneratedDeleted: 9,
			}},
			ledger.Landed{Base: "b1", Tip: "t2", ByOtherCommits: true, Size: &ledger.ChangeSize{
				Files: 1, CodeAdded: 2, CodeDeleted: 3, TestAdded: 4, TestDeleted: 5,
				DocAdded: 6, DocDeleted: 7, GeneratedAdded: 8, GeneratedDeleted: 9,
			}},
		},
		{"landed without size", port.Landed{Base: "b3", Tip: "t4"}, ledger.Landed{Base: "b3", Tip: "t4"}},
		{"completed", port.Completed{}, ledger.Completed{}},
		{"cancelled", port.Cancelled{}, ledger.Cancelled{}},
		{"reopened", port.Reopened{}, ledger.Reopened{}},
		{"no-more-units", port.NoMoreUnits{}, ledger.NoMoreUnits{}},
		{
			"verification-passed",
			port.VerificationPassed{Grounds: "every criterion holds"},
			ledger.VerificationPassed{Grounds: "every criterion holds"},
		},
		{
			"verification-failed",
			port.VerificationFailed{Grounds: "criterion 2 fails"},
			ledger.VerificationFailed{Grounds: "criterion 2 fails"},
		},
	}
}

// TestLedgerPayloadsRoundTrip checks that every event payload the port
// carries converts to the ledger's payload field by field and back unchanged,
// and that payloads without a counterpart are refused by name.
func TestLedgerPayloadsRoundTrip(t *testing.T) {
	t.Parallel()
	covered := map[port.EventKind]bool{}
	for _, c := range payloadCases() {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			got, err := ledgerPayload(c.port)
			if err != nil || !reflect.DeepEqual(got, c.ledger) {
				t.Fatalf("ledgerPayload(%#v) = %#v, %v, want %#v", c.port, got, err, c.ledger)
			}
			back, err := portPayload(got)
			if err != nil || !reflect.DeepEqual(back, c.port) {
				t.Fatalf("portPayload(%#v) = %#v, %v, want %#v", got, back, err, c.port)
			}
		})
		covered[c.port.Kind()] = true
	}
	for _, k := range port.EventKind("").Values() {
		if port.PayloadFor(k) != nil && !covered[k] {
			t.Errorf("event kind %s has a port payload and no case", k)
		}
	}
	t.Run("ledger payloads without a port payload", func(t *testing.T) {
		t.Parallel()
		for _, p := range []ledger.Payload{ledger.Created{}, ledger.PlanRegistered{Version: 1}, ledger.Submitted{Submission: "s-3"}} {
			if _, err := portPayload(p); err == nil || !strings.Contains(err.Error(), string(p.Kind())) {
				t.Errorf("portPayload(%T) error = %v, want one naming %s", p, err, p.Kind())
			}
		}
	})
	t.Run("approval assigned by the ledger", func(t *testing.T) {
		t.Parallel()
		got, err := portPayload(ledger.Approved{Submission: "s-4", Approval: "a-1"})
		if err != nil || !reflect.DeepEqual(got, port.Approved{Submission: "s-4"}) {
			t.Errorf("portPayload(approved) = %#v, %v", got, err)
		}
	})
	t.Run("refused port payloads", func(t *testing.T) {
		t.Parallel()
		for _, p := range []port.EventPayload{
			nil,
			port.PlanFailed{Version: 1, Failure: "secret-failure"},
			port.Returned{Submission: "s-5", ReturnKind: port.ReturnKindReview, Issues: []port.ReviewIssue{{ID: "i-3"}}},
			port.DependencyArranged{Dependency: port.Dependency{Kind: port.ConstraintKindDependency, Until: "secret-step"}},
		} {
			got, err := ledgerPayload(p)
			if got != nil || !errors.Is(err, port.ErrInvalid) || strings.Contains(err.Error(), "secret") {
				t.Errorf("ledgerPayload(%#v) = %#v, %v, want port.ErrInvalid without the value", p, got, err)
			}
		}
	})
}

// TestLedgerBasisBothWays checks that every kind of a decision's basis, none
// included, converts to the other side's basis of the same meaning and back.
func TestLedgerBasisBothWays(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name   string
		port   *port.Basis
		ledger *ledger.Basis
	}{
		{"none", nil, nil},
		{"grant", &port.Basis{Grant: "grant-1"}, &ledger.Basis{Grant: "grant-1"}},
		{"pending", &port.Basis{Pending: "pend-1"}, &ledger.Basis{Pending: "pend-1"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			if got := ledgerBasis(c.port); !reflect.DeepEqual(got, c.ledger) {
				t.Errorf("ledgerBasis(%+v) = %+v, want %+v", c.port, got, c.ledger)
			}
			if got := portBasis(c.ledger); !reflect.DeepEqual(got, c.port) {
				t.Errorf("portBasis(%+v) = %+v, want %+v", c.ledger, got, c.port)
			}
		})
	}
}
