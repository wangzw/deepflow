package assembly

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

type listedPortEnum[P any] interface {
	portEnum
	Values() []P
}

type listedLedgerEnum[L any] interface {
	~string
	Values() []L
}

// totalTable returns a subtest checking that table maps every port value to
// the ledger value of the same text and back, and every ledger value to a
// port value and back.
func totalTable[P listedPortEnum[P], L listedLedgerEnum[L]](table enumTable[P, L]) func(*testing.T) {
	return func(t *testing.T) {
		t.Parallel()
		var (
			zeroP P
			zeroL L
		)
		portValues, ledgerValues := zeroP.Values(), zeroL.Values()
		for _, p := range portValues {
			l, err := table.ledgerOf(p)
			if err != nil {
				t.Errorf("ledgerOf(%q): %v", p, err)
				continue
			}
			if string(l) != string(p) {
				t.Errorf("ledgerOf(%q) = %q, want the same text", p, l)
			}
			back, err := table.portOf(l)
			if err != nil || back != p {
				t.Errorf("portOf(ledgerOf(%q)) = %q, %v", p, back, err)
			}
		}
		for _, l := range ledgerValues {
			p, err := table.portOf(l)
			if err != nil {
				t.Errorf("portOf(%q): %v", l, err)
				continue
			}
			back, err := table.ledgerOf(p)
			if err != nil || back != l {
				t.Errorf("ledgerOf(portOf(%q)) = %q, %v", l, back, err)
			}
		}
		if len(portValues) != len(ledgerValues) {
			t.Errorf("the port has %d values, the ledger %d", len(portValues), len(ledgerValues))
		}
		if _, err := table.ledgerOf(zeroP); !errors.Is(err, port.ErrInvalid) {
			t.Errorf("ledgerOf(zero) error = %v, want port.ErrInvalid", err)
		}
		if _, err := table.portOf(L("no-such-value")); err == nil || !strings.Contains(err.Error(), "no-such-value") {
			t.Errorf("portOf(unknown) error = %v, want one naming the value", err)
		}
	}
}

// TestLedgerEnumsTotal checks that each enum table of the ledger port is
// total in both directions and keeps the texts.
func TestLedgerEnumsTotal(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name  string
		check func(*testing.T)
	}{
		{"ItemKind", totalTable(itemKindTable)},
		{"Status", totalTable(statusTable)},
		{"EventKind", totalTable(eventKindTable)},
		{"Until", totalTable(untilTable)},
		{"Blocks", totalTable(blocksTable)},
		{"ConstraintKind", totalTable(constraintKindTable)},
		{"ConstraintValue", totalTable(constraintValueTable)},
		{"Priority", totalTable(priorityTable)},
		{"LedgerChangeKind", totalTable(changeKindTable)},
		{"PendingKind", totalTable(pendingKindTable)},
		{"PendingStops", totalTable(pendingStopsTable)},
		{"DecisionSource", totalTable(decisionSourceTable)},
		{"ReturnKind", totalTable(returnKindTable)},
		{"UnboardReason", totalTable(unboardReasonTable)},
		{"PlanFailure", totalTable(planFailureTable)},
		{"PlanInvalidation", totalTable(planInvalidationTable)},
		{"PlanVersionState", totalTable(planVersionStateTable)},
		{"IssueOwner", totalTable(issueOwnerTable)},
		{"RegistrantKind", totalTable(registrantKindTable)},
		{"CauseKind", totalTable(causeKindTable)},
		{"RecordKind", totalTable(recordKindTable)},
		{"TargetRole", totalTable(targetRoleTable)},
		{"TextProblem", totalTable(textProblemTable)},
		{"DeleteRefusal", totalTable(deleteRefusalTable)},
	} {
		t.Run(c.name, c.check)
	}
	t.Run("invalid and optional values", checkInvalidAndOptional)
}

// checkInvalidAndOptional checks that a port value outside its enum is
// refused as invalid without its text in the error, and that an optional
// field's empty value passes as empty.
func checkInvalidAndOptional(t *testing.T) {
	t.Parallel()
	_, err := priorityTable.ledgerOf(port.Priority("secret-priority"))
	if !errors.Is(err, port.ErrInvalid) || strings.Contains(err.Error(), "secret-priority") {
		t.Errorf("ledgerOf(invalid) error = %v, want port.ErrInvalid without the value", err)
	}
	if l, err := untilTable.ledgerOptional(""); err != nil || l != "" {
		t.Errorf("ledgerOptional(\"\") = %q, %v, want the empty value", l, err)
	}
	if p, err := untilTable.portOptional(ledger.Until("")); err != nil || p != "" {
		t.Errorf("portOptional(\"\") = %q, %v, want the empty value", p, err)
	}
	if _, err := untilTable.ledgerOptional(port.Until("bogus")); !errors.Is(err, port.ErrInvalid) {
		t.Errorf("ledgerOptional(invalid) error = %v, want port.ErrInvalid", err)
	}
}
