package port

import (
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type enumCase[T ~string] struct {
	name   string
	values []T
	want   []string
	parse  func(string) (T, error)
	valid  func(T) bool
}

func checkEnum[T ~string](t *testing.T, c enumCase[T]) {
	t.Helper()
	got := make([]string, len(c.values))
	for i, v := range c.values {
		got[i] = string(v)
		if !c.valid(v) {
			t.Errorf("%s: %q is not valid", c.name, v)
		}
		back, err := c.parse(string(v))
		if err != nil || back != v {
			t.Errorf("%s: parse %q = %q, %v", c.name, v, back, err)
		}
	}
	if !slices.Equal(got, c.want) {
		t.Errorf("%s: values = %v, want %v", c.name, got, c.want)
	}
	var zero T
	if c.valid(zero) {
		t.Errorf("%s: the zero value is valid", c.name)
	}
	for _, s := range []string{"", "no-such-text", "Task"} {
		if _, err := c.parse(s); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: parse %q error = %v, want ErrInvalid", c.name, s, err)
		}
	}
}

func enumOf[T interface {
	~string
	Valid() bool
	Values() []T
}](name string, parse func(string) (T, error), want ...string) enumCase[T] {
	var zero T
	return enumCase[T]{name: name, values: zero.Values(), want: want, parse: parse, valid: T.Valid}
}

// The texts are those of IF-0187-1, which repeats IF-0043-2.
func TestLedgerEnumTexts(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("ItemKind", ParseItemKind, "task", "unit", "work-item"))
	checkEnum(t, enumOf("Status", ParseStatus, "registered", "started", "landed", "completed", "cancelled"))
	checkEnum(t, enumOf("EventKind", ParseEventKind, "created", "issue-linked", "plan-registered", "plan-activated",
		"plan-failed", "plan-invalidated", "dependency-arranged", "started", "submitted", "returned", "approved",
		"reworked", "boarded", "voided", "unboarded", "landed", "completed", "cancelled", "reopened",
		"no-more-units", "verification-passed", "verification-failed"))
	checkEnum(t, enumOf("Until", ParseUntil, "started", "submitted", "approved", "boarded", "landed", "completed"))
	checkEnum(t, enumOf("Blocks", ParseBlocks, "plan", "start", "board"))
	checkEnum(t, enumOf("ConstraintKind", ParseConstraintKind, "dependency", "wait"))
	checkEnum(t, enumOf("ConstraintValue", ParseConstraintValue, "met", "not-met", "never-met"))
	checkEnum(t, enumOf("Priority", ParsePriority, "high", "normal"))
	checkEnum(t, enumOf("LedgerChangeKind", ParseLedgerChangeKind, "event", "event-corrected", "event-deleted",
		"event-sized", "item-updated", "submission-updated", "wait-started", "wait-cancelled", "hold-placed",
		"hold-updated", "hold-released", "decision-recorded", "decision-corrected", "pending-raised",
		"pending-answered", "pending-withdrawn", "pending-noted", "constraint-met", "constraint-unmet",
		"constraint-never-met", "hold-item-ended", "units-ended"))
	checkEnum(t, enumOf("PendingKind", ParsePendingKind, "decision", "blocker"))
	checkEnum(t, enumOf("PendingStops", ParsePendingStops, "action", "item"))
	checkEnum(t, enumOf("DecisionSource", ParseDecisionSource, "session", "user"))
	checkEnum(t, enumOf("ReturnKind", ParseReturnKind, "review", "re-review"))
	checkEnum(t, enumOf("UnboardReason", ParseUnboardReason, "rework", "wait", "cancel"))
	checkEnum(t, enumOf("PlanFailure", ParsePlanFailure, "validation", "comparison"))
	checkEnum(t, enumOf("PlanInvalidation", ParsePlanInvalidation, "withdrawn", "continue-as-planned"))
	checkEnum(t, enumOf("PlanVersionState", ParsePlanVersionState, "pending", "current", "failed", "invalidated"))
	checkEnum(t, enumOf("IssueOwner", ParseIssueOwner, "implementation", "plan", "other_units"))
	checkEnum(t, enumOf("RegistrantKind", ParseRegistrantKind, "engine", "run", "control"))
	checkEnum(t, enumOf("CauseKind", ParseCauseKind, "event", "decision", "pending", "run", "train-report", "control"))
	checkEnum(t, enumOf("RecordKind", ParseRecordKind, "project", "item", "event", "constraint", "hold",
		"plan-version", "submission", "approval", "decision", "pending", "change"))
}

func TestEnumValuesIsACopy(t *testing.T) {
	t.Parallel()
	v := Status("").Values()
	v[0] = "changed"
	if Status("").Values()[0] != StatusRegistered {
		t.Fatal("Values exposed the package's own slice")
	}
}

func TestStatusEnded(t *testing.T) {
	t.Parallel()
	for _, s := range Status("").Values() {
		want := s == StatusLanded || s == StatusCompleted || s == StatusCancelled
		if s.Ended() != want {
			t.Errorf("%s.Ended() = %v, want %v", s, s.Ended(), want)
		}
	}
	if Status("").Ended() {
		t.Error("the zero status has ended")
	}
}

func TestDependencyValidate(t *testing.T) {
	t.Parallel()
	dep := Dependency{Kind: ConstraintKindDependency, Waiting: "a", Counterpart: "b", Until: UntilLanded, Blocks: BlocksStart}
	wait := Dependency{Kind: ConstraintKindWait, Waiting: "a", Counterpart: "b"}
	with := func(d Dependency, f func(*Dependency)) Dependency { f(&d); return d }
	tests := []struct {
		name string
		d    Dependency
		ok   bool
	}{
		{"dependency", dep, true},
		{"wait", wait, true},
		{"dependency without until", with(dep, func(d *Dependency) { d.Until = "" }), false},
		{"dependency without blocks", with(dep, func(d *Dependency) { d.Blocks = "" }), false},
		{"dependency with unknown until", with(dep, func(d *Dependency) { d.Until = "later" }), false},
		{"wait with until", with(wait, func(d *Dependency) { d.Until = UntilLanded }), false},
		{"wait with blocks", with(wait, func(d *Dependency) { d.Blocks = BlocksPlan }), false},
		{"same item on both sides", with(dep, func(d *Dependency) { d.Counterpart = "a" }), false},
		{"missing waiting item", with(dep, func(d *Dependency) { d.Waiting = ids.ItemID("") }), false},
		{"missing counterpart", with(wait, func(d *Dependency) { d.Counterpart = "" }), false},
		{"missing kind", with(dep, func(d *Dependency) { d.Kind = "" }), false},
	}
	for _, tt := range tests {
		err := tt.d.Validate()
		if tt.ok && err != nil {
			t.Errorf("%s: %v", tt.name, err)
		}
		if !tt.ok && !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: error = %v, want ErrInvalid", tt.name, err)
		}
	}
}

func TestLedgerChangeKindReconsider(t *testing.T) {
	t.Parallel()
	no := map[LedgerChangeKind]bool{
		LedgerChangeEventCorrected: true, LedgerChangeEventSized: true,
		LedgerChangeDecisionCorrected: true, LedgerChangePendingNoted: true,
	}
	for _, k := range LedgerChangeKind("").Values() {
		if k.Reconsider() == no[k] {
			t.Errorf("%s.Reconsider() = %v", k, k.Reconsider())
		}
	}
	if len(no) != 4 {
		t.Fatal("the table names four kinds")
	}
}
