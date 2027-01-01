package ledger

import (
	"slices"
	"testing"
)

type enum[T any] interface {
	~string
	Valid() bool
	Values() []T
}

func checkEnum[T enum[T]](t *testing.T, want ...string) {
	t.Helper()
	var zero T
	var got []string
	for _, v := range zero.Values() {
		got = append(got, string(v))
		if !v.Valid() {
			t.Errorf("%T %q is not valid", v, v)
		}
	}
	if !slices.Equal(got, want) {
		t.Errorf("%T values = %q, want %q", zero, got, want)
	}
	if zero.Valid() {
		t.Errorf("the zero %T is valid", zero)
	}
	if T("no-such-value").Valid() {
		t.Errorf("an unknown %T is valid", zero)
	}
}

// TestEnumValues checks that every enumeration lists exactly the contract's
// texts in order and rejects the zero value and an unknown text.
func TestEnumValues(t *testing.T) {
	cases := []struct {
		name  string
		check func(t *testing.T)
	}{
		{"ItemKind", func(t *testing.T) { checkEnum[ItemKind](t, "task", "unit", "work-item") }},
		{"Status", func(t *testing.T) {
			checkEnum[Status](t, "registered", "started", "landed", "completed", "cancelled")
		}},
		{"EventKind", func(t *testing.T) {
			checkEnum[EventKind](t, "created", "issue-linked", "plan-registered", "plan-activated",
				"plan-failed", "plan-invalidated", "dependency-arranged", "started", "submitted",
				"returned", "approved", "reworked", "boarded", "voided", "unboarded", "landed",
				"completed", "cancelled", "reopened", "no-more-units", "verification-passed",
				"verification-failed")
		}},
		{"Until", func(t *testing.T) {
			checkEnum[Until](t, "started", "submitted", "approved", "boarded", "landed", "completed")
		}},
		{"Blocks", func(t *testing.T) { checkEnum[Blocks](t, "plan", "start", "board") }},
		{"ConstraintKind", func(t *testing.T) { checkEnum[ConstraintKind](t, "dependency", "wait") }},
		{"ConstraintValue", func(t *testing.T) { checkEnum[ConstraintValue](t, "met", "not-met", "never-met") }},
		{"Priority", func(t *testing.T) { checkEnum[Priority](t, "high", "normal") }},
		{"ChangeKind", func(t *testing.T) {
			checkEnum[ChangeKind](t, "event", "event-corrected", "event-deleted", "event-sized",
				"item-updated", "submission-updated", "wait-started", "wait-cancelled", "hold-placed",
				"hold-updated", "hold-released", "decision-recorded", "decision-corrected",
				"pending-raised", "pending-answered", "pending-withdrawn", "pending-noted",
				"constraint-met", "constraint-unmet", "constraint-never-met", "hold-item-ended",
				"units-ended")
		}},
		{"PendingKind", func(t *testing.T) { checkEnum[PendingKind](t, "decision", "blocker") }},
		{"PendingStops", func(t *testing.T) { checkEnum[PendingStops](t, "action", "item") }},
		{"DecisionSource", func(t *testing.T) { checkEnum[DecisionSource](t, "session", "user") }},
		{"ReturnKind", func(t *testing.T) { checkEnum[ReturnKind](t, "review", "re-review") }},
		{"UnboardReason", func(t *testing.T) { checkEnum[UnboardReason](t, "rework", "wait", "cancel") }},
		{"PlanFailure", func(t *testing.T) { checkEnum[PlanFailure](t, "validation", "comparison") }},
		{"PlanInvalidation", func(t *testing.T) {
			checkEnum[PlanInvalidation](t, "withdrawn", "continue-as-planned")
		}},
		{"PlanVersionState", func(t *testing.T) {
			checkEnum[PlanVersionState](t, "pending", "current", "failed", "invalidated")
		}},
		{"IssueOwner", func(t *testing.T) { checkEnum[IssueOwner](t, "implementation", "plan", "other_units") }},
		{"RegistrantKind", func(t *testing.T) { checkEnum[RegistrantKind](t, "engine", "run", "control") }},
		{"CauseKind", func(t *testing.T) {
			checkEnum[CauseKind](t, "event", "decision", "pending", "run", "train-report", "control")
		}},
		{"RecordKind", func(t *testing.T) {
			checkEnum[RecordKind](t, "project", "item", "event", "constraint", "hold", "plan-version",
				"submission", "approval", "decision", "pending", "change")
		}},
	}
	for _, c := range cases {
		t.Run(c.name, c.check)
	}

	t.Run("Ended", func(t *testing.T) {
		for _, s := range Status("").Values() {
			want := s == StatusLanded || s == StatusCompleted || s == StatusCancelled
			if s.Ended() != want {
				t.Errorf("%s.Ended() = %v, want %v", s, s.Ended(), want)
			}
		}
	})
}

// TestStepCombinations checks which steps a dependency may wait for on each
// kind of counterpart and hold back on each kind of waiting item.
func TestStepCombinations(t *testing.T) {
	wantUntil := map[ItemKind][]Until{
		ItemTask:     {UntilCompleted},
		ItemUnit:     {UntilStarted, UntilSubmitted, UntilApproved, UntilBoarded, UntilLanded, UntilCompleted},
		ItemWorkItem: {UntilStarted, UntilCompleted},
	}
	wantBlocks := map[ItemKind][]Blocks{
		ItemTask:     nil,
		ItemUnit:     {BlocksPlan, BlocksStart, BlocksBoard},
		ItemWorkItem: {BlocksStart},
	}
	kinds := append(ItemKind("").Values(), ItemKind(""))
	for _, k := range kinds {
		for _, u := range append(Until("").Values(), Until("")) {
			if got, want := ValidUntil(k, u), slices.Contains(wantUntil[k], u); got != want {
				t.Errorf("ValidUntil(%q, %q) = %v, want %v", k, u, got, want)
			}
		}
		for _, b := range append(Blocks("").Values(), Blocks("")) {
			if got, want := ValidBlocks(k, b), slices.Contains(wantBlocks[k], b); got != want {
				t.Errorf("ValidBlocks(%q, %q) = %v, want %v", k, b, got, want)
			}
		}
	}
}

// TestEventApplicability checks, for every event kind, the item kinds it is
// used for, whether it changes the status, on which item kinds it cannot be
// deleted and whether RecordEvent may register it.
func TestEventApplicability(t *testing.T) {
	const (
		onTask = 1 << iota
		onUnit
		onWorkItem
		onAll = onTask | onUnit | onWorkItem
	)
	bit := map[ItemKind]int{ItemTask: onTask, ItemUnit: onUnit, ItemWorkItem: onWorkItem}
	rows := []struct {
		kind          EventKind
		appliesTo     int
		changesStatus bool
		undeletable   int
		recordable    bool
	}{
		{EventCreated, onAll, true, onAll, false},
		{EventIssueLinked, onTask | onUnit, false, 0, true},
		{EventPlanRegistered, onTask | onUnit, false, 0, false},
		{EventPlanActivated, onTask | onUnit, false, 0, true},
		{EventPlanFailed, onTask | onUnit, false, 0, true},
		{EventPlanInvalidated, onTask | onUnit, false, 0, true},
		{EventDependencyArranged, onUnit, false, 0, true},
		{EventStarted, onUnit | onWorkItem, true, onUnit, true},
		{EventSubmitted, onUnit, false, 0, false},
		{EventReturned, onUnit, false, 0, true},
		{EventApproved, onUnit, false, 0, true},
		{EventReworked, onUnit, false, 0, true},
		{EventBoarded, onUnit, false, 0, true},
		{EventVoided, onUnit, false, 0, true},
		{EventUnboarded, onUnit, false, 0, true},
		{EventLanded, onUnit, true, onAll, true},
		{EventCompleted, onAll, true, 0, true},
		{EventCancelled, onAll, true, 0, true},
		{EventReopened, onTask, true, 0, true},
		{EventNoMoreUnits, onTask, false, 0, true},
		{EventVerificationPassed, onTask, false, 0, true},
		{EventVerificationFailed, onTask, false, 0, true},
	}
	var listed []EventKind
	for _, r := range rows {
		listed = append(listed, r.kind)
		for _, k := range ItemKind("").Values() {
			if got, want := r.kind.AppliesTo(k), r.appliesTo&bit[k] != 0; got != want {
				t.Errorf("%s.AppliesTo(%s) = %v, want %v", r.kind, k, got, want)
			}
			if got, want := r.kind.Deletable(k), r.undeletable&bit[k] == 0; got != want {
				t.Errorf("%s.Deletable(%s) = %v, want %v", r.kind, k, got, want)
			}
		}
		if got := r.kind.ChangesStatus(); got != r.changesStatus {
			t.Errorf("%s.ChangesStatus() = %v, want %v", r.kind, got, r.changesStatus)
		}
		if got := r.kind.Recordable(); got != r.recordable {
			t.Errorf("%s.Recordable() = %v, want %v", r.kind, got, r.recordable)
		}
	}
	if !slices.Equal(listed, EventKind("").Values()) {
		t.Errorf("the rows list %q, want every event kind in order", listed)
	}

	invalid := EventKind("no-such-event")
	for _, k := range ItemKind("").Values() {
		if invalid.AppliesTo(k) || invalid.Deletable(k) {
			t.Errorf("an invalid event kind applies to or is deletable on %s", k)
		}
	}
	if invalid.ChangesStatus() || invalid.Recordable() {
		t.Error("an invalid event kind changes the status or is recordable")
	}
}

// TestChangeKindReconsider checks which change kinds the engine judges again
// after reading them.
func TestChangeKindReconsider(t *testing.T) {
	rows := []struct {
		kind       ChangeKind
		reconsider bool
	}{
		{ChangeEvent, true},
		{ChangeEventCorrected, false},
		{ChangeEventDeleted, true},
		{ChangeEventSized, false},
		{ChangeItemUpdated, true},
		{ChangeSubmissionUpdated, true},
		{ChangeWaitStarted, true},
		{ChangeWaitCancelled, true},
		{ChangeHoldPlaced, true},
		{ChangeHoldUpdated, true},
		{ChangeHoldReleased, true},
		{ChangeDecisionRecorded, true},
		{ChangeDecisionCorrected, false},
		{ChangePendingRaised, true},
		{ChangePendingAnswered, true},
		{ChangePendingWithdrawn, true},
		{ChangePendingNoted, false},
		{ChangeConstraintMet, true},
		{ChangeConstraintUnmet, true},
		{ChangeConstraintNeverMet, true},
		{ChangeHoldItemEnded, true},
		{ChangeUnitsEnded, true},
	}
	var listed []ChangeKind
	for _, r := range rows {
		listed = append(listed, r.kind)
		if got := r.kind.Reconsider(); got != r.reconsider {
			t.Errorf("%s.Reconsider() = %v, want %v", r.kind, got, r.reconsider)
		}
	}
	if !slices.Equal(listed, ChangeKind("").Values()) {
		t.Errorf("the rows list %q, want every change kind in order", listed)
	}
	if ChangeKind("no-such-change").Reconsider() {
		t.Error("an invalid change kind is reconsidered")
	}
}
