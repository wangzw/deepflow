package core

import (
	"slices"
	"strconv"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	haltWaits      = "halt/waits"
	haltAfterPlan  = "halt/after-plan/"
	planChangeText = "plan-change/"
)

// HaltAwaiting is what a hold placed by a halt waits for: the release of a
// halt whose unit waits for other items, or a plan version registered after
// version AfterPlan.
type HaltAwaiting struct {
	// AfterPlan is the latest plan version registered before the halting
	// result; a later version releases the hold. It is not used when Waits
	// is set.
	AfterPlan int
	// Waits says the hold is kept for a wait: it is released once no wait of
	// the unit remains unpassed.
	Waits bool
}

// Change returns the text the hold's Awaiting.Change carries: halt/waits, or
// halt/after-plan/<n>.
func (h HaltAwaiting) Change() string {
	if h.Waits {
		return haltWaits
	}
	return haltAfterPlan + strconv.Itoa(h.AfterPlan)
}

// ParseHaltAwaiting reads a text Change wrote. It reports false for any
// other text, a negative or a not canonical number included.
func ParseHaltAwaiting(change string) (HaltAwaiting, bool) {
	if change == haltWaits {
		return HaltAwaiting{Waits: true}, true
	}
	n, ok := strings.CutPrefix(change, haltAfterPlan)
	if !ok {
		return HaltAwaiting{}, false
	}
	v, err := strconv.Atoi(n)
	if err != nil || v < 0 || strconv.Itoa(v) != n {
		return HaltAwaiting{}, false
	}
	return HaltAwaiting{AfterPlan: v}, true
}

// PlanChanges returns the text of a hold's Awaiting.Change for a hold that
// waits for the plan changes of units to take effect: plan-change/ and the
// units, sorted, without repeats, joined by commas. It is empty for no unit.
func PlanChanges(units []ids.ItemID) string {
	sorted := slices.Compact(slices.Sorted(slices.Values(units)))
	if len(sorted) == 0 {
		return ""
	}
	parts := make([]string, len(sorted))
	for i, u := range sorted {
		parts[i] = string(u)
	}
	return planChangeText + strings.Join(parts, ",")
}

// ParsePlanChanges reads a text PlanChanges wrote and returns its units. It
// reports false for any other text: no prefix, no unit, an empty unit, units
// unsorted or repeated.
func ParsePlanChanges(s string) ([]ids.ItemID, bool) {
	rest, ok := strings.CutPrefix(s, planChangeText)
	if !ok || rest == "" {
		return nil, false
	}
	parts := strings.Split(rest, ",")
	units := make([]ids.ItemID, len(parts))
	for i, p := range parts {
		if p == "" || (i > 0 && p <= parts[i-1]) {
			return nil, false
		}
		units[i] = ids.ItemID(p)
	}
	return units, true
}

// RevisitTimerKey returns the key of the timer entry that brings the unit's
// engineer its look-at time: revisit/<unit>.
func RevisitTimerKey(unit ids.ItemID) string { return "revisit/" + string(unit) }
