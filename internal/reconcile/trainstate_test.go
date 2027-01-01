package reconcile

import "testing"

// TestTrainStateEnums checks the stable texts of the entry, segment and step
// enums, that the zero and out-of-range values are invalid, and which entry
// states have ended.
func TestTrainStateEnums(t *testing.T) {
	type enum interface {
		String() string
		Valid() bool
	}
	cases := []struct {
		v     enum
		text  string
		valid bool
	}{
		{EntryStateUnknown, "unknown", false},
		{EntryQueued, "queued", true},
		{EntryBuilding, "building", true},
		{EntryOnTrain, "on-train", true},
		{EntryAwaitingAnswer, "awaiting-answer", true},
		{EntryLanded, "landed", true},
		{EntryAlighted, "alighted", true},
		{EntryAlighted + 1, "unknown", false},
		{EntryState(-1), "unknown", false},

		{SegmentStateUnknown, "unknown", false},
		{SegmentAwaitingCheck, "awaiting-check", true},
		{SegmentChecking, "checking", true},
		{SegmentPassed, "passed", true},
		{SegmentFailed, "failed", true},
		{SegmentLanded, "landed", true},
		{SegmentVoided, "voided", true},
		{SegmentVoided + 1, "unknown", false},
		{SegmentState(-1), "unknown", false},

		{BlockedStepUnknown, "unknown", false},
		{BlockedStepBuild, "build", true},
		{BlockedStepLand, "land", true},
		{BlockedStepOther, "other", true},
		{BlockedStepOther + 1, "unknown", false},
		{BlockedStep(-1), "unknown", false},
	}
	for _, c := range cases {
		if got := c.v.String(); got != c.text {
			t.Errorf("%T(%d).String() = %q, want %q", c.v, c.v, got, c.text)
		}
		if got := c.v.Valid(); got != c.valid {
			t.Errorf("%T(%d).Valid() = %v, want %v", c.v, c.v, got, c.valid)
		}
	}

	ended := map[EntryState]bool{EntryLanded: true, EntryAlighted: true}
	for s := EntryStateUnknown; s <= EntryAlighted+1; s++ {
		if got := s.Ended(); got != ended[s] {
			t.Errorf("%v.Ended() = %v, want %v", s, got, ended[s])
		}
	}
}
