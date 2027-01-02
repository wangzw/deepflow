package review

import (
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestPlaceHoldMark checks that a hold with a mark writes the mark into the
// unit's engine record beside the marks it already has, and that a hold
// without one writes no record.
func TestPlaceHoldMark(t *testing.T) {
	const (
		project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000e01"
		unit    ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e02"
	)
	s := coretest.NewSnapshot(project, time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC), coretest.WithUnit(unit, flow.UnitApproved, func(u *core.UnitView) {
		u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{"old": {Report: 3}}
	}))
	by := engineBy("0190a0b2-0000-7000-8000-000000000e05", "test")
	if f := placeHold(s, unit, flow.HoldAwaitingArchitect, core.HoldMark{}, by); len(f.Bound) != 0 || len(f.Ledger) != 1 {
		t.Errorf("hold without a mark: %+v, want the hold alone", f)
	}
	if f := placeHold(s, unit, flow.HoldAwaitingArchitect, core.HoldMark{Credentials: []string{}}, by); len(f.Bound) != 0 || len(f.Ledger) != 1 {
		t.Errorf("hold with an empty credential list: %+v, want the hold alone", f)
	}
	f := placeHold(s, unit, flow.HoldAwaitingArchitect, core.HoldMark{ReReview: true}, by)
	if len(f.Ledger) != 1 || len(f.Bound) != 1 {
		t.Fatalf("hold with a mark: %+v, want the hold and one bound write", f)
	}
	w, err := f.Bound[0].Flow([]port.WriteResult{{Hold: "new"}})
	if err != nil {
		t.Fatalf("bound write: %v", err)
	}
	rec, ok := w.(core.EngineRecordWrite)
	if !ok || rec.Unit != unit || !sameHoldMark(rec.Record.Holds["new"], core.HoldMark{ReReview: true}) || !sameHoldMark(rec.Record.Holds["old"], core.HoldMark{Report: 3}) {
		t.Errorf("bound write = %+v, want the new mark beside the old one", w)
	}
	if _, marked := s.Units[unit].Flow.Engine.Holds["new"]; marked {
		t.Error("placeHold wrote into the snapshot's marks")
	}
	if _, err := f.Bound[0].Flow(nil); err == nil {
		t.Error("bound write without the hold's result succeeded")
	}
}

// TestHoldMarkEmpty checks that a mark is empty only when every field is
// zero, an empty credential list that is not nil counting as zero.
func TestHoldMarkEmpty(t *testing.T) {
	for name, tc := range map[string]struct {
		mark core.HoldMark
		want bool
	}{
		"zero":                  {core.HoldMark{}, true},
		"empty credential list": {core.HoldMark{Credentials: []string{}}, true},
		"report":                {core.HoldMark{Report: 3}, false},
		"re-review":             {core.HoldMark{ReReview: true}, false},
		"loop":                  {core.HoldMark{Loop: core.LoopReviewReturns}, false},
		"credentials":           {core.HoldMark{Credentials: []string{"npm"}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			if got := holdMarkEmpty(tc.mark); got != tc.want {
				t.Errorf("holdMarkEmpty(%+v) = %v, want %v", tc.mark, got, tc.want)
			}
		})
	}
}

// sameHoldMark reports whether a and b have the same fields, the credential
// lists compared by their elements.
func sameHoldMark(a, b core.HoldMark) bool {
	return a.Report == b.Report && a.ReReview == b.ReReview && a.Loop == b.Loop && slices.Equal(a.Credentials, b.Credentials)
}
