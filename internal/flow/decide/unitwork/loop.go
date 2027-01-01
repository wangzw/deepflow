package unitwork

import (
	"errors"
	"maps"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/decide/loops"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var errNoHold = errors.New("flow unitwork: a bound write lacks the result of the hold it follows")

const (
	detailEngineerStuck = "engineer-stuck"
	detailBranchGone    = "work-branch-gone"
)

// withEngine returns a shallow copy of s in which unit's engine record is
// rec, so a fragment built from the snapshot keeps the writes already made
// to the record.
func withEngine(s *core.Snapshot, unit ids.ItemID, rec core.EngineRecord) *core.Snapshot {
	cp := *s
	cp.Units = maps.Clone(s.Units)
	u := *s.Units[unit]
	u.Flow.Engine = rec
	cp.Units[unit] = &u
	return &cp
}

// checkFailureRounds counts the failed checks of u since the later of its
// last submission and the last release of this loop's iteration-limit hold.
func checkFailureRounds(s *core.Snapshot, u *core.UnitView, rec core.EngineRecord) int {
	since := loops.Since(s, u.Ledger.ID, core.LoopSubmissionCheckFailures)
	if last, ok := lastSubmission(u); ok && last.RegisteredAt.After(since) {
		since = last.RegisteredAt
	}
	n := 0
	for _, f := range rec.CheckFailures {
		if f.At.After(since) {
			n++
		}
	}
	return n
}

// stuckRounds counts the holds placed for a stuck engineer of u since the
// last release of this loop's iteration-limit hold.
func stuckRounds(s *core.Snapshot, u *core.UnitView) int {
	since := loops.Since(s, u.Ledger.ID, core.LoopEngineerStuck)
	n := 0
	for _, h := range u.Ledger.Holds {
		if h.Reason == string(flow.HoldAwaitingArchitect) && h.Detail == detailEngineerStuck && h.PlacedAt.After(since) {
			n++
		}
	}
	return n
}

func openHold(u *core.UnitView, detail string) bool {
	for _, h := range u.Ledger.Holds {
		if h.ReleasedAt == nil && h.Reason == string(flow.HoldAwaitingArchitect) && h.Detail == detail {
			return true
		}
	}
	return false
}

// awaitingArchitect returns the writes of a hold that waits for the
// architect on u, whose mark is bound to the new hold, and the entry of
// origin in the queue of u's task; either is left out when it exists. rec is
// the engine record the mark is added to.
func awaitingArchitect(s *core.Snapshot, u *core.UnitView, rec core.EngineRecord, detail string, origin flow.QueueOrigin) core.Fragment {
	unit := u.Ledger.ID
	var f core.Fragment
	if !openHold(u, detail) {
		f.Ledger = []port.LedgerWrite{port.PlaceHold{
			Item: unit, Reason: string(flow.HoldAwaitingArchitect), Detail: detail, By: engineBy(detail),
		}}
		var mark core.HoldMark
		if t := u.Flow.Train; t != nil && t.Open != nil {
			mark.Report = t.Open.No
		}
		f.Bound = []core.BoundWrite{{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
			if len(r) < 1 {
				return nil, errNoHold
			}
			out := rec
			out.Holds = maps.Clone(rec.Holds)
			if out.Holds == nil {
				out.Holds = map[port.HoldID]core.HoldMark{}
			}
			out.Holds[r[0].Hold] = mark
			return core.EngineRecordWrite{Unit: unit, Record: out}, nil
		}}}
	}
	if !queuedFor(s, u, origin, nil) {
		f.Flow = []core.FlowWrite{queueEntry(s, u, origin, nil)}
	}
	return f
}
