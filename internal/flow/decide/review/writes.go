package review

import (
	"errors"
	"maps"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var errNoResult = errors.New("flow review: a bound write lacks the result of the hold it follows")

// runBy is the registrant of a write that is the run's own result.
func runBy(run ids.RunID, reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindRun, Run: run}, Reason: reason}
}

// engineBy is the registrant of a write the engine decides because of run.
func engineBy(run ids.RunID, reason string) port.By {
	return port.By{
		Registrant: port.Registrant{Kind: port.RegistrantKindEngine},
		Cause:      port.Cause{Kind: port.CauseKindRun, Run: run},
		Reason:     reason,
	}
}

// placeHold returns the hold of reason on unit. A mark that is not zero is
// written into the unit's engine record once the hold has its identifier.
func placeHold(s *core.Snapshot, unit ids.ItemID, reason flow.HoldReason, mark core.HoldMark, by port.By) core.Fragment {
	f := core.Fragment{Ledger: []port.LedgerWrite{port.PlaceHold{Item: unit, Reason: string(reason), By: by}}}
	if holdMarkEmpty(mark) {
		return f
	}
	rec := s.Units[unit].Flow.Engine
	f.Bound = []core.BoundWrite{{After: 0, Flow: func(r []port.WriteResult) (core.FlowWrite, error) {
		if len(r) < 1 {
			return nil, errNoResult
		}
		out := rec
		out.Holds = maps.Clone(rec.Holds)
		if out.Holds == nil {
			out.Holds = map[port.HoldID]core.HoldMark{}
		}
		out.Holds[r[0].Hold] = mark
		return core.EngineRecordWrite{Unit: unit, Record: out}, nil
	}}}
	return f
}

// holdMarkEmpty reports whether every field of m is zero, a Credentials slice
// that is empty but not nil counting as zero.
func holdMarkEmpty(m core.HoldMark) bool {
	return m.Report == 0 && !m.ReReview && m.Loop == "" && len(m.Credentials) == 0
}

// concluded returns s with the unit's engine record naming session as the
// review session whose conclusion the engine processed, adopted or
// discarded, so that no review resumes it (design-flow "启动、恢复和结束会话").
// A rule processing a conclusion builds its writes from it and ends with
// keepConcluded.
func concluded(s *core.Snapshot, unit ids.ItemID, session ids.SessionID) *core.Snapshot {
	u := *s.Units[unit]
	u.Flow.Engine.Concluded = session
	c := *s
	c.Units = maps.Clone(s.Units)
	c.Units[unit] = &u
	return &c
}

// keepConcluded appends to p the write of the unit's engine record in s,
// unless a bound write of p writes the record already: the bound flow writes
// of a conclusion's plan are the marks of the holds it places, each a whole
// record built from s.
func keepConcluded(s *core.Snapshot, unit ids.ItemID, p *core.Plan) {
	for _, b := range p.Bound {
		if b.Flow != nil {
			return
		}
	}
	p.Flow = append(p.Flow, core.EngineRecordWrite{Unit: unit, Record: s.Units[unit].Flow.Engine})
}

func queueEntry(task ids.ItemID, origin flow.QueueOrigin, unit ids.ItemID, at time.Time) core.FlowWrite {
	return core.QueueWrite{Task: task, Entry: core.QueueEntry{Origin: origin, Units: []ids.ItemID{unit}, Since: at}}
}

func mailboxEntry(task ids.ItemID, kind flow.MailboxKind, unit ids.ItemID, at time.Time) core.FlowWrite {
	return core.MailboxWrite{Task: task, Entry: core.MailboxEntry{Kind: kind, Units: []ids.ItemID{unit}, Since: at}}
}

func engineerItem(unit ids.ItemID, kind flow.EngineerItemKind, at time.Time) core.FlowWrite {
	return core.EngineerItemWrite{Unit: unit, Item: core.EngineerItem{Kind: kind, Since: at}}
}

// stall is the plan of an input whose payload is not the one the row's
// input carries.
func stall(row, detail string) core.Plan {
	return core.Plan{Row: row, Verdict: core.VerdictStall, Stall: &core.StallNote{Detail: detail}}
}

// openHold returns the unit's hold of reason that is not released yet.
func openHold(u *core.UnitView, reason flow.HoldReason) (port.Hold, bool) {
	for _, h := range u.Ledger.Holds {
		if h.Reason == string(reason) && h.ReleasedAt == nil {
			return h, true
		}
	}
	return port.Hold{}, false
}

func releaseHold(h port.Hold, by port.By) port.LedgerWrite {
	return port.ReleaseHold{Hold: h.ID, By: by}
}

// withTrain reports whether the unit was handed to train and its unboarding
// has not taken effect, which is what the approved state that follows a
// hand-over means.
func withTrain(s *core.Snapshot, unit ids.ItemID) bool {
	state, err := s.UnitState(unit)
	return err == nil && (state == flow.UnitOnTrain || state == flow.UnitHandlingTrainReport)
}

// markRework returns the write that sets the unit's train record for rework,
// the record being made from the approval when train has not reported yet.
func markRework(u *core.UnitView, unit ids.ItemID) core.FlowWrite {
	rec := core.TrainRecord{Hold: core.TrainHoldNone, Unboard: core.UnboardNone, Worktree: core.WorktreeWithTrain}
	if t := u.Flow.Train; t != nil {
		rec = *t
	} else if a := u.Ledger.ValidApproval; a != nil {
		rec.Approval, rec.Priority = a.ID, u.Ledger.Priority
	}
	rec.Rework = true
	return core.TrainRecordWrite{Unit: unit, Record: rec}
}
