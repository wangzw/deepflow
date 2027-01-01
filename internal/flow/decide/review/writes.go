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
	if mark == (core.HoldMark{}) {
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
