package dispatch

import (
	"cmp"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// RetryNow dispatches one waiting session now for each reason that has
// stopped dispatch, as the user's retry control asks, and lifts a reason no
// session waits for. The platform token has nothing to retry.
func RetryNow(r *core.Rules, s *core.Snapshot) ([]core.FlowWrite, error) {
	var out []core.FlowWrite
	taken := trials(s, "")
	for _, stop := range s.ProjectView.DispatchStops {
		if stop.Reason == flow.DispatchStopPlatformToken {
			continue
		}
		w, picked, err := retryStep(r, s, stop, taken)
		if err != nil {
			return nil, err
		}
		if picked != nil {
			taken = append(taken, *picked)
		}
		out = append(out, w...)
	}
	return out, nil
}

// retryStep returns the writes of the retry of stop that is due: it lifts
// the reason when its trial is settled or no session waits, keeps it while
// the trial is still in flight, and otherwise picks the next trial, which
// it returns.
func retryStep(r *core.Rules, s *core.Snapshot, stop core.DispatchStop, taken []core.ObjectRef) ([]core.FlowWrite, *core.ObjectRef, error) {
	next := s.Now.Add(s.ProjectView.Policy.DispatchRetry)
	if t := stop.Trial; t != nil {
		if stop.Reason != flow.DispatchStopSandboxBackend || len(s.RunsOf(*t)) > 0 {
			return lift(s, stop), nil, nil
		}
		if advancing(s, *t) != nil {
			stop.RetryAt = &next
			return []core.FlowWrite{core.DispatchStopWrite{Stop: stop}, timerWrite(stop.Reason, next, false)}, nil, nil
		}
	}
	object, found, err := firstWaiting(r, s, taken)
	if err != nil {
		return nil, nil, err
	}
	if !found {
		return lift(s, stop), nil, nil
	}
	stop.RetryAt, stop.Trial, stop.TrialAt = &next, &object, &s.Now
	return []core.FlowWrite{core.DispatchStopWrite{Stop: stop}, timerWrite(stop.Reason, next, false)}, &object, nil
}

// trials lists the objects the stops other than except's last dispatched.
func trials(s *core.Snapshot, except flow.DispatchStopReason) []core.ObjectRef {
	var out []core.ObjectRef
	for _, d := range s.ProjectView.DispatchStops {
		if d.Trial != nil && d.Reason != except {
			out = append(out, *d.Trial)
		}
	}
	return out
}

func advancing(s *core.Snapshot, o core.ObjectRef) *core.ActionRef {
	switch o.Kind {
	case core.ObjectUnit:
		if u := s.Units[ids.ItemID(o.ID)]; u != nil {
			return u.Flow.Advancing
		}
	case core.ObjectTask:
		if t := s.Tasks[ids.ItemID(o.ID)]; t != nil {
			return t.Advancing
		}
	case core.ObjectProject:
		return s.ProjectView.Advancing
	}
	return nil
}

type candidate struct {
	object core.ObjectRef
	rank   int
	since  time.Time
}

// firstWaiting returns the first object, in the order of the design, whose
// next step starts or resumes a session and is held back only by dispatch
// stops: the registered rows propose the step and the registered
// precondition is asked on s without its stops. An object in skip, the
// trial of another reason, is not a candidate. Objects with a high priority
// or a queue entry about such a unit come first, then the object whose
// earliest thing to hand over is the oldest, then the lowest identifier.
func firstWaiting(r *core.Rules, s *core.Snapshot, skip []core.ObjectRef) (core.ObjectRef, bool, error) {
	free := *s
	free.ProjectView.DispatchStops = nil
	pre, _ := r.Precondition()
	var best *candidate
	for _, c := range candidates(s) {
		if slices.Contains(skip, c.object) {
			continue
		}
		n, ok, err := r.Proposed(&free, c.object)
		if err != nil {
			return core.ObjectRef{}, false, err
		}
		if !ok || n.Action == nil || !n.Action.Kind.Props().StartsSession ||
			(pre != nil && !pre(&free, n.Action.Object, n.Action.Kind)) {
			continue
		}
		if best == nil || before(c, *best) {
			best = &c
		}
	}
	if best == nil {
		return core.ObjectRef{}, false, nil
	}
	return best.object, true, nil
}

func before(a, b candidate) bool {
	if c := cmp.Or(cmp.Compare(a.rank, b.rank), a.since.Compare(b.since), cmp.Compare(a.object.ID, b.object.ID)); c != 0 {
		return c < 0
	}
	return a.object.Kind < b.object.Kind
}

// candidates lists the objects of the project that are not ended, with what
// orders them.
func candidates(s *core.Snapshot) []candidate {
	out := []candidate{{object: project, rank: 1, since: earliest(s.Now, s.ProjectView.DispatcherQueue, func(e core.DispatcherEntry) (time.Time, bool) { return e.Since, true })}}
	for id, u := range s.Units {
		if u.Ledger.Project != s.Project {
			continue
		}
		if state, err := s.UnitState(id); err != nil || state == flow.UnitEnded {
			continue
		}
		rank := 1
		if u.Ledger.Priority == port.PriorityHigh {
			rank = 0
		}
		out = append(out, candidate{
			object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(id)}, rank: rank,
			since: cmp.Or(earliest(time.Time{}, u.Flow.ForEngineer, func(i core.EngineerItem) (time.Time, bool) { return i.Since, true }), u.Ledger.StatusSince),
		})
	}
	for id, t := range s.Tasks {
		if t.Ledger.Project != s.Project {
			continue
		}
		if state, err := s.TaskState(id); err != nil || state == flow.TaskEnded {
			continue
		}
		rank, open := 1, func(e core.QueueEntry) (time.Time, bool) { return e.Since, e.HeldBack == nil && e.Taken == "" }
		for _, e := range t.Queue {
			if _, ok := open(e); ok && highPriority(s, e.Units) {
				rank = 0
			}
		}
		out = append(out, candidate{
			object: core.ObjectRef{Kind: core.ObjectTask, ID: string(id)}, rank: rank,
			since: cmp.Or(earliest(time.Time{}, t.Queue, open), t.Ledger.StatusSince),
		})
	}
	return out
}

func highPriority(s *core.Snapshot, units []ids.ItemID) bool {
	return slices.ContainsFunc(units, func(id ids.ItemID) bool {
		u := s.Units[id]
		return u != nil && u.Ledger.Priority == port.PriorityHigh
	})
}

// earliest returns the earliest time of the entries that count, or fallback
// when none does.
func earliest[T any](fallback time.Time, entries []T, at func(T) (time.Time, bool)) time.Time {
	var out time.Time
	for _, e := range entries {
		if t, ok := at(e); ok && (out.IsZero() || t.Before(out)) {
			out = t
		}
	}
	return cmp.Or(out, fallback)
}
