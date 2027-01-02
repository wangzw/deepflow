package dispatch

import (
	"encoding/json"
	"time"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

var project = core.ObjectRef{Kind: core.ObjectProject}

// Allows reports whether dispatch stops hold back an action of kind k about
// object: false when a stop is in force, k starts or resumes a session and
// object is not the one a retry dispatched, or the platform token is
// invalid.
func Allows(s *core.Snapshot, object core.ObjectRef, k core.ActionKind) bool {
	return core.DispatchAllows(s, object, k)
}

// Fail writes the failure of object for reason, which is one of the reasons
// a session or script step fails for: resetAt is the time the provider's
// error said the limit resets, zero when it gave none. It starts the stop
// with its stall record and its retry timer. On a stop already in force it
// keeps the stop; only a failure of the object the last retry dispatched, or
// any failure while no retry is out, clears the trial and arms the timer
// again.
func Fail(s *core.Snapshot, object core.ObjectRef, reason flow.DispatchStopReason, resetAt time.Time, detail string) []core.FlowWrite {
	due := retryTime(s, resetAt)
	stop, open := stopOf(s, reason)
	if !open {
		stop = core.DispatchStop{Reason: reason, Since: s.Now}
		return append([]core.FlowWrite{stallWrite(reason, detail, false)}, rearm(stop, due, resetAt, detail)...)
	}
	if stop.Trial != nil && *stop.Trial != object {
		return nil
	}
	return rearm(stop, due, resetAt, detail)
}

// Succeeded writes what the success of the trial object does to the stops
// whose retry dispatched it. With started false its run ended with an
// outcome other than login expired and rate limited: every reason lifts.
// With started true only its session started: a sandbox backend that could
// not be reached is then known to be reachable, and the other reasons wait
// for the next retry time.
func Succeeded(s *core.Snapshot, object core.ObjectRef, started bool) []core.FlowWrite {
	var out []core.FlowWrite
	for _, stop := range s.ProjectView.DispatchStops {
		if stop.Trial == nil || *stop.Trial != object || stop.Reason == flow.DispatchStopPlatformToken {
			continue
		}
		if !started || stop.Reason == flow.DispatchStopSandboxBackend {
			out = append(out, lift(s, stop)...)
		}
	}
	return out
}

// Returned writes what in, the end of a run that returned a valid result,
// does to the stops whose retry dispatched the object the run's session
// works on: every reason lifts, as Succeeded with started false. The rows
// that take a valid result call it; any other input, or a session the
// snapshot does not hold, writes nothing.
func Returned(s *core.Snapshot, in core.Input) []core.FlowWrite {
	r, ok := in.Payload.(core.RunInput)
	if !ok || r.Result == nil || s.Sessions[r.Session] == nil {
		return nil
	}
	return Succeeded(s, s.Sessions[r.Session].Object, false)
}

func stopOf(s *core.Snapshot, reason flow.DispatchStopReason) (core.DispatchStop, bool) {
	for _, d := range s.ProjectView.DispatchStops {
		if d.Reason == reason {
			return d, true
		}
	}
	return core.DispatchStop{}, false
}

// retryTime is resetAt when it is later than now, otherwise now plus the
// policy's interval.
func retryTime(s *core.Snapshot, resetAt time.Time) time.Time {
	if resetAt.After(s.Now) {
		return resetAt
	}
	return s.Now.Add(s.ProjectView.Policy.DispatchRetry)
}

// rearm writes stop as waiting for due with no trial out, and its timer.
func rearm(stop core.DispatchStop, due, resetAt time.Time, detail string) []core.FlowWrite {
	stop.RetryAt, stop.Trial, stop.TrialAt = &due, nil, nil
	if !resetAt.IsZero() {
		stop.ResetAt = &resetAt
	}
	stop.Detail = detail
	return []core.FlowWrite{core.DispatchStopWrite{Stop: stop}, timerWrite(stop.Reason, due, false)}
}

// lift ends stop: its record, its stall record and its timer.
func lift(s *core.Snapshot, stop core.DispatchStop) []core.FlowWrite {
	end := s.Now
	out := []core.FlowWrite{core.DispatchStopWrite{Stop: stop, End: &end}, stallWrite(stop.Reason, "", true)}
	if stop.RetryAt != nil {
		out = append(out, timerWrite(stop.Reason, *stop.RetryAt, true))
	}
	return out
}

func stallWrite(reason flow.DispatchStopReason, detail string, cleared bool) core.StallWrite {
	return core.StallWrite{
		Kind: flow.StallDispatchStop, Object: project,
		StopsDispatch: true, Reason: reason, Detail: detail, Cleared: cleared,
	}
}

func timerWrite(reason flow.DispatchStopReason, at time.Time, cancelled bool) core.TimerWrite {
	payload, _ := json.Marshal(string(reason))
	return core.TimerWrite{
		Key: "dispatch-retry/" + string(reason), Kind: core.InputTimerDispatchRetry,
		Object: project, At: at, Payload: payload, Cancelled: cancelled,
	}
}
