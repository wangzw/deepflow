package reconcile

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TimedResult is the outcome of judging the timed rows of design-reconcile
// "停滞的清单" over one Snapshot.
type TimedResult struct {
	// Found holds the objects over their limit whose key is not a marker under
	// which the engine stops dispatching: one Anomaly per object, with Source
	// SourceReconcile, StopsDispatch false and one Affected whose Since is the
	// anomaly's Since. Anomalies with the same key are not merged.
	Found []Anomaly
	// Candidates holds, shaped like Found, the objects below their limit
	// whose key is a shared marker and the objects whose key is a marker
	// under which the engine stops dispatching, over their limit or not. Each
	// belongs under an anomaly of the same key when there is one, and is not
	// an anomaly on its own.
	Candidates []Anomaly
	// Propose holds the runs over a limit for which Snapshot.Flow.Stalls has
	// no record with the run's key for that situation.
	Propose []RunStall
	// Clear holds the records of stalled runs whose run is still in progress
	// and no longer over the limit of that situation; a record of a run
	// without output also needs output after the record's Since.
	Clear []RunStall
}

// RunStall is one run in one stall situation, as StallSink takes it.
type RunStall struct {
	Run ids.RunID
	// Project is the run's project, empty for a run of the global assistant
	// session.
	Project   ids.ProjectID
	Situation Situation
	// Key is the RunSilentKey or RunNotStoppingKey of Run that matches
	// Situation.
	Key CauseKey
	// Since is when the wait of the situation started.
	Since time.Time
}

// timedLimitField names one field of ResolvedLimits and reads it.
type timedLimitField struct {
	name string
	of   func(ResolvedLimits) time.Duration
}

var (
	timedLimitSilentFor          = timedLimitField{"SilentFor", func(r ResolvedLimits) time.Duration { return r.SilentFor }}
	timedLimitStopGrace          = timedLimitField{"StopGrace", func(r ResolvedLimits) time.Duration { return r.StopGrace }}
	timedLimitSegmentBuild       = timedLimitField{"SegmentBuild", func(r ResolvedLimits) time.Duration { return r.SegmentBuild }}
	timedLimitSegmentCheck       = timedLimitField{"SegmentCheck", func(r ResolvedLimits) time.Duration { return r.SegmentCheck }}
	timedLimitActionBlocked      = timedLimitField{"ActionBlocked", func(r ResolvedLimits) time.Duration { return r.ActionBlocked }}
	timedLimitRetrying           = timedLimitField{"Retrying", func(r ResolvedLimits) time.Duration { return r.Retrying }}
	timedLimitMismatch           = timedLimitField{"Mismatch", func(r ResolvedLimits) time.Duration { return r.Mismatch }}
	timedLimitPlatformUnreadable = timedLimitField{"PlatformUnreadable", func(r ResolvedLimits) time.Duration { return r.PlatformUnreadable }}
)

// timedLimit returns the resolved limit f that applies to project.
func timedLimit(limits LimitSet, project ids.ProjectID, f timedLimitField) (time.Duration, error) {
	d := f.of(limits.For(project).Resolved)
	// A limit that is not positive was never resolved; it does not mean "no limit".
	if d > 0 {
		return d, nil
	}
	if project == "" {
		return 0, fmt.Errorf("reconcile: limit %s of the service default is not resolved (%v)", f.name, d)
	}
	return 0, fmt.Errorf("reconcile: limit %s of project %q is not resolved (%v)", f.name, project, d)
}

// timedExclusion returns the Exclusion of kinds over the given scope, with
// PeriodServiceNotRunning always among the kinds.
func timedExclusion(project ids.ProjectID, branch string, item ids.ItemID, kinds ...PeriodKind) Exclusion {
	return Exclusion{
		Kinds:   append([]PeriodKind{PeriodServiceNotRunning}, kinds...),
		Project: project,
		Branch:  branch,
		Item:    item,
	}
}

// timedAnomaly returns the anomaly of one timed object, which waits since
// a.Since.
func timedAnomaly(key CauseKey, a Affected) Anomaly {
	// The waits are copied so that the result shares no memory with the Snapshot.
	a.Waiting = slices.Clone(a.Waiting)
	return Anomaly{Key: key, Source: SourceReconcile, Affected: []Affected{a}, Since: a.Since}
}

// timedActionKey returns the key of the failing action id: its cause when
// that is a shared marker, else the action's own action-blocked key. The id
// and a cause that is set must both be valid.
func timedActionKey(id string, cause *CauseKey) (CauseKey, error) {
	own, err := ActionBlockedKey(id)
	if err != nil {
		return "", err
	}
	if cause == nil {
		return own, nil
	}
	k, err := ParseCauseKey(string(*cause))
	if err != nil {
		return "", fmt.Errorf("cause of action %q: %w", id, err)
	}
	if k.IsShared() {
		return k, nil
	}
	return own, nil
}

// timedPendingKey returns the key of the action id that flow recorded and
// has not done: its cause when that is a marker under which the engine stops
// dispatching, else the action's own action-pending key. The id and a cause
// that is set must both be valid.
func timedPendingKey(id string, cause *CauseKey) (CauseKey, error) {
	own, err := ActionPendingKey(id)
	if err != nil {
		return "", err
	}
	if cause == nil {
		return own, nil
	}
	k, err := ParseCauseKey(string(*cause))
	if err != nil {
		return "", fmt.Errorf("cause of action %q: %w", id, err)
	}
	if k.StopsDispatch() {
		return k, nil
	}
	return own, nil
}

// timedWaitsForUser reports whether an action of project blocked by cause
// waits for the user: cause is a credential marker and an unanswered pending
// item of project names that credential. Such an action is neither found nor
// a candidate.
func timedWaitsForUser(cause *CauseKey, project ids.ProjectID, pending []PendingFact) bool {
	if cause == nil || cause.Name() != nameCredential {
		return false
	}
	name := cause.Argument()
	if name == "" {
		return false
	}
	for _, p := range pending {
		if p.Unanswered && p.Project == project && p.Credential == name {
			return true
		}
	}
	return false
}

// timedDueOrCandidate adds a to res.Candidates when its key is a marker
// under which the engine stops dispatching: such a cause is an anomaly
// through the engine's stall record, not through the timed rows. Otherwise a
// goes to res.Found when waited exceeds limit, to res.Candidates when it does
// not and its key is a shared marker, and nowhere else.
func timedDueOrCandidate(res *TimedResult, a Anomaly, waited, limit time.Duration) {
	switch {
	case a.Key.StopsDispatch():
		res.Candidates = append(res.Candidates, a)
	case waited > limit:
		res.Found = append(res.Found, a)
	case a.Key.IsShared():
		res.Candidates = append(res.Candidates, a)
	}
}
