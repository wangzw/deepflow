package reconcile

import (
	"errors"
)

// timedJudgeRuns judges the rows 运行没有输出 and 运行不肯停下 of
// design-reconcile "停滞的清单" over the runs in progress. Runs produce no
// Found or Candidates entry: the result holds the runs to propose to flow and
// the records of flow to clear.
func timedJudgeRuns(s Snapshot, el Elapsed) (TimedResult, error) {
	var res TimedResult
	var errs []error

	// Of two records with one key, the later one counts.
	recorded := make(map[CauseKey]StallFact, len(s.Flow.Stalls))
	for _, st := range s.Flow.Stalls {
		if prev, ok := recorded[st.Key]; !ok || st.Since.After(prev.Since) {
			recorded[st.Key] = st
		}
	}

	for _, r := range s.Agent.Runs {
		if err := timedJudgeSilent(&res, s, el, recorded, r); err != nil {
			errs = append(errs, err)
		}
		if r.StopSentAt == nil {
			continue
		}
		if err := timedJudgeNotStopping(&res, s, el, recorded, r); err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return TimedResult{}, errors.Join(errs...)
	}
	return res, nil
}

// timedRunVerdict proposes st when it is over its limit and flow has no
// record of it, and clears the record when flow has one, st is not over and
// the situation has passed.
func timedRunVerdict(res *TimedResult, st RunStall, recorded, over, passed bool) {
	switch {
	case over && !recorded:
		res.Propose = append(res.Propose, st)
	case !over && recorded && passed:
		res.Clear = append(res.Clear, st)
	}
}

// timedJudgeSilent judges the silence of r: it starts at the last output, or
// at the start of the run, and restarts after a period in which the service
// or the sandbox backend was down. The restart ends the count, not the
// situation: a record of flow is cleared only once the run has had output
// after the record was written.
func timedJudgeSilent(res *TimedResult, s Snapshot, el Elapsed, recorded map[CauseKey]StallFact, r RunFact) error {
	limit, err := timedLimit(s.Limits, r.Project, timedLimitSilentFor)
	if err != nil {
		return err
	}
	key, err := RunSilentKey(r.ID)
	if err != nil {
		return err
	}
	rec, isRecorded := recorded[key]
	if isRecorded && rec.Since.IsZero() {
		return invalidKey("stall record %q of run %q has a zero Since", key, r.ID)
	}
	last, field := r.StartedAt, "StartedAt"
	if r.LastOutputAt != nil {
		last, field = *r.LastOutputAt, "LastOutputAt"
	}
	if last.IsZero() {
		return invalidKey("run %q has a zero %s", r.ID, field)
	}
	ex := timedExclusion(r.Project, "", "", PeriodSandboxBackendUnreachable)
	since := el.SilentSince(last, ex)
	passed := r.LastOutputAt != nil && r.LastOutputAt.After(rec.Since)
	timedRunVerdict(res, RunStall{
		Run: r.ID, Project: r.Project, Situation: SituationNoOutput, Key: key, Since: since,
	}, isRecorded, el.Waited(since, ex) > limit, passed)
	return nil
}

// timedJudgeNotStopping judges how long r has taken to exit since it was
// told to stop; r.StopSentAt is set.
func timedJudgeNotStopping(res *TimedResult, s Snapshot, el Elapsed, recorded map[CauseKey]StallFact, r RunFact) error {
	limit, err := timedLimit(s.Limits, r.Project, timedLimitStopGrace)
	if err != nil {
		return err
	}
	key, err := RunNotStoppingKey(r.ID)
	if err != nil {
		return err
	}
	if r.StopSentAt.IsZero() {
		return invalidKey("run %q has a zero StopSentAt", r.ID)
	}
	_, isRecorded := recorded[key]
	ex := timedExclusion(r.Project, "", "", PeriodSandboxBackendUnreachable)
	timedRunVerdict(res, RunStall{
		Run: r.ID, Project: r.Project, Situation: SituationNotStopping, Key: key, Since: *r.StopSentAt,
	}, isRecorded, el.Waited(*r.StopSentAt, ex) > limit, true)
	return nil
}
