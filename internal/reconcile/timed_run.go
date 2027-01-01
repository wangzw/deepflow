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

	recorded := make(map[CauseKey]bool, len(s.Flow.Stalls))
	for _, st := range s.Flow.Stalls {
		recorded[st.Key] = true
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
// record of it, and clears the record when it is not over and flow has one.
func timedRunVerdict(res *TimedResult, recorded map[CauseKey]bool, st RunStall, over bool) {
	switch {
	case over && !recorded[st.Key]:
		res.Propose = append(res.Propose, st)
	case !over && recorded[st.Key]:
		res.Clear = append(res.Clear, st)
	}
}

// timedJudgeSilent judges the silence of r: it starts at the last output, or
// at the start of the run, and restarts after a period in which the service
// or the sandbox backend was down.
func timedJudgeSilent(res *TimedResult, s Snapshot, el Elapsed, recorded map[CauseKey]bool, r RunFact) error {
	limit, err := timedLimit(s.Limits, r.Project, timedLimitSilentFor)
	if err != nil {
		return err
	}
	key, err := RunSilentKey(r.ID)
	if err != nil {
		return err
	}
	ex := timedExclusion(r.Project, "", "", PeriodSandboxBackendUnreachable)
	last := r.StartedAt
	if r.LastOutputAt != nil {
		last = *r.LastOutputAt
	}
	since := el.SilentSince(last, ex)
	timedRunVerdict(res, recorded, RunStall{
		Run: r.ID, Project: r.Project, Situation: SituationNoOutput, Key: key, Since: since,
	}, el.Waited(since, ex) > limit)
	return nil
}

// timedJudgeNotStopping judges how long r has taken to exit since it was
// told to stop; r.StopSentAt is set.
func timedJudgeNotStopping(res *TimedResult, s Snapshot, el Elapsed, recorded map[CauseKey]bool, r RunFact) error {
	limit, err := timedLimit(s.Limits, r.Project, timedLimitStopGrace)
	if err != nil {
		return err
	}
	key, err := RunNotStoppingKey(r.ID)
	if err != nil {
		return err
	}
	ex := timedExclusion(r.Project, "", "", PeriodSandboxBackendUnreachable)
	timedRunVerdict(res, recorded, RunStall{
		Run: r.ID, Project: r.Project, Situation: SituationNotStopping, Key: key, Since: *r.StopSentAt,
	}, el.Waited(*r.StopSentAt, ex) > limit)
	return nil
}
