package reconcile

import (
	"errors"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// timedJudgeFlow judges the rows 引擎的动作没有做 and 引擎的动作一直在重试 of
// design-reconcile "停滞的清单". It produces Found and Candidates only.
func timedJudgeFlow(s Snapshot, el Elapsed) (TimedResult, error) {
	var res TimedResult
	var errs []error

	waits := make(map[string][]WaitFact, len(s.Flow.Items))
	for _, it := range s.Flow.Items {
		waits[it.Object.ID] = it.Waits
	}

	for _, a := range s.Flow.Actions {
		if a.AtRetryLimit {
			continue
		}
		var err error
		switch {
		case a.Retrying && !a.CountsRetries:
			err = timedJudgeRetrying(&res, s, el, waits, a)
		case a.Running == "" && !a.Retrying:
			err = timedJudgeNotDone(&res, s, el, waits, a)
		}
		if err != nil {
			errs = append(errs, err)
		}
	}

	if len(errs) > 0 {
		return TimedResult{}, errors.Join(errs...)
	}
	return res, nil
}

// timedFlowExclusion returns the Exclusion that applies to the wait of
// action a: unreadable platform time for an action that needs the platform,
// and dispatch stop, project pause and hold of the action's item for one that
// starts a session.
func timedFlowExclusion(a FlowAction) Exclusion {
	var kinds []PeriodKind
	if a.NeedsPlatform {
		kinds = append(kinds, PeriodPlatformUnreadable)
	}
	if a.StartsSession {
		kinds = append(kinds, PeriodDispatchStopped, PeriodProjectPaused, PeriodHold)
	}
	return timedExclusion(a.Item.Project, "", ids.ItemID(a.Item.ID), kinds...)
}

// timedJudgeNotDone judges action a, which flow recorded and has not done
// and which is neither running nor retrying.
func timedJudgeNotDone(res *TimedResult, s Snapshot, el Elapsed, waits map[string][]WaitFact, a FlowAction) error {
	if a.CreatedAt.IsZero() {
		return invalidKey("flow action %q has a zero CreatedAt", a.ID)
	}
	if timedWaitsForUser(a.Cause, a.Item.Project, s.Ledger.Pending) {
		return nil
	}
	limit, err := timedLimit(s.Limits, a.Item.Project, timedLimitActionBlocked)
	if err != nil {
		return err
	}
	key, err := timedPendingKey(a.ID, a.Cause)
	if err != nil {
		return err
	}
	timedDueOrCandidate(res, timedAnomaly(key, Affected{
		Object: a.Item, Waiting: waits[a.Item.ID], Since: a.CreatedAt,
	}), el.Waited(a.CreatedAt, timedFlowExclusion(a)), limit)
	return nil
}

// timedJudgeRetrying judges action a, which retries without counting its
// retries.
func timedJudgeRetrying(res *TimedResult, s Snapshot, el Elapsed, waits map[string][]WaitFact, a FlowAction) error {
	if a.FirstFailureAt.IsZero() {
		return invalidKey("flow action %q has a zero FirstFailureAt", a.ID)
	}
	if timedWaitsForUser(a.Cause, a.Item.Project, s.Ledger.Pending) {
		return nil
	}
	limit, err := timedLimit(s.Limits, a.Item.Project, timedLimitRetrying)
	if err != nil {
		return err
	}
	key, err := timedActionKey(a.ID, a.Cause)
	if err != nil {
		return err
	}
	timedDueOrCandidate(res, timedAnomaly(key, Affected{
		Object: a.Item, Waiting: waits[a.Item.ID], Since: a.FirstFailureAt, LastError: a.LastError,
	}), el.Waited(a.FirstFailureAt, timedFlowExclusion(a)), limit)
	return nil
}
