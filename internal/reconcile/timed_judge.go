package reconcile

import (
	"cmp"
	"errors"
	"slices"
)

// JudgeTimed judges the nine timed rows of design-reconcile "停滞的清单" over
// s, using el for the time that is not counted, and returns the union of the
// rows. The error joins every fact that could not be keyed and every limit
// that is not resolved; with an error the result is empty and the check has
// failed. Results are ordered by key and object, so equal inputs give equal
// results.
func JudgeTimed(s Snapshot, el Elapsed) (TimedResult, error) {
	rows := []func(Snapshot, Elapsed) (TimedResult, error){
		timedJudgeRuns, timedJudgeTrain, timedJudgeFlow, timedJudgeMismatch, timedJudgePlatform,
	}
	var all TimedResult
	var errs []error
	for _, row := range rows {
		r, err := row(s, el)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		all.Found = append(all.Found, r.Found...)
		all.Candidates = append(all.Candidates, r.Candidates...)
		all.Propose = append(all.Propose, r.Propose...)
		all.Clear = append(all.Clear, r.Clear...)
	}
	if len(errs) > 0 {
		return TimedResult{}, errors.Join(errs...)
	}
	slices.SortStableFunc(all.Found, timedCompareAnomaly)
	slices.SortStableFunc(all.Candidates, timedCompareAnomaly)
	slices.SortStableFunc(all.Propose, timedCompareRunStall)
	slices.SortStableFunc(all.Clear, timedCompareRunStall)
	return all, nil
}

// timedCompareAnomaly orders anomalies by key, then by their first affected
// object.
func timedCompareAnomaly(a, b Anomaly) int {
	if c := cmp.Compare(a.Key, b.Key); c != 0 {
		return c
	}
	var oa, ob Object
	if len(a.Affected) > 0 {
		oa = a.Affected[0].Object
	}
	if len(b.Affected) > 0 {
		ob = b.Affected[0].Object
	}
	return cmp.Or(
		cmp.Compare(oa.Project, ob.Project),
		cmp.Compare(oa.Kind, ob.Kind),
		cmp.Compare(oa.ID, ob.ID),
	)
}

// timedCompareRunStall orders run stalls by run, then by situation.
func timedCompareRunStall(a, b RunStall) int {
	return cmp.Or(cmp.Compare(a.Run, b.Run), cmp.Compare(a.Situation, b.Situation))
}
