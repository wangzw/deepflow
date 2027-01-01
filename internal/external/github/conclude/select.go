package conclude

import "strconv"

const (
	statusCompleted  = "completed"
	statusPending    = "pending"
	eventPush        = "push"
	conclusionFail   = "failure"
	conclusionStartF = "startup_failure"
)

var knownConclusions = map[string]bool{
	"success": true, "neutral": true, "skipped": true,
	"failure": true, "cancelled": true, "timed_out": true,
	"action_required": true, "startup_failure": true, "stale": true,
}

// check is one selected check: a check run or a commit status.
type check struct {
	run      *CheckRun
	status   *Status
	workflow *WorkflowRun
}

func (c check) finished() bool {
	if c.run != nil {
		return c.run.Status == statusCompleted && knownConclusions[c.run.Conclusion]
	}
	return c.status.State != statusPending
}

// newerThan reports whether c is newer than o. Between a check run and a status started and created at the same time,
// the check run is newer.
func (c check) newerThan(o check) bool {
	switch {
	case c.run != nil && o.run != nil:
		return c.run.ID > o.run.ID
	case c.status != nil && o.status != nil:
		if !c.status.Created.Equal(o.status.Created) {
			return c.status.Created.After(o.status.Created)
		}
		return c.status.ID > o.status.ID
	case c.run != nil:
		return c.run.Started.IsZero() || !c.run.Started.Before(o.status.Created)
	default:
		return !o.run.Started.IsZero() && c.status.Created.After(o.run.Started)
	}
}

// newest returns the newer of the newest check run and the newest status in cs. Comparing within each kind first
// keeps the result independent of the order of cs, which comparing across kinds alone does not.
func newest(cs []check) (check, bool) {
	var run, status check
	hasRun, hasStatus := false, false
	for _, c := range cs {
		if c.run != nil {
			if !hasRun || c.newerThan(run) {
				run, hasRun = c, true
			}
		} else if !hasStatus || c.newerThan(status) {
			status, hasStatus = c, true
		}
	}
	switch {
	case hasRun && hasStatus && status.newerThan(run):
		return status, true
	case hasRun:
		return run, true
	}
	return status, hasStatus
}

// workflowsBySuite maps a suite id to the workflow run in it with the highest id.
func workflowsBySuite(runs []WorkflowRun) map[int64]*WorkflowRun {
	m := make(map[int64]*WorkflowRun)
	for i := range runs {
		r := &runs[i]
		if r.SuiteID == 0 {
			continue
		}
		if o, ok := m[r.SuiteID]; !ok || r.ID > o.ID {
			m[r.SuiteID] = r
		}
	}
	return m
}

func workflowOf(m map[int64]*WorkflowRun, r *CheckRun) *WorkflowRun {
	if r.SuiteID == 0 {
		return nil
	}
	return m[r.SuiteID]
}

// selectRequired returns, per declared required check and in the same order, the newest candidate; found is false when there is none.
func selectRequired(in Input) (picked []check, found []bool) {
	byWorkflow := workflowsBySuite(in.Runs)
	for _, req := range in.Required.Checks {
		var cands []check
		for i := range in.CheckRuns {
			r := &in.CheckRuns[i]
			if r.Name == req.Context && (req.AppID == 0 || r.AppID == req.AppID) {
				cands = append(cands, check{run: r, workflow: workflowOf(byWorkflow, r)})
			}
		}
		if req.AppID == 0 {
			for i := range in.Statuses {
				if s := &in.Statuses[i]; s.Context == req.Context {
					cands = append(cands, check{status: s})
				}
			}
		}
		c, ok := newest(cands)
		picked = append(picked, c)
		found = append(found, ok)
	}
	return picked, found
}

// counted is what counts when no required check is declared.
type counted struct {
	runs            []WorkflowRun
	checks          []check
	startupFailures []WorkflowRun
}

func (c counted) empty() bool {
	return len(c.checks) == 0 && len(c.startupFailures) == 0
}

// selectCounted picks the counted workflow runs, the deciding check per key and the startup failures that no counted
// run of the same workflow file with a higher id replaces.
func selectCounted(in Input) counted {
	var out counted
	byWorkflow := workflowsBySuite(in.Runs)
	counts := func(r *WorkflowRun) bool {
		return in.Scope == ScopeSegment || r.Event == eventPush
	}

	suitesWithChecks := make(map[int64]bool)
	for i := range in.CheckRuns {
		if s := in.CheckRuns[i].SuiteID; s != 0 {
			suitesWithChecks[s] = true
		}
	}
	newestOfPath := make(map[string]int64)
	for _, r := range in.Runs {
		if counts(&r) {
			out.runs = append(out.runs, r)
			newestOfPath[r.Path] = max(newestOfPath[r.Path], r.ID)
		}
	}
	for _, r := range out.runs {
		if r.Status == statusCompleted && (r.Conclusion == conclusionFail || r.Conclusion == conclusionStartF) &&
			(r.SuiteID == 0 || !suitesWithChecks[r.SuiteID]) && r.ID == newestOfPath[r.Path] {
			out.startupFailures = append(out.startupFailures, r)
		}
	}

	groups := make(map[string][]check)
	var order []string
	add := func(key string, c check) {
		if _, ok := groups[key]; !ok {
			order = append(order, key)
		}
		groups[key] = append(groups[key], c)
	}
	for i := range in.CheckRuns {
		r := &in.CheckRuns[i]
		wf := workflowOf(byWorkflow, r)
		switch {
		case wf != nil && !counts(wf):
		case wf != nil:
			add("w\x00"+wf.Path+"\x00"+r.Name, check{run: r, workflow: wf})
		case in.Scope == ScopeSegment:
			add("a\x00"+strconv.FormatInt(r.AppID, 10)+"\x00"+r.Name, check{run: r})
		}
	}
	for i := range in.Statuses {
		s := &in.Statuses[i]
		add("s\x00"+s.Context, check{status: s})
	}
	for _, key := range order {
		if c, ok := newest(groups[key]); ok {
			out.checks = append(out.checks, c)
		}
	}
	return out
}
