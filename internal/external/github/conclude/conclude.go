package conclude

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/external"
)

const unreadableRequiredText = "the required checks of the target branch cannot be read without admin permission on the repository"

type verdict int

// verdictPending must stay the zero value: a value missing from the maps below reads as it.
const (
	verdictPending verdict = iota
	verdictPassed
	verdictFailed
)

var runVerdicts = map[string]verdict{
	"success": verdictPassed, "neutral": verdictPassed, "skipped": verdictPassed,
	"failure": verdictFailed, "cancelled": verdictFailed, "timed_out": verdictFailed,
	"action_required": verdictFailed, "startup_failure": verdictFailed, "stale": verdictFailed,
}

var statusVerdicts = map[string]verdict{
	"success": verdictPassed, "failure": verdictFailed, "error": verdictFailed,
}

func (c check) verdict() verdict {
	if !c.finished() {
		return verdictPending
	}
	if c.run != nil {
		return runVerdicts[c.run.Conclusion]
	}
	return statusVerdicts[c.status.State]
}

// judgement is a conclusion state with the counted checks, each once, and the startup-failed runs it rests on.
type judgement struct {
	state   external.ConclusionState
	checks  []check
	startup []WorkflowRun
}

func judge(in Input) (judgement, error) {
	if !in.Scope.Valid() {
		return judgement{}, fmt.Errorf("%w: unknown scope %q", external.ErrInvalid, string(in.Scope))
	}
	if in.Required.Unreadable {
		return judgement{}, &external.RejectedError{Text: unreadableRequiredText}
	}
	if len(in.Required.Checks) > 0 {
		return judgeRequired(in), nil
	}
	return judgeCounted(in), nil
}

func judgeRequired(in Input) judgement {
	picked, found := selectRequired(in)
	var j judgement
	failed, pending := false, false
	seen := make(map[check]bool)
	for i, c := range picked {
		if !found[i] {
			pending = true
			continue
		}
		switch c.verdict() {
		case verdictFailed:
			failed = true
		case verdictPending:
			pending = true
		}
		if !seen[c] {
			seen[c] = true
			j.checks = append(j.checks, c)
		}
	}
	j.state = stateOf(failed, pending)
	return j
}

func judgeCounted(in Input) judgement {
	sel := selectCounted(in)
	j := judgement{checks: sel.checks, startup: sel.startupFailures}
	failed, pending := len(sel.startupFailures) > 0, sel.empty()
	for _, r := range sel.runs {
		if r.Status != statusCompleted {
			pending = true
		}
	}
	for _, c := range sel.checks {
		switch c.verdict() {
		case verdictFailed:
			failed = true
		case verdictPending:
			pending = true
		}
	}
	j.state = stateOf(failed && !pending, pending)
	return j
}

func stateOf(failed, pending bool) external.ConclusionState {
	switch {
	case failed:
		return external.ConclusionFailed
	case pending:
		return external.ConclusionPending
	}
	return external.ConclusionPassed
}

// Conclude judges the conclusion of the checks on the commit in, with the runs of the counted checks and, when the
// conclusion is failed, the evidence of each failed one. Runs are sorted by name, URL, start and end, and Evidence by
// name, log link and class. It returns an error wrapping external.ErrInvalid for an unknown scope, and a
// *external.RejectedError when the required checks are unreadable.
func Conclude(in Input) (external.Conclusion, error) {
	j, err := judge(in)
	if err != nil {
		return external.Conclusion{}, err
	}
	out := external.Conclusion{State: j.state}
	for _, c := range j.checks {
		out.Runs = append(out.Runs, runOf(c, in.Statuses))
	}
	for _, r := range j.startup {
		out.Runs = append(out.Runs, external.Run{Name: r.Name, URL: r.URL, Started: r.Started, Ended: r.Updated})
	}
	if j.state == external.ConclusionFailed {
		for _, c := range j.checks {
			if c.verdict() == verdictFailed {
				out.Evidence = append(out.Evidence, evidenceOf(c))
			}
		}
		for _, r := range j.startup {
			out.Evidence = append(out.Evidence, startupEvidence(r))
		}
	}
	slices.SortStableFunc(out.Runs, func(a, b external.Run) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.URL, b.URL), a.Started.Compare(b.Started),
			a.Ended.Compare(b.Ended))
	})
	slices.SortStableFunc(out.Evidence, func(a, b external.Evidence) int {
		return cmp.Or(cmp.Compare(a.Check, b.Check), cmp.Compare(a.LogURL, b.LogURL), cmp.Compare(a.Class, b.Class))
	})
	return out, nil
}

// runOf gives the run of c, ended only when c has passed or failed.
func runOf(c check, statuses []Status) external.Run {
	ended := c.verdict() != verdictPending
	if c.run != nil {
		r := external.Run{Name: c.run.Name, URL: c.run.URL, Started: c.run.Started}
		if ended {
			r.Ended = c.run.Completed
		}
		return r
	}
	r := external.Run{Name: c.status.Context, URL: c.status.URL, Started: c.status.Created}
	for _, s := range statuses {
		if s.Context == c.status.Context && s.Created.Before(r.Started) {
			r.Started = s.Created
		}
	}
	if ended {
		r.Ended = c.status.Created
	}
	return r
}

// AnnotationsWanted returns, in ascending order, the ids of the check runs whose annotations Conclude would use for
// the evidence. It returns nil when the conclusion would not be failed, when the scope is unknown and when the
// required checks are unreadable.
func AnnotationsWanted(in Input) []int64 {
	j, err := judge(in)
	if err != nil || j.state != external.ConclusionFailed {
		return nil
	}
	var ids []int64
	for _, c := range j.checks {
		if c.run == nil || c.verdict() != verdictFailed {
			continue
		}
		if c.run.Conclusion == conclusionFail || c.run.Conclusion == conclusionCancelled {
			ids = append(ids, c.run.ID)
		}
	}
	slices.Sort(ids)
	return ids
}
