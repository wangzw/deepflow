package github

import (
	"cmp"
	"fmt"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/github/conclude"
	"github.com/wangzw/deepflow/internal/external/github/reads"
)

// judge concludes the check data of one commit with conclude.Conclude.
func judge(d reads.CheckData) (external.Conclusion, error) {
	in, err := input(d)
	if err != nil {
		return external.Conclusion{}, err
	}
	return conclude.Conclude(in)
}

// input maps d onto conclude's input. Required.Unreadable stays false: reads
// refuses an unreadable protection before it judges.
func input(d reads.CheckData) (conclude.Input, error) {
	var in conclude.Input
	switch d.Scope {
	case reads.ScopeSegment:
		in.Scope = conclude.ScopeSegment
	case reads.ScopeBranch:
		in.Scope = conclude.ScopeTargetBranch
	default:
		return conclude.Input{}, fmt.Errorf("%w: github: check scope %q", external.ErrInvalid, string(d.Scope))
	}
	for _, r := range d.Required {
		in.Required.Checks = append(in.Required.Checks, conclude.RequiredCheck(r))
	}
	for _, c := range d.CheckRuns {
		run := conclude.CheckRun{
			ID: c.ID, Name: c.Name, AppID: c.AppID, SuiteID: c.SuiteID,
			Status: c.Status, Conclusion: c.Conclusion, Started: c.Started, Completed: c.Completed,
			URL: cmp.Or(c.HTMLURL, c.DetailsURL), AnnotationsRead: !c.AnnotationsUnreadable,
		}
		for _, a := range c.Annotations {
			run.Annotations = append(run.Annotations,
				conclude.Annotation{Path: a.Path, Line: a.StartLine, Level: a.Level, Message: a.Message})
		}
		in.CheckRuns = append(in.CheckRuns, run)
	}
	for _, s := range d.Statuses {
		in.Statuses = append(in.Statuses,
			conclude.Status{Context: s.Context, State: s.State, URL: s.TargetURL, Created: s.Created})
	}
	for _, w := range d.Runs {
		in.Runs = append(in.Runs, conclude.WorkflowRun{
			ID: w.ID, SuiteID: w.SuiteID, Name: w.Name, Path: w.Path, Event: w.Event,
			Status: w.Status, Conclusion: w.Conclusion, URL: w.HTMLURL, Started: w.Started, Updated: w.Updated,
		})
	}
	return in, nil
}
