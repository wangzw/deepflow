package reads

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// CheckScope says what a CheckData is read for.
type CheckScope string

const (
	// ScopeSegment is the check data of a segment's check request.
	ScopeSegment CheckScope = "segment"
	// ScopeBranch is the check data of a branch head.
	ScopeBranch CheckScope = "branch"
)

// Valid reports whether s is one of the defined scopes.
func (s CheckScope) Valid() bool {
	return s == ScopeSegment || s == ScopeBranch
}

// CheckData is the raw check data of one commit, handed to a Judge. Strings
// are GitHub's own; a field GitHub leaves out or sets to null is the zero
// value.
type CheckData struct {
	Scope CheckScope
	// Head is the commit the data belongs to.
	Head string
	// Required are the checks the branch requires; empty means none are
	// declared.
	Required  []RequiredCheck
	CheckRuns []CheckRun
	Runs      []WorkflowRun
	// Statuses are the latest commit status of each context.
	Statuses []CommitStatus
}

// CheckRun is a check run of the commit's latest check suites.
type CheckRun struct {
	ID      int64
	Name    string
	AppID   int64
	SuiteID int64
	// Status is queued, in_progress or completed; Conclusion is empty until
	// the run completes.
	Status, Conclusion  string
	Started, Completed  time.Time
	HTMLURL, DetailsURL string
	AnnotationsCount    int
	// Annotations are read only for a completed run whose conclusion is not
	// success, neutral or skipped and that has annotations.
	Annotations []Annotation
	// AnnotationsUnreadable is set when reading the annotations was refused
	// or found nothing.
	AnnotationsUnreadable bool
}

// Annotation is a location a check run reports.
type Annotation struct {
	Path                  string
	StartLine, EndLine    int
	Level, Title, Message string
}

// WorkflowRun is a workflow run of the commit.
type WorkflowRun struct {
	ID                 int64
	Name, Path, Event  string
	HeadBranch         string
	Status, Conclusion string
	SuiteID            int64
	Attempt            int
	HTMLURL            string
	Started, Updated   time.Time
}

// CommitStatus is the latest status of one context of the commit.
type CommitStatus struct {
	Context, State, TargetURL string
	Created, Updated          time.Time
}

var _ forge.Reader = (*Reader)(nil)

// BranchConclusion judges the checks of branch at head.
func (r *Reader) BranchConclusion(ctx context.Context, repo forge.Repo, branch, head string) (external.Conclusion, error) {
	path, err := repoPath(repo)
	if err != nil {
		return external.Conclusion{}, err
	}
	if err = errors.Join(checkBranch(branch), checkCommit(head)); err != nil {
		return external.Conclusion{}, err
	}
	data, err := r.checkData(ctx, path, ScopeBranch, branch, head)
	if err != nil {
		return external.Conclusion{}, err
	}
	return r.judgeData(data)
}

// SegmentConclusion judges the check request req of a segment at head
// against the checks target requires, and reads whether the request is open.
func (r *Reader) SegmentConclusion(ctx context.Context, repo forge.Repo, req external.CheckRequestRef, head, target string) (forge.SegmentResult, error) {
	path, err := repoPath(repo)
	if err != nil {
		return forge.SegmentResult{}, err
	}
	if err = errors.Join(checkRef(req.Ref), checkBranch(target), checkCommit(head)); err != nil {
		return forge.SegmentResult{}, err
	}
	data, err := r.checkData(ctx, path, ScopeSegment, target, head)
	if err != nil {
		return forge.SegmentResult{}, err
	}
	var pull struct {
		State string `json:"state"`
	}
	if err = r.get(ctx, path+"/pulls/"+req.Ref, nil, &pull); err != nil {
		return forge.SegmentResult{}, err
	}
	c, err := r.judgeData(data)
	if err != nil {
		return forge.SegmentResult{}, err
	}
	return forge.SegmentResult{Conclusion: c, RequestOpen: pull.State == "open"}, nil
}

func (r *Reader) judgeData(data CheckData) (external.Conclusion, error) {
	if r.judge == nil {
		return external.Conclusion{}, errors.New("reads: no judge to judge the check data")
	}
	return r.judge(data)
}

// checkData reads the required checks of branch and the check data of head.
func (r *Reader) checkData(ctx context.Context, path string, scope CheckScope, branch, head string) (CheckData, error) {
	required, err := r.requiredChecks(ctx, path, branch)
	if err != nil {
		return CheckData{}, err
	}
	data := CheckData{Scope: scope, Head: head, Required: required}
	commit := path + "/commits/" + head
	if data.CheckRuns, err = r.checkRuns(ctx, commit); err != nil {
		return CheckData{}, err
	}
	if data.Runs, err = r.workflowRuns(ctx, path, head); err != nil {
		return CheckData{}, err
	}
	if data.Statuses, err = r.commitStatuses(ctx, commit); err != nil {
		return CheckData{}, err
	}
	for i := range data.CheckRuns {
		if err = r.annotate(ctx, path, &data.CheckRuns[i]); err != nil {
			return CheckData{}, err
		}
	}
	return data, nil
}

func (r *Reader) checkRuns(ctx context.Context, commit string) ([]CheckRun, error) {
	type raw struct {
		ID          int64     `json:"id"`
		Name        string    `json:"name"`
		Status      string    `json:"status"`
		Conclusion  string    `json:"conclusion"`
		StartedAt   time.Time `json:"started_at"`
		CompletedAt time.Time `json:"completed_at"`
		HTMLURL     string    `json:"html_url"`
		DetailsURL  string    `json:"details_url"`
		Output      struct {
			AnnotationsCount int `json:"annotations_count"`
		} `json:"output"`
		CheckSuite struct {
			ID int64 `json:"id"`
		} `json:"check_suite"`
		App struct {
			ID int64 `json:"id"`
		} `json:"app"`
	}
	type page struct {
		CheckRuns []raw `json:"check_runs"`
	}
	all, err := readPages(ctx, r, "check runs of "+commit, commit+"/check-runs", url.Values{"filter": {"latest"}},
		func(p *page) []raw { return p.CheckRuns })
	if err != nil {
		return nil, err
	}
	runs := make([]CheckRun, len(all))
	for i, c := range all {
		runs[i] = CheckRun{
			ID: c.ID, Name: c.Name, AppID: c.App.ID, SuiteID: c.CheckSuite.ID,
			Status: c.Status, Conclusion: c.Conclusion,
			Started: c.StartedAt, Completed: c.CompletedAt,
			HTMLURL: c.HTMLURL, DetailsURL: c.DetailsURL,
			AnnotationsCount: c.Output.AnnotationsCount,
		}
	}
	return runs, nil
}

func (r *Reader) workflowRuns(ctx context.Context, path, head string) ([]WorkflowRun, error) {
	type raw struct {
		ID           int64     `json:"id"`
		Name         string    `json:"name"`
		Path         string    `json:"path"`
		Event        string    `json:"event"`
		HeadBranch   string    `json:"head_branch"`
		Status       string    `json:"status"`
		Conclusion   string    `json:"conclusion"`
		CheckSuiteID int64     `json:"check_suite_id"`
		RunAttempt   int       `json:"run_attempt"`
		HTMLURL      string    `json:"html_url"`
		RunStartedAt time.Time `json:"run_started_at"`
		UpdatedAt    time.Time `json:"updated_at"`
	}
	type page struct {
		WorkflowRuns []raw `json:"workflow_runs"`
	}
	all, err := readPages(ctx, r, "workflow runs of "+head, path+"/actions/runs", url.Values{"head_sha": {head}},
		func(p *page) []raw { return p.WorkflowRuns })
	if err != nil {
		return nil, err
	}
	runs := make([]WorkflowRun, len(all))
	for i, w := range all {
		runs[i] = WorkflowRun{
			ID: w.ID, Name: w.Name, Path: w.Path, Event: w.Event, HeadBranch: w.HeadBranch,
			Status: w.Status, Conclusion: w.Conclusion, SuiteID: w.CheckSuiteID,
			Attempt: w.RunAttempt, HTMLURL: w.HTMLURL, Started: w.RunStartedAt, Updated: w.UpdatedAt,
		}
	}
	return runs, nil
}

// commitStatuses reads the combined status of the commit, whose statuses are
// the latest of each context, page by page until it holds the total_count the
// reply states. An empty page before that, or more than maxPages pages, is an
// error, since the rest would go unjudged.
func (r *Reader) commitStatuses(ctx context.Context, commit string) ([]CommitStatus, error) {
	var statuses []CommitStatus
	for page := 1; page <= maxPages; page++ {
		var reply struct {
			TotalCount int `json:"total_count"`
			Statuses   []struct {
				Context   string    `json:"context"`
				State     string    `json:"state"`
				TargetURL string    `json:"target_url"`
				CreatedAt time.Time `json:"created_at"`
				UpdatedAt time.Time `json:"updated_at"`
			} `json:"statuses"`
		}
		q := url.Values{"per_page": {strconv.Itoa(perPage)}, "page": {strconv.Itoa(page)}}
		if err := r.get(ctx, commit+"/status", q, &reply); err != nil {
			return nil, err
		}
		for _, s := range reply.Statuses {
			statuses = append(statuses, CommitStatus{
				Context: s.Context, State: s.State, TargetURL: s.TargetURL, Created: s.CreatedAt, Updated: s.UpdatedAt,
			})
		}
		if len(statuses) >= reply.TotalCount {
			return statuses, nil
		}
		if len(reply.Statuses) == 0 {
			return nil, fmt.Errorf("reads: GET %s/status: page %d is empty after %d of %d statuses", commit, page, len(statuses), reply.TotalCount)
		}
	}
	return nil, fmt.Errorf("reads: GET %s/status: more than %d pages of %d statuses; longer lists are not read", commit, maxPages, perPage)
}

// annotate reads the annotations of run when it completed unsuccessfully and
// has some. Not found and refused replies mark them unreadable; any other
// failure is returned.
func (r *Reader) annotate(ctx context.Context, path string, run *CheckRun) error {
	if run.Status != "completed" || run.AnnotationsCount <= 0 ||
		slices.Contains([]string{"success", "neutral", "skipped"}, run.Conclusion) {
		return nil
	}
	type raw struct {
		Path      string `json:"path"`
		StartLine int    `json:"start_line"`
		EndLine   int    `json:"end_line"`
		Level     string `json:"annotation_level"`
		Title     string `json:"title"`
		Message   string `json:"message"`
	}
	id := strconv.FormatInt(run.ID, 10)
	all, err := readPages(ctx, r, "annotations of check run "+id, path+"/check-runs/"+id+"/annotations", nil,
		func(p *[]raw) []raw { return *p })
	if errors.Is(err, external.ErrNotFound) || errors.Is(err, external.ErrRejected) {
		run.AnnotationsUnreadable = true
		return nil
	}
	if err != nil {
		return err
	}
	for _, a := range all {
		run.Annotations = append(run.Annotations, Annotation(a))
	}
	return nil
}
