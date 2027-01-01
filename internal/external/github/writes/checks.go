package writes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	checkRequestTitle = "deepflow: run the checks of %s for %s"
	checkRequestBody  = "Opened by deepflow to run the checks of a merge segment."
)

// pullReply is the part of a GitHub pull request this package reads.
type pullReply struct {
	Number  int64  `json:"number"`
	HTMLURL string `json:"html_url"`
	State   string `json:"state"`
	Head    struct {
		Ref string `json:"ref"`
		SHA string `json:"sha"`
	} `json:"head"`
}

func (p pullReply) ref() external.CheckRequestRef {
	return external.CheckRequestRef{Ref: refText(p.Number), URL: p.HTMLURL}
}

// runReply is the part of a GitHub workflow run this package reads.
type runReply struct {
	ID         int64  `json:"id"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	RunAttempt int    `json:"run_attempt"`
}

// failedRun reports whether r completed without passing.
func (r runReply) failedRun() bool {
	if r.Status != "completed" {
		return false
	}
	switch r.Conclusion {
	case "failure", "cancelled", "timed_out", "startup_failure":
		return true
	}
	return false
}

// unfinishedRun reports whether r has not completed.
func (r runReply) unfinishedRun() bool {
	switch r.Status {
	case "queued", "in_progress", "waiting", "requested", "pending":
		return true
	}
	return false
}

// decode unmarshals a reply body read from method and path.
func decode(method, path string, body []byte, v any) error {
	if err := json.Unmarshal(body, v); err != nil {
		return fmt.Errorf("%s %s: decode reply: %w", method, path, err)
	}
	return nil
}

// checkTarget holds the checked arguments of a check request operation.
type checkTarget struct {
	r      repository
	branch string
	target string
	head   string
}

func newCheckTarget(repo forge.Repo, op forge.Op) (checkTarget, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return checkTarget{}, err
	}
	for _, b := range []string{op.Branch, op.Target} {
		if err := checkBranch(b); err != nil {
			return checkTarget{}, err
		}
	}
	if err := checkCommit(op.Head); err != nil {
		return checkTarget{}, err
	}
	return checkTarget{r: r, branch: op.Branch, target: op.Target, head: op.Head}, nil
}

// findPullRequest returns the pull request from the branch to the target,
// open or closed: the open one is preferred, otherwise the highest number.
func (w *Writer) findPullRequest(ctx context.Context, t checkTarget) (pullReply, bool, error) {
	var best pullReply
	var found bool
	path := t.r.path("pulls")
	query := url.Values{"head": {t.r.owner + ":" + t.branch}, "base": {t.target}, "state": {"all"}}
	err := w.getPages(ctx, "pull request list", path, query, func(body []byte) (int, error) {
		var list []pullReply
		if err := decode(http.MethodGet, path, body, &list); err != nil {
			return 0, err
		}
		for _, p := range list {
			better := !found || (p.State == "open" && best.State != "open") ||
				((p.State == "open") == (best.State == "open") && p.Number > best.Number)
			if better {
				best, found = p, true
			}
		}
		return len(list), nil
	})
	return best, found, err
}

// getPullRequest reads the pull request req names.
func (w *Writer) getPullRequest(ctx context.Context, r repository, req external.CheckRequestRef) (pullReply, error) {
	n, err := refNumber(req.Ref)
	if err != nil {
		return pullReply{}, err
	}
	path := r.path("pulls", refText(n))
	_, body, err := w.transport.Get(ctx, path, nil, false)
	if err != nil {
		return pullReply{}, err
	}
	var p pullReply
	return p, decode(http.MethodGet, path, body, &p)
}

// existing returns the request found for t, or ErrMismatch when its head is
// not the op's head.
func (w *Writer) existing(ctx context.Context, t checkTarget) (pullReply, bool, error) {
	p, found, err := w.findPullRequest(ctx, t)
	if err != nil || !found {
		return pullReply{}, false, err
	}
	if p.Head.SHA != t.head {
		return pullReply{}, false, fmt.Errorf("%w: check request %d has head %s, not %s", external.ErrMismatch, p.Number, p.Head.SHA, t.head)
	}
	return p, true, nil
}

// applyStartCheck returns the request that exists for the branch and target,
// open or closed, and opens one when there is none.
func (w *Writer) applyStartCheck(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	t, err := newCheckTarget(repo, op)
	if err != nil {
		return forge.Outcome{}, err
	}
	p, found, err := w.existing(ctx, t)
	if err != nil {
		return forge.Outcome{}, err
	}
	if found {
		return forge.Outcome{Request: p.ref()}, nil
	}
	payload := map[string]any{
		"head":  t.branch,
		"base":  t.target,
		"title": fmt.Sprintf(checkRequestTitle, t.branch, t.target),
		"body":  checkRequestBody,
	}
	path := t.r.path("pulls")
	reply, err := w.sendOK(ctx, http.MethodPost, path, payload)
	if err != nil {
		if !errors.Is(err, external.ErrRejected) {
			return forge.Outcome{}, err
		}
		p, found, lerr := w.existing(ctx, t)
		if lerr != nil && errors.Is(lerr, external.ErrMismatch) {
			return forge.Outcome{}, lerr
		}
		if lerr != nil || !found {
			return forge.Outcome{}, err
		}
		return forge.Outcome{Request: p.ref()}, nil
	}
	var created pullReply
	if err := decode(http.MethodPost, path, reply, &created); err != nil {
		return forge.Outcome{}, err
	}
	if created.Head.SHA != t.head {
		return forge.Outcome{}, fmt.Errorf("%w: created check request %d has head %s, not %s", external.ErrMismatch, created.Number, created.Head.SHA, t.head)
	}
	return forge.Outcome{Request: created.ref()}, nil
}

// verifyStartCheck is applied when a request for the branch and target
// exists and has the op's head.
func (w *Writer) verifyStartCheck(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	t, err := newCheckTarget(repo, op)
	if err != nil {
		return forge.Verdict{}, err
	}
	p, found, err := w.existing(ctx, t)
	if err != nil || !found {
		return forge.Verdict{}, err
	}
	return forge.Verdict{Applied: true, Outcome: forge.Outcome{Request: p.ref()}}, nil
}

// requestRuns returns the workflow runs of the head of req on its branch.
func (w *Writer) requestRuns(ctx context.Context, repo forge.Repo, req external.CheckRequestRef) ([]runReply, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return nil, err
	}
	p, err := w.getPullRequest(ctx, r, req)
	if err != nil {
		return nil, err
	}
	return w.branchRuns(ctx, r, p.Head.Ref, p.Head.SHA)
}

// tipRuns checks the branch and head of op and returns the workflow runs of
// the head on the branch.
func (w *Writer) tipRuns(ctx context.Context, repo forge.Repo, op forge.Op) (repository, []runReply, error) {
	r, err := checkBranchOp(repo, op.Branch, op.Head)
	if err != nil {
		return repository{}, nil, err
	}
	runs, err := w.branchRuns(ctx, r, op.Branch, op.Head)
	return r, runs, err
}

// branchRuns returns the workflow runs of head on branch, whatever their
// event, ordered by id. The list gives the ids only; each run is read by id
// because the list lags.
func (w *Writer) branchRuns(ctx context.Context, r repository, branch, head string) ([]runReply, error) {
	var ids []int64
	path := r.path("actions", "runs")
	query := url.Values{"head_sha": {head}, "branch": {branch}}
	err := w.getPages(ctx, "workflow run list", path, query, func(body []byte) (int, error) {
		var list struct {
			Runs []runReply `json:"workflow_runs"`
		}
		if derr := decode(http.MethodGet, path, body, &list); derr != nil {
			return 0, derr
		}
		for _, run := range list.Runs {
			ids = append(ids, run.ID)
		}
		return len(list.Runs), nil
	})
	if err != nil {
		return nil, err
	}
	slices.Sort(ids)
	ids = slices.Compact(ids)
	runs := make([]runReply, 0, len(ids))
	for _, id := range ids {
		runPath := r.path("actions", "runs", strconv.FormatInt(id, 10))
		_, body, err := w.transport.Get(ctx, runPath, nil, false)
		if err != nil {
			return nil, err
		}
		var run runReply
		if err := decode(http.MethodGet, runPath, body, &run); err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, nil
}

// rerunCount is the sum of the re-runs of runs.
func rerunCount(runs []runReply) int {
	var n int
	for _, run := range runs {
		n += max(run.RunAttempt-1, 0)
	}
	return n
}

// sendRuns sends POST .../actions/runs/{id}/{action} for each run and returns
// how many were accepted and the errors of the others. A refusal with status
// ignored (0 for none) is neither accepted nor an error.
func (w *Writer) sendRuns(ctx context.Context, r repository, runs []runReply, action string, ignored int) (accepted int, errs []error) {
	for _, run := range runs {
		status, _, err := w.sendRef(ctx, http.MethodPost, r.path("actions", "runs", strconv.FormatInt(run.ID, 10), action), nil)
		switch {
		case err == nil:
			accepted++
		case status == ignored && errors.Is(err, external.ErrRejected):
		default:
			errs = append(errs, err)
		}
	}
	return accepted, errs
}

// firstError returns the first error wrapping external.ErrUnknown, else the
// first error, else nil.
func firstError(errs []error) error {
	for _, err := range errs {
		if errors.Is(err, external.ErrUnknown) {
			return err
		}
	}
	if len(errs) > 0 {
		return errs[0]
	}
	return nil
}

// rerunFailed re-runs the failed jobs of every run that completed without
// passing. None is success with nothing sent; one accepted re-run is success.
func (w *Writer) rerunFailed(ctx context.Context, r repository, runs []runReply) error {
	failed := slices.DeleteFunc(runs, func(run runReply) bool { return !run.failedRun() })
	accepted, errs := w.sendRuns(ctx, r, failed, "rerun-failed-jobs", 0)
	if accepted > 0 {
		return nil
	}
	return firstError(errs)
}

// rerunVerdict reports the re-run count of runs. Before a send it is applied
// when no run completed without passing; after one, when the count exceeds
// the count before it.
func rerunVerdict(runs []runReply, sent *forge.Sent) forge.Verdict {
	n := rerunCount(runs)
	if sent == nil {
		return forge.Verdict{Applied: !slices.ContainsFunc(runs, runReply.failedRun), Reruns: n}
	}
	return forge.Verdict{Applied: n > sent.Reruns, Reruns: n}
}

// applyRetryCheck re-runs the failed jobs of the request's workflow runs.
func (w *Writer) applyRetryCheck(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	runs, err := w.requestRuns(ctx, repo, op.Request)
	if err != nil {
		return forge.Outcome{}, err
	}
	r, err := parseRepo(repo)
	if err != nil {
		return forge.Outcome{}, err
	}
	return forge.Outcome{}, w.rerunFailed(ctx, r, runs)
}

// verifyRetryCheck judges the re-run of the request's workflow runs.
func (w *Writer) verifyRetryCheck(ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	runs, err := w.requestRuns(ctx, repo, op.Request)
	if err != nil {
		return forge.Verdict{}, err
	}
	return rerunVerdict(runs, sent), nil
}

// applyRetryBranchCheck re-runs the failed jobs of the workflow runs of Head
// on Branch.
func (w *Writer) applyRetryBranchCheck(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, runs, err := w.tipRuns(ctx, repo, op)
	if err != nil {
		return forge.Outcome{}, err
	}
	return forge.Outcome{}, w.rerunFailed(ctx, r, runs)
}

// verifyRetryBranchCheck judges the re-run of the workflow runs of Head on
// Branch.
func (w *Writer) verifyRetryBranchCheck(ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	_, runs, err := w.tipRuns(ctx, repo, op)
	if err != nil {
		return forge.Verdict{}, err
	}
	return rerunVerdict(runs, sent), nil
}

// applyCancelCheck cancels every unfinished workflow run of the request. A
// 409 refusal is ignored: the run completed meanwhile. Any other refusal, such
// as 403 without permission, is returned.
func (w *Writer) applyCancelCheck(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	runs, err := w.requestRuns(ctx, repo, op.Request)
	if err != nil {
		return forge.Outcome{}, err
	}
	r, err := parseRepo(repo)
	if err != nil {
		return forge.Outcome{}, err
	}
	open := slices.DeleteFunc(runs, func(run runReply) bool { return !run.unfinishedRun() })
	_, errs := w.sendRuns(ctx, r, open, "cancel", http.StatusConflict)
	return forge.Outcome{}, firstError(errs)
}

// verifyCancelCheck is applied when no workflow run of the request is
// unfinished.
func (w *Writer) verifyCancelCheck(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	runs, err := w.requestRuns(ctx, repo, op.Request)
	if err != nil {
		return forge.Verdict{}, err
	}
	return forge.Verdict{Applied: !slices.ContainsFunc(runs, runReply.unfinishedRun)}, nil
}

// applyCloseCheckRequest closes the request.
func (w *Writer) applyCloseCheckRequest(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return forge.Outcome{}, err
	}
	n, err := refNumber(op.Request.Ref)
	if err != nil {
		return forge.Outcome{}, err
	}
	_, err = w.sendOK(ctx, http.MethodPatch, r.path("pulls", refText(n)), map[string]any{"state": "closed"})
	return forge.Outcome{}, err
}

// verifyCloseCheckRequest is applied when the request is closed, merged or
// not.
func (w *Writer) verifyCloseCheckRequest(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return forge.Verdict{}, err
	}
	p, err := w.getPullRequest(ctx, r, op.Request)
	if err != nil {
		return forge.Verdict{}, err
	}
	return forge.Verdict{Applied: p.State == "closed"}, nil
}
