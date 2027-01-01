package writes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	// markerWait is how long after a send the issue lists are trusted to show
	// the new issue.
	markerWait = 15 * time.Second
	// markerLookback is how far before the send the marker lookup starts.
	markerLookback = 5 * time.Minute
)

// issueReply is the part of a GitHub issue this package reads.
type issueReply struct {
	ID          int64  `json:"id"`
	Number      int64  `json:"number"`
	HTMLURL     string `json:"html_url"`
	State       string `json:"state"`
	StateReason string `json:"state_reason"`
}

// closeReason maps a GitHub state reason to a close reason: not_planned and
// duplicate are not planned, everything else completed.
func closeReason(stateReason string) external.CloseReason {
	if stateReason == "not_planned" || stateReason == "duplicate" {
		return external.CloseNotPlanned
	}
	return external.CloseCompleted
}

// githubReason is the state_reason GitHub takes for r.
func githubReason(r external.CloseReason) (string, error) {
	switch r {
	case external.CloseCompleted:
		return "completed", nil
	case external.CloseNotPlanned:
		return "not_planned", nil
	}
	return "", fmt.Errorf("%w: close reason %q", external.ErrInvalid, string(r))
}

// sendOK sends one write and returns the body of its 2xx reply; a reply with
// another status and no error is an error.
func (w *Writer) sendOK(ctx context.Context, method, path string, payload any) ([]byte, error) {
	status, body, err := w.transport.Send(ctx, method, path, payload)
	if err != nil {
		return nil, err
	}
	if status < 200 || status > 299 {
		return nil, fmt.Errorf("%s %s: unexpected status %d", method, path, status)
	}
	return body, nil
}

// getIssue reads issue n.
func (w *Writer) getIssue(ctx context.Context, r repository, n int64) (issueReply, error) {
	path := r.path("issues", refText(n))
	_, body, err := w.transport.Get(ctx, path, nil, false)
	if err != nil {
		return issueReply{}, err
	}
	var is issueReply
	if err := json.Unmarshal(body, &is); err != nil {
		return issueReply{}, fmt.Errorf("GET %s: decode reply: %w", path, err)
	}
	return is, nil
}

// waitUntil blocks until the clock reaches t or ctx ends, returning
// ctx.Err() in the second case. It does not wait when t has passed.
func (w *Writer) waitUntil(ctx context.Context, t time.Time) error {
	d := t.Sub(w.clock.Now())
	if d <= 0 {
		return nil
	}
	timer := w.clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// applyOpenIssue creates the issue with the marker of the op's item.
func (w *Writer) applyOpenIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return forge.Outcome{}, err
	}
	body, err := markedBody(op.Body, op.Item)
	if err != nil {
		return forge.Outcome{}, err
	}
	reply, err := w.sendOK(ctx, http.MethodPost, r.path("issues"), map[string]any{"title": op.Title, "body": body})
	if err != nil {
		return forge.Outcome{}, err
	}
	var is issueReply
	if err := json.Unmarshal(reply, &is); err != nil {
		return forge.Outcome{}, fmt.Errorf("POST %s: decode reply: %w", r.path("issues"), err)
	}
	return forge.Outcome{Issue: external.IssueRef{Ref: refText(is.Number), URL: is.HTMLURL}}, nil
}

// verifyOpenIssue looks the marker of the op's item up. Without sent it
// answers not applied and reads nothing.
func (w *Writer) verifyOpenIssue(ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	r, perr := parseRepo(repo)
	if perr != nil {
		return forge.Verdict{}, perr
	}
	if err := checkItem(op.Item); err != nil {
		return forge.Verdict{}, err
	}
	if sent == nil {
		return forge.Verdict{}, nil
	}
	if err := w.waitUntil(ctx, sent.At.Add(markerWait)); err != nil {
		return forge.Verdict{}, err
	}
	var found []forge.Issue
	err := readPages("issue list", func(page int) (bool, error) {
		p, err := w.reader.ListIssues(ctx, repo, forge.ListQuery{Since: sent.At.Add(-markerLookback), Page: page, Fresh: true})
		if err != nil {
			return false, err
		}
		for _, is := range p.Issues {
			if is.Item == op.Item {
				found = append(found, is)
			}
		}
		return p.Full, nil
	})
	if err != nil || len(found) == 0 {
		return forge.Verdict{}, err
	}
	numbers := make(map[string]int64, len(found))
	for _, is := range found {
		n, err := refNumber(is.Ref.Ref)
		if err != nil {
			return forge.Verdict{}, err
		}
		numbers[is.Ref.Ref] = n
	}
	slices.SortFunc(found, func(a, b forge.Issue) int {
		if c := a.Created.Compare(b.Created); c != 0 {
			return c
		}
		return int(numbers[a.Ref.Ref] - numbers[b.Ref.Ref])
	})
	for _, dup := range found[1:] {
		if !dup.Open {
			continue
		}
		payload := map[string]any{"state": "closed", "state_reason": "not_planned"}
		if _, err := w.sendOK(ctx, http.MethodPatch, r.path("issues", refText(numbers[dup.Ref.Ref])), payload); err != nil && !errors.Is(err, external.ErrNotFound) {
			return forge.Verdict{}, err
		}
	}
	return forge.Verdict{Applied: true, Outcome: forge.Outcome{Issue: found[0].Ref}}, nil
}

// patchIssue sets the state of the op's issue.
func (w *Writer) patchIssue(ctx context.Context, repo forge.Repo, ref external.IssueRef, payload map[string]any) error {
	r, err := parseRepo(repo)
	if err != nil {
		return err
	}
	n, err := refNumber(ref.Ref)
	if err != nil {
		return err
	}
	_, err = w.sendOK(ctx, http.MethodPatch, r.path("issues", refText(n)), payload)
	return err
}

// applyCloseIssue closes the op's issue with its reason.
func (w *Writer) applyCloseIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	reason, err := githubReason(op.Reason)
	if err != nil {
		return forge.Outcome{}, err
	}
	return forge.Outcome{}, w.patchIssue(ctx, repo, op.Issue, map[string]any{"state": "closed", "state_reason": reason})
}

// applyReopenIssue reopens the op's issue.
func (w *Writer) applyReopenIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	return forge.Outcome{}, w.patchIssue(ctx, repo, op.Issue, map[string]any{"state": "open"})
}

// readIssueOf reads the issue ref names.
func (w *Writer) readIssueOf(ctx context.Context, repo forge.Repo, ref external.IssueRef) (issueReply, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return issueReply{}, err
	}
	n, err := refNumber(ref.Ref)
	if err != nil {
		return issueReply{}, err
	}
	return w.getIssue(ctx, r, n)
}

// verifyCloseIssue is applied when the issue is closed with the op's reason.
func (w *Writer) verifyCloseIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	is, err := w.readIssueOf(ctx, repo, op.Issue)
	if err != nil {
		return forge.Verdict{}, err
	}
	return forge.Verdict{Applied: is.State == "closed" && closeReason(is.StateReason) == op.Reason}, nil
}

// verifyReopenIssue is applied when the issue is open.
func (w *Writer) verifyReopenIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	is, err := w.readIssueOf(ctx, repo, op.Issue)
	if err != nil {
		return forge.Verdict{}, err
	}
	return forge.Verdict{Applied: is.State == "open"}, nil
}

// subIssueTarget returns the repository, the parent's number and the child's
// number and id.
func (w *Writer) subIssueTarget(ctx context.Context, repo forge.Repo, op forge.Op) (repository, int64, issueReply, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return repository{}, 0, issueReply{}, err
	}
	parent, err := refNumber(op.Parent.Ref)
	if err != nil {
		return repository{}, 0, issueReply{}, err
	}
	child, err := refNumber(op.Child.Ref)
	if err != nil {
		return repository{}, 0, issueReply{}, err
	}
	is, err := w.getIssue(ctx, r, child)
	return r, parent, is, err
}

// linked reports whether child is among the sub-issues of parent.
func (w *Writer) linked(ctx context.Context, r repository, parent, child int64) (bool, error) {
	var found bool
	path := r.path("issues", refText(parent), "sub_issues")
	err := w.getPages(ctx, "sub-issue list", path, nil, func(body []byte) (int, error) {
		var list []issueReply
		if err := json.Unmarshal(body, &list); err != nil {
			return 0, fmt.Errorf("GET %s: decode reply: %w", path, err)
		}
		for _, is := range list {
			found = found || is.Number == child
		}
		return len(list), nil
	})
	return found, err
}

// applyLinkSubIssue links the child below the parent. A refusal is success
// when the child is linked already.
func (w *Writer) applyLinkSubIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, parent, child, err := w.subIssueTarget(ctx, repo, op)
	if err != nil {
		return forge.Outcome{}, err
	}
	_, err = w.sendOK(ctx, http.MethodPost, r.path("issues", refText(parent), "sub_issues"), map[string]any{"sub_issue_id": child.ID})
	if err != nil && errors.Is(err, external.ErrRejected) {
		if ok, lerr := w.linked(ctx, r, parent, child.Number); lerr == nil && ok {
			return forge.Outcome{}, nil
		}
	}
	return forge.Outcome{}, err
}

// applyUnlinkSubIssue unlinks the child from the parent. A refusal or not
// found is success when the child is not linked.
func (w *Writer) applyUnlinkSubIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, parent, child, err := w.subIssueTarget(ctx, repo, op)
	if err != nil {
		return forge.Outcome{}, err
	}
	_, err = w.sendOK(ctx, http.MethodDelete, r.path("issues", refText(parent), "sub_issue"), map[string]any{"sub_issue_id": child.ID})
	if err != nil && (errors.Is(err, external.ErrRejected) || errors.Is(err, external.ErrNotFound)) {
		if ok, lerr := w.linked(ctx, r, parent, child.Number); lerr == nil && !ok {
			return forge.Outcome{}, nil
		}
	}
	return forge.Outcome{}, err
}

// verifyLinkSubIssue is applied when the child is in the parent's list.
func (w *Writer) verifyLinkSubIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	ok, err := w.subIssueLinked(ctx, repo, op)
	return forge.Verdict{Applied: ok}, err
}

// verifyUnlinkSubIssue is applied when the child is not in the parent's list.
func (w *Writer) verifyUnlinkSubIssue(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	ok, err := w.subIssueLinked(ctx, repo, op)
	return forge.Verdict{Applied: !ok && err == nil}, err
}

func (w *Writer) subIssueLinked(ctx context.Context, repo forge.Repo, op forge.Op) (bool, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return false, err
	}
	parent, err := refNumber(op.Parent.Ref)
	if err != nil {
		return false, err
	}
	child, err := refNumber(op.Child.Ref)
	if err != nil {
		return false, err
	}
	return w.linked(ctx, r, parent, child)
}
