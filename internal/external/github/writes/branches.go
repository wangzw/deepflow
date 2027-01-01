package writes

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// refReply is the part of a GitHub git reference this package reads.
type refReply struct {
	Object struct {
		SHA string `json:"sha"`
	} `json:"object"`
}

// compareReply is the part of a GitHub commit comparison this package reads.
type compareReply struct {
	Status string `json:"status"`
}

// checkBranchOp checks the repository path, the branch name and the commit
// ids of a branch operation and returns the repository.
func checkBranchOp(repo forge.Repo, branch string, commits ...string) (repository, error) {
	r, err := parseRepo(repo)
	if err != nil {
		return repository{}, err
	}
	if err := checkBranch(branch); err != nil {
		return repository{}, err
	}
	for _, c := range commits {
		if err := checkCommit(c); err != nil {
			return repository{}, err
		}
	}
	return r, nil
}

// sendRef sends one write to a git reference and returns the reply's status
// and body. A reply without error whose status is not 2xx gives an error that
// wraps no sentinel.
func (w *Writer) sendRef(ctx context.Context, method, path string, payload any) (int, []byte, error) {
	status, body, err := w.transport.Send(ctx, method, path, payload)
	if err == nil && (status < 200 || status > 299) {
		err = fmt.Errorf("%s %s: unexpected status %d", method, path, status)
	}
	return status, body, err
}

// refRefused reports whether a write to a git reference was refused with
// status 422.
func refRefused(status int, err error) bool {
	return status == http.StatusUnprocessableEntity && errors.Is(err, external.ErrRejected)
}

func branchMissing(branch string) error {
	return fmt.Errorf("%w: branch %q does not exist", external.ErrNotFound, branch)
}

// readHead reads the head of branch through the reader; a missing branch
// gives an error wrapping external.ErrNotFound.
func (w *Writer) readHead(ctx context.Context, repo forge.Repo, branch string) (string, error) {
	h, err := w.reader.Head(ctx, repo, branch)
	if err != nil {
		return "", err
	}
	if !h.Exists {
		return "", branchMissing(branch)
	}
	return h.Head, nil
}

// applyFastForward moves the branch from op.Expected to op.Next without
// force. A 2xx reply showing op.Next is succeeded; one that does not gives an
// error wrapping external.ErrUnknown. A 422 refusal is classified by
// classifyRefusal; every other error is returned unchanged.
func (w *Writer) applyFastForward(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, err := checkBranchOp(repo, op.Branch, op.Expected, op.Next)
	if err != nil {
		return forge.Outcome{}, err
	}
	path := r.branchRefPath(op.Branch)
	status, body, err := w.sendRef(ctx, http.MethodPatch, path, map[string]any{"sha": op.Next, "force": false})
	if err != nil {
		if !refRefused(status, err) {
			return forge.Outcome{}, err
		}
		res, cerr := w.classifyRefusal(ctx, repo, r, op, err)
		if cerr != nil {
			return forge.Outcome{}, cerr
		}
		return forge.Outcome{FastForward: res}, nil
	}
	var ref refReply
	if err := json.Unmarshal(body, &ref); err != nil || ref.Object.SHA != op.Next {
		return forge.Outcome{}, fmt.Errorf("%w: PATCH %s: the reply does not show the head %s", external.ErrUnknown, path, op.Next)
	}
	return forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardSucceeded}}, nil
}

// classifyRefusal classifies the refused fast-forward op by the state read
// after the refusal: a missing branch gives an error wrapping
// external.ErrNotFound, a head at op.Next is succeeded, a head at neither
// op.Expected nor op.Next is head-moved, and a head still at op.Expected is
// protection-rejected with the refusal's text when op.Next exists and
// descends from it. Otherwise refused is returned. A failed read returns its
// error.
func (w *Writer) classifyRefusal(ctx context.Context, repo forge.Repo, r repository, op forge.Op, refused error) (external.FastForwardResult, error) {
	head, err := w.readHead(ctx, repo, op.Branch)
	switch {
	case err != nil:
		return external.FastForwardResult{}, err
	case head == op.Next:
		return external.FastForwardResult{Outcome: external.FastForwardSucceeded}, nil
	case head != op.Expected:
		return external.FastForwardResult{Outcome: external.FastForwardHeadMoved}, nil
	}
	ok, err := w.descends(ctx, r, op.Expected, op.Next)
	if err != nil {
		return external.FastForwardResult{}, err
	}
	if !ok {
		return external.FastForwardResult{}, refused
	}
	// The refusal's text is carried, never inspected: GitHub gives every
	// refused ref update the same status and no structured cause.
	var rejected *external.RejectedError
	text := ""
	if errors.As(refused, &rejected) {
		text = rejected.Text
	}
	return external.FastForwardResult{Outcome: external.FastForwardProtectionRejected, Text: text}, nil
}

// descends reports whether commit next exists and descends from commit base.
// A next that does not exist, and two commits the comparison cannot relate
// (no common ancestor, answered 404), are false; any other failed read
// returns its error.
func (w *Writer) descends(ctx context.Context, r repository, base, next string) (bool, error) {
	if _, _, err := w.transport.Get(ctx, r.path("git", "commits", next), nil, false); err != nil {
		if errors.Is(err, external.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	path := r.path("compare", base+"..."+next)
	_, body, err := w.transport.Get(ctx, path, nil, false)
	if err != nil {
		if errors.Is(err, external.ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	var c compareReply
	if err := decode(http.MethodGet, path, body, &c); err != nil {
		return false, err
	}
	return c.Status == "ahead", nil
}

// verifyFastForward reads the branch head: op.Next is applied and succeeded,
// op.Expected not applied, any other head applied and head-moved, and a
// missing branch an error wrapping external.ErrNotFound.
func (w *Writer) verifyFastForward(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	if _, err := checkBranchOp(repo, op.Branch, op.Expected, op.Next); err != nil {
		return forge.Verdict{}, err
	}
	head, err := w.readHead(ctx, repo, op.Branch)
	switch {
	case err != nil:
		return forge.Verdict{}, err
	case head == op.Next:
		return forge.Verdict{Applied: true, Outcome: forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardSucceeded}}}, nil
	case head == op.Expected:
		return forge.Verdict{}, nil
	}
	return forge.Verdict{Applied: true, Outcome: forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardHeadMoved}}}, nil
}

// applyDeleteBranch deletes the branch. After a 422 refusal the head is read:
// a missing branch gives an error wrapping external.ErrNotFound, an existing
// one the refusal. Every other error is returned unchanged.
func (w *Writer) applyDeleteBranch(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	r, err := checkBranchOp(repo, op.Branch)
	if err != nil {
		return forge.Outcome{}, err
	}
	status, _, err := w.sendRef(ctx, http.MethodDelete, r.branchRefPath(op.Branch), nil)
	if err == nil || !refRefused(status, err) {
		return forge.Outcome{}, err
	}
	if _, herr := w.readHead(ctx, repo, op.Branch); herr != nil {
		return forge.Outcome{}, herr
	}
	return forge.Outcome{}, err
}

// verifyDeleteBranch is applied when the branch does not exist.
func (w *Writer) verifyDeleteBranch(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Verdict, error) {
	if _, err := checkBranchOp(repo, op.Branch); err != nil {
		return forge.Verdict{}, err
	}
	h, err := w.reader.Head(ctx, repo, op.Branch)
	if err != nil {
		return forge.Verdict{}, err
	}
	return forge.Verdict{Applied: !h.Exists}, nil
}
