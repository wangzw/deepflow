package reads

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// ReadRepo reads the repository's id, path and default branch. A malformed
// path is an error wrapping external.ErrInvalid; transport errors are
// returned unchanged.
func (r *Reader) ReadRepo(ctx context.Context, repo forge.Repo) (forge.RepoInfo, error) {
	path, err := repoPath(repo)
	if err != nil {
		return forge.RepoInfo{}, err
	}
	return r.readRepo(ctx, path)
}

func (r *Reader) readRepo(ctx context.Context, path string) (forge.RepoInfo, error) {
	var reply struct {
		ID            int64  `json:"id"`
		FullName      string `json:"full_name"`
		DefaultBranch string `json:"default_branch"`
	}
	if err := r.get(ctx, path, nil, &reply); err != nil {
		return forge.RepoInfo{}, err
	}
	if reply.ID <= 0 || reply.FullName == "" || reply.DefaultBranch == "" {
		return forge.RepoInfo{}, fmt.Errorf("reads: GET %s: reply lacks id, full_name or default_branch", path)
	}
	return forge.RepoInfo{
		ID:            strconv.FormatInt(reply.ID, 10),
		Path:          reply.FullName,
		DefaultBranch: reply.DefaultBranch,
	}, nil
}

// Head reads the head commit of branch. A branch GitHub does not find is
// reported with Exists false only when the repository still reads; otherwise
// the error of the repository read is returned, wrapping external.ErrNotFound
// when the repository is not found either. Malformed arguments are an error
// wrapping external.ErrInvalid; other transport errors are returned
// unchanged.
func (r *Reader) Head(ctx context.Context, repo forge.Repo, branch string) (external.BranchHead, error) {
	path, err := repoPath(repo)
	if err != nil {
		return external.BranchHead{}, err
	}
	if err = checkBranch(branch); err != nil {
		return external.BranchHead{}, err
	}
	return r.head(ctx, path, branch)
}

func (r *Reader) head(ctx context.Context, path, branch string) (external.BranchHead, error) {
	var reply struct {
		Object struct {
			SHA  string `json:"sha"`
			Type string `json:"type"`
		} `json:"object"`
	}
	refPath := path + "/git/ref/heads/" + escapeBranch(branch)
	err := r.get(ctx, refPath, nil, &reply)
	if errors.Is(err, external.ErrNotFound) {
		if _, err = r.readRepo(ctx, path); err != nil {
			return external.BranchHead{}, err
		}
		return external.BranchHead{Exists: false}, nil
	}
	if err != nil {
		return external.BranchHead{}, err
	}
	if reply.Object.Type != "commit" || checkCommit(reply.Object.SHA) != nil {
		return external.BranchHead{}, fmt.Errorf("reads: GET %s: reply names no commit", refPath)
	}
	return external.BranchHead{Head: reply.Object.SHA, Exists: true}, nil
}

// Contains reports whether commit is the head of branch or an ancestor of it.
// A commit GitHub does not know is not on the branch. An absent branch is an
// error wrapping external.ErrNotFound, malformed arguments one wrapping
// external.ErrInvalid; transport errors are returned unchanged.
func (r *Reader) Contains(ctx context.Context, repo forge.Repo, branch, commit string) (bool, error) {
	path, err := repoPath(repo)
	if err != nil {
		return false, err
	}
	if err = checkBranch(branch); err != nil {
		return false, err
	}
	if err = checkCommit(commit); err != nil {
		return false, err
	}
	h, err := r.head(ctx, path, branch)
	if err != nil {
		return false, err
	}
	if !h.Exists {
		return false, fmt.Errorf("reads: branch %q: %w", branch, external.ErrNotFound)
	}
	if h.Head == commit {
		return true, nil
	}
	var reply struct {
		Status string `json:"status"`
	}
	err = r.get(ctx, path+"/compare/"+url.PathEscape(commit)+"..."+url.PathEscape(h.Head), nil, &reply)
	if errors.Is(err, external.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	switch reply.Status {
	case "ahead", "identical":
		return true, nil
	case "behind", "diverged":
		return false, nil
	}
	return false, fmt.Errorf("reads: compare %s...%s: unknown status %q", commit, h.Head, reply.Status)
}

// Capacity reports that GitHub gives no check capacity. It sends no request;
// a malformed repository path is an error wrapping external.ErrInvalid.
func (*Reader) Capacity(_ context.Context, repo forge.Repo) (external.Capacity, error) {
	if _, err := repoPath(repo); err != nil {
		return external.Capacity{}, err
	}
	return external.Capacity{Provided: false}, nil
}
