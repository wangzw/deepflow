package externaltest

import (
	"context"
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

type issueRec struct {
	ref         external.IssueRef
	open        bool
	closeReason external.CloseReason
}

type checkRec struct {
	ref             external.CheckRequestRef
	branch, head    string
	open            bool
	closedByService bool
	cancelled       bool
	reruns          int
}

// checkWrite runs the common start of a write: validation of the key and the
// project, then the replay of a known key. done is true when the caller is to
// return result and err as they are. The caller holds f.mu.
func (f *Fake) checkWrite(m Method, key ids.IdempotencyKey, project ids.ProjectID, args ...any) (c string, result any, done bool, err error) {
	if kerr := checkKey(key); kerr != nil {
		return "", nil, true, kerr
	}
	if !f.known(project) {
		return "", nil, true, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	c = content(m, project, args...)
	result, replayed, rerr := f.replay(key, c)
	if rerr != nil {
		return "", nil, true, rerr
	}
	return c, result, replayed, nil
}

func first[T any](v any) T {
	t, _ := v.(T)
	return t
}

func (f *Fake) issueByRef(ref external.IssueRef) (*issueRec, error) {
	if ref.Ref == "" {
		return nil, invalid("empty issue reference")
	}
	rec, ok := f.issues[ref.Ref]
	if !ok {
		return nil, fmt.Errorf("%w: issue %s", external.ErrNotFound, ref.Ref)
	}
	return rec, nil
}

// OpenIssue implements external.Issues.
func (f *Fake) OpenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, item ids.ItemID, title, body string) (external.IssueRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodOpenIssue, Project: project, Key: key, Args: []any{item, title, body}}); err != nil {
		return external.IssueRef{}, err
	}
	if item == "" || title == "" {
		return external.IssueRef{}, invalid("empty item or title")
	}
	c, result, done, err := f.checkWrite(MethodOpenIssue, key, project, item, title, body)
	if err != nil {
		return external.IssueRef{}, err
	}
	if done {
		return first[external.IssueRef](result), nil
	}
	if ref, ok := f.byItem[project][item]; ok {
		r := f.issues[ref].ref
		f.remember(key, c, r)
		return r, nil
	}
	n := f.newNumber()
	ref := external.IssueRef{
		Ref: fmt.Sprintf("issue-%d", n),
		URL: fmt.Sprintf("https://forge.example/%s/issues/%d", project, n),
	}
	f.issues[ref.Ref] = &issueRec{ref: ref, open: true}
	if f.byItem[project] == nil {
		f.byItem[project] = map[ids.ItemID]string{}
	}
	f.byItem[project][item] = ref.Ref
	f.remember(key, c, ref)
	return ref, nil
}

// IssueOpen reports whether the issue is open and how it was closed.
func (f *Fake) IssueOpen(ref external.IssueRef) (open bool, reason external.CloseReason, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, found := f.issues[ref.Ref]
	if !found {
		return false, "", false
	}
	return rec.open, rec.closeReason, true
}

// Linked reports whether child is linked under parent.
func (f *Fake) Linked(project ids.ProjectID, parent, child external.IssueRef) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.links[[3]string{string(project), parent.Ref, child.Ref}]
}

// CloseIssue implements external.Issues.
func (f *Fake) CloseIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue external.IssueRef, reason external.CloseReason) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodCloseIssue, Project: project, Key: key, Args: []any{issue, reason}}); err != nil {
		return err
	}
	if !reason.Valid() {
		return invalid("unknown close reason %q", reason)
	}
	c, _, done, err := f.checkWrite(MethodCloseIssue, key, project, issue, reason)
	if err != nil || done {
		return err
	}
	rec, err := f.issueByRef(issue)
	if err != nil {
		return err
	}
	rec.open = false
	rec.closeReason = reason
	f.remember(key, c, nil)
	return nil
}

// ReopenIssue implements external.Issues.
func (f *Fake) ReopenIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, issue external.IssueRef) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodReopenIssue, Project: project, Key: key, Args: []any{issue}}); err != nil {
		return err
	}
	c, _, done, err := f.checkWrite(MethodReopenIssue, key, project, issue)
	if err != nil || done {
		return err
	}
	rec, err := f.issueByRef(issue)
	if err != nil {
		return err
	}
	rec.open = true
	rec.closeReason = ""
	f.remember(key, c, nil)
	return nil
}

func (f *Fake) relate(ctx context.Context, m Method, key ids.IdempotencyKey, project ids.ProjectID, parent, child external.IssueRef, linked bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: m, Project: project, Key: key, Args: []any{parent, child}}); err != nil {
		return err
	}
	c, _, done, err := f.checkWrite(m, key, project, parent, child)
	if err != nil || done {
		return err
	}
	if _, err := f.issueByRef(parent); err != nil {
		return err
	}
	if _, err := f.issueByRef(child); err != nil {
		return err
	}
	k := [3]string{string(project), parent.Ref, child.Ref}
	if linked {
		f.links[k] = true
	} else {
		delete(f.links, k)
	}
	f.remember(key, c, nil)
	return nil
}

// LinkSubIssue implements external.Issues.
func (f *Fake) LinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child external.IssueRef) error {
	return f.relate(ctx, MethodLinkSubIssue, key, project, parent, child, true)
}

// UnlinkSubIssue implements external.Issues.
func (f *Fake) UnlinkSubIssue(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, parent, child external.IssueRef) error {
	return f.relate(ctx, MethodUnlinkSubIssue, key, project, parent, child, false)
}

var _ external.Issues = (*Fake)(nil)

// StartCheck implements external.Checks.
func (f *Fake) StartCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, head, target string) (external.CheckRequestRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodStartCheck, Project: project, Key: key, Args: []any{branch, head, target}}); err != nil {
		return external.CheckRequestRef{}, err
	}
	if branch == "" || head == "" || target == "" {
		return external.CheckRequestRef{}, invalid("empty branch, head or target")
	}
	c, result, done, err := f.checkWrite(MethodStartCheck, key, project, branch, head, target)
	if err != nil {
		return external.CheckRequestRef{}, err
	}
	if done {
		return first[external.CheckRequestRef](result), nil
	}
	bk := [2]string{string(project), branch}
	if rec, ok := f.checks[bk]; ok {
		if rec.head != head {
			return external.CheckRequestRef{}, fmt.Errorf("%w: the request for %s is on %s, not %s", external.ErrMismatch, branch, rec.head, head)
		}
		f.remember(key, c, rec.ref)
		return rec.ref, nil
	}
	n := f.newNumber()
	rec := &checkRec{
		ref: external.CheckRequestRef{
			Ref: fmt.Sprintf("request-%d", n),
			URL: fmt.Sprintf("https://forge.example/%s/requests/%d", project, n),
		},
		branch: branch,
		head:   head,
		open:   true,
	}
	f.checks[bk] = rec
	f.reqs[rec.ref.Ref] = rec
	f.remember(key, c, rec.ref)
	return rec.ref, nil
}

func (f *Fake) requestByRef(req external.CheckRequestRef) (*checkRec, error) {
	if req.Ref == "" {
		return nil, invalid("empty check request reference")
	}
	rec, ok := f.reqs[req.Ref]
	if !ok {
		return nil, fmt.Errorf("%w: check request %s", external.ErrNotFound, req.Ref)
	}
	return rec, nil
}

func (f *Fake) requestWrite(ctx context.Context, m Method, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef, apply func(*checkRec)) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: m, Project: project, Key: key, Args: []any{req}}); err != nil {
		return err
	}
	c, _, done, err := f.checkWrite(m, key, project, req)
	if err != nil || done {
		return err
	}
	rec, err := f.requestByRef(req)
	if err != nil {
		return err
	}
	apply(rec)
	f.remember(key, c, nil)
	return nil
}

// RetryCheck implements external.Checks.
func (f *Fake) RetryCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef) error {
	return f.requestWrite(ctx, MethodRetryCheck, key, project, req, func(r *checkRec) {
		sk := [3]string{string(project), r.ref.Ref, r.head}
		sc, ok := f.segments[sk]
		if !ok || sc.State != external.ConclusionFailed || !retryable(sc.Evidence) {
			return
		}
		r.reruns++
		f.segments[sk] = external.SegmentConclusion{
			Conclusion:      external.Conclusion{State: external.ConclusionPending},
			RequestOpen:     sc.RequestOpen,
			ClosedByService: sc.ClosedByService,
		}
	})
}

// RetryBranchCheck implements external.Checks.
func (f *Fake) RetryBranchCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, head string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodRetryBranchCheck, Project: project, Key: key, Args: []any{branch, head}}); err != nil {
		return err
	}
	if branch == "" || head == "" {
		return invalid("empty branch or head")
	}
	c, _, done, err := f.checkWrite(MethodRetryBranchCheck, key, project, branch, head)
	if err != nil || done {
		return err
	}
	bk := [2]string{string(project), branch}
	if bc, ok := f.branchConcl[bk]; ok && bc.Head == head && bc.State == external.ConclusionFailed && retryable(bc.Evidence) {
		f.branchReruns[[3]string{string(project), branch, head}]++
		f.branchConcl[bk] = external.BranchConclusion{Head: head, Conclusion: external.Conclusion{State: external.ConclusionPending}}
	}
	f.remember(key, c, nil)
	return nil
}

func retryable(evidence []external.Evidence) bool {
	for _, e := range evidence {
		if e.Retryable {
			return true
		}
	}
	return false
}

// BranchReruns returns how many times RetryBranchCheck took effect for head
// on branch.
func (f *Fake) BranchReruns(project ids.ProjectID, branch, head string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.branchReruns[[3]string{string(project), branch, head}]
}

// CancelCheck implements external.Checks.
func (f *Fake) CancelCheck(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef) error {
	return f.requestWrite(ctx, MethodCancelCheck, key, project, req, func(r *checkRec) { r.cancelled = true })
}

// CloseCheckRequest implements external.Checks.
func (f *Fake) CloseCheckRequest(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, req external.CheckRequestRef) error {
	return f.requestWrite(ctx, MethodCloseCheckRequest, key, project, req, func(r *checkRec) {
		r.open = false
		r.closedByService = true
	})
}

// Reruns returns how many times RetryCheck took effect for the request.
func (f *Fake) Reruns(req external.CheckRequestRef) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if rec, ok := f.reqs[req.Ref]; ok {
		return rec.reruns
	}
	return 0
}

// SetSegmentConclusion sets what SegmentConclusion returns for the request at
// head.
func (f *Fake) SetSegmentConclusion(project ids.ProjectID, req external.CheckRequestRef, head string, c external.SegmentConclusion) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.segments[[3]string{string(project), req.Ref, head}] = c
}

// SetBranchConclusion sets what BranchConclusion returns for the branch.
func (f *Fake) SetBranchConclusion(project ids.ProjectID, branch string, c external.BranchConclusion) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.branchConcl[[2]string{string(project), branch}] = c
}

// SetCapacity sets what Capacity returns for the project.
func (f *Fake) SetCapacity(project ids.ProjectID, c external.Capacity) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.capacity[project] = c
}

// SegmentConclusion implements external.Checks. Without a configured answer it
// reports the tracked request as pending.
func (f *Fake) SegmentConclusion(ctx context.Context, project ids.ProjectID, req external.CheckRequestRef, head, target string) (external.SegmentConclusion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodSegmentConclusion, Project: project, Args: []any{req, head, target}}); err != nil {
		return external.SegmentConclusion{}, err
	}
	if req.Ref == "" || head == "" || target == "" {
		return external.SegmentConclusion{}, invalid("empty request, head or target")
	}
	if !f.known(project) {
		return external.SegmentConclusion{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	if c, ok := f.segments[[3]string{string(project), req.Ref, head}]; ok {
		return c, nil
	}
	rec, ok := f.reqs[req.Ref]
	if !ok {
		return external.SegmentConclusion{}, fmt.Errorf("%w: check request %s", external.ErrNotFound, req.Ref)
	}
	return external.SegmentConclusion{
		Conclusion:      external.Conclusion{State: external.ConclusionPending},
		RequestOpen:     rec.open,
		ClosedByService: rec.closedByService,
	}, nil
}

// BranchConclusion implements external.Checks. Without a configured answer it
// reports the branch's fake head as pending.
func (f *Fake) BranchConclusion(ctx context.Context, project ids.ProjectID, branch string) (external.BranchConclusion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodBranchConclusion, Project: project, Args: []any{branch}}); err != nil {
		return external.BranchConclusion{}, err
	}
	if branch == "" {
		return external.BranchConclusion{}, invalid("empty branch")
	}
	if !f.known(project) {
		return external.BranchConclusion{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	k := [2]string{string(project), branch}
	if c, ok := f.branchConcl[k]; ok {
		return c, nil
	}
	h, ok := f.heads[k]
	if !ok || !h.Exists {
		return external.BranchConclusion{}, fmt.Errorf("%w: branch %s", external.ErrNotFound, branch)
	}
	return external.BranchConclusion{Head: h.Head, Conclusion: external.Conclusion{State: external.ConclusionPending}}, nil
}

// Capacity implements external.Checks.
func (f *Fake) Capacity(ctx context.Context, project ids.ProjectID) (external.Capacity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodCapacity, Project: project}); err != nil {
		return external.Capacity{}, err
	}
	if !f.known(project) {
		return external.Capacity{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	return f.capacity[project], nil
}

var _ external.Checks = (*Fake)(nil)

// SetHead sets the fake head of a branch.
func (f *Fake) SetHead(project ids.ProjectID, branch string, h external.BranchHead) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.heads[[2]string{string(project), branch}] = h
}

// SetContains sets what Contains returns for the branch and commit.
func (f *Fake) SetContains(project ids.ProjectID, branch, commit string, ok bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.contains[[3]string{string(project), branch, commit}] = ok
}

// Head implements external.Branches.
func (f *Fake) Head(ctx context.Context, project ids.ProjectID, branch string) (external.BranchHead, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodHead, Project: project, Args: []any{branch}}); err != nil {
		return external.BranchHead{}, err
	}
	if branch == "" {
		return external.BranchHead{}, invalid("empty branch")
	}
	if !f.known(project) {
		return external.BranchHead{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	return f.heads[[2]string{string(project), branch}], nil
}

// Contains implements external.Branches.
func (f *Fake) Contains(ctx context.Context, project ids.ProjectID, branch, commit string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodContains, Project: project, Args: []any{branch, commit}}); err != nil {
		return false, err
	}
	if branch == "" || commit == "" {
		return false, invalid("empty branch or commit")
	}
	if !f.known(project) {
		return false, fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	return f.contains[[3]string{string(project), branch, commit}], nil
}

// FastForward implements external.Branches.
func (f *Fake) FastForward(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch, expected, next string) (external.FastForwardResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodFastForward, Project: project, Key: key, Args: []any{branch, expected, next}}); err != nil {
		return external.FastForwardResult{}, err
	}
	if branch == "" || expected == "" || next == "" {
		return external.FastForwardResult{}, invalid("empty branch, expected or next")
	}
	c, result, done, err := f.checkWrite(MethodFastForward, key, project, branch, expected, next)
	if err != nil {
		return external.FastForwardResult{}, err
	}
	if done {
		return first[external.FastForwardResult](result), nil
	}
	k := [2]string{string(project), branch}
	res := external.FastForwardResult{Outcome: external.FastForwardHeadMoved}
	if h := f.heads[k]; h.Exists && (h.Head == expected || h.Head == next) {
		f.heads[k] = external.BranchHead{Head: next, Exists: true}
		res.Outcome = external.FastForwardSucceeded
	}
	f.remember(key, c, res)
	return res, nil
}

// DeleteBranch implements external.Branches.
func (f *Fake) DeleteBranch(ctx context.Context, key ids.IdempotencyKey, project ids.ProjectID, branch string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodDeleteBranch, Project: project, Key: key, Args: []any{branch}}); err != nil {
		return err
	}
	if branch == "" {
		return invalid("empty branch")
	}
	c, _, done, err := f.checkWrite(MethodDeleteBranch, key, project, branch)
	if err != nil || done {
		return err
	}
	delete(f.heads, [2]string{string(project), branch})
	f.remember(key, c, nil)
	return nil
}

var _ external.Branches = (*Fake)(nil)
