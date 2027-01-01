// Package forgetest provides in-memory test doubles of the forge
// implementation interface: a forge over in-memory repositories, a scripted
// token source and a scripted request gate.
package forgetest

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Method names one method of forge.Forge that takes a repository, for error
// injection and call recording.
type Method string

// The methods of the double.
const (
	MethodReadRepo          Method = "ReadRepo"
	MethodListIssues        Method = "ListIssues"
	MethodListComments      Method = "ListComments"
	MethodHead              Method = "Head"
	MethodContains          Method = "Contains"
	MethodBranchConclusion  Method = "BranchConclusion"
	MethodSegmentConclusion Method = "SegmentConclusion"
	MethodCapacity          Method = "Capacity"
	MethodApply             Method = "Apply"
	MethodVerify            Method = "Verify"
)

// Call is one recorded call.
type Call struct {
	// Method is the method called.
	Method Method
	// Repo is the repository argument.
	Repo forge.Repo
	// Args are the remaining arguments in order.
	Args []any
}

const (
	defaultPageSize = 30
	markerWait      = 15 * time.Second
	markerLookback  = 5 * time.Minute
)

type issueRec struct {
	seq     int
	issue   forge.Issue
	title   string
	outside bool
}

type commentRec struct {
	seq     int
	comment forge.Comment
}

type requestRec struct {
	ref       external.CheckRequestRef
	branch    string
	target    string
	head      string
	open      bool
	cancelled bool
	reruns    int
}

type listSeen struct {
	q       forge.ListQuery
	version int
	visible int
}

type repoState struct {
	info         forge.RepoInfo
	issues       []*issueRec
	comments     []*commentRec
	heads        map[string]string
	history      map[string]map[string]bool
	conclusions  map[string]external.Conclusion
	branchReruns map[[2]string]int
	capacity     external.Capacity
	requests     []*requestRec
	links        map[[2]external.IssueRef]bool
	version      int
	lastList     map[string]listSeen
	refusals     map[string]string
}

// Forge implements forge.Forge over in-memory repositories. It is safe for
// concurrent use.
type Forge struct {
	url   string
	host  string
	clock clock.Clock

	mu        sync.Mutex
	repos     map[string]*repoState
	seq       int
	pageSize  int
	delay     time.Duration
	calls     []Call
	failNext  map[Method][]error
	failAlso  map[Method]error
	opNext    map[forge.OpKind][]error
	opAlways  map[forge.OpKind]error
	tokenPats []*regexp.Regexp
}

var _ forge.Forge = (*Forge)(nil)

// NewForge returns a forge at url, such as https://forge.test, that reads
// time from c.
func NewForge(forgeURL string, c clock.Clock) *Forge {
	host := ""
	if u, err := url.Parse(forgeURL); err == nil {
		host = strings.ToLower(u.Host)
	}
	return &Forge{
		url:       strings.ToLower(forgeURL),
		host:      host,
		clock:     c,
		repos:     map[string]*repoState{},
		pageSize:  defaultPageSize,
		failNext:  map[Method][]error{},
		failAlso:  map[Method]error{},
		opNext:    map[forge.OpKind][]error{},
		opAlways:  map[forge.OpKind]error{},
		tokenPats: []*regexp.Regexp{regexp.MustCompile(`fake-[A-Za-z0-9]+`)},
	}
}

// URL implements forge.Forge.
func (f *Forge) URL() string { return f.url }

// CLI implements forge.Forge.
func (f *Forge) CLI() external.ForgeCLI {
	return external.ForgeCLI{Name: "fakecli", TokenEnv: "FAKE_TOKEN"}
}

// Guide implements forge.Forge.
func (f *Forge) Guide(repo *forge.RepoInfo) string {
	if repo == nil {
		return "Read the forge " + f.url + " with fakecli."
	}
	return "Read " + repo.Path + " on " + f.url + " with fakecli."
}

// TokenCommand implements forge.Forge.
func (f *Forge) TokenCommand() forge.Command {
	return forge.Command{Args: []string{"fakecli", "auth", "token"}}
}

// ValidToken implements forge.Forge.
func (f *Forge) ValidToken(s string) bool {
	return len(f.tokenPats) > 0 && f.tokenPats[0].FindString(s) == s && s != ""
}

// TokenUsername implements forge.Forge.
func (f *Forge) TokenUsername() string { return "fake-user" }

// TokenPatterns implements forge.Forge.
func (f *Forge) TokenPatterns() []*regexp.Regexp { return f.tokenPats }

// Recognize implements forge.Forge. It accepts HTTPS, ssh:// and scp-like
// remotes of the double's own host and drops any user information.
func (f *Forge) Recognize(remote string) (forge.Repo, bool) {
	remote = strings.TrimSpace(remote)
	var host, path string
	switch {
	case strings.Contains(remote, "://"):
		u, err := url.Parse(remote)
		if err != nil || (u.Scheme != "https" && u.Scheme != "ssh") {
			return forge.Repo{}, false
		}
		host, path = u.Hostname(), u.Path
	default:
		rest := remote
		if at := strings.Index(remote, "@"); at >= 0 && !strings.Contains(remote[:at], "/") {
			rest = remote[at+1:]
		}
		h, p, ok := strings.Cut(rest, ":")
		if !ok {
			return forge.Repo{}, false
		}
		host, path = h, p
	}
	wantHost := f.host
	if i := strings.Index(wantHost, ":"); i >= 0 {
		wantHost = wantHost[:i]
	}
	if !strings.EqualFold(host, wantHost) {
		return forge.Repo{}, false
	}
	path = strings.TrimSuffix(strings.Trim(path, "/"), ".git")
	if path == "" {
		return forge.Repo{}, false
	}
	return forge.Repo{Path: path}, true
}

// BranchURL implements forge.Forge.
func (f *Forge) BranchURL(repo forge.Repo, branch string) string {
	segs := strings.Split(branch, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return f.url + "/" + repo.Path + "/tree/" + strings.Join(segs, "/")
}

// BranchReruns is the number of times retry-branch-check re-ran the checks of
// head on branch.
func (f *Forge) BranchReruns(repo forge.Repo, branch, head string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.repo(repo).branchReruns[[2]string{branch, head}]
}

// Set-up.

// AddRepo adds a repository. Its path is info.Path, or taken from remote when
// info.Path is empty.
func (f *Forge) AddRepo(remote string, info forge.RepoInfo) {
	if info.Path == "" {
		if r, ok := f.Recognize(remote); ok {
			info.Path = r.Path
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.repos[info.Path] = &repoState{
		info:        info,
		heads:       map[string]string{},
		history:     map[string]map[string]bool{},
		conclusions: map[string]external.Conclusion{},
		links:       map[[2]external.IssueRef]bool{},
		lastList:    map[string]listSeen{},
	}
}

// AddIssue adds an issue that the service did not open. Ref and URL are
// filled when empty, Created and Updated default to now.
func (f *Forge) AddIssue(repo forge.Repo, is forge.Issue) forge.Issue {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	f.seq++
	if is.Ref.Ref == "" {
		is.Ref = f.issueRef(f.seq)
	}
	now := f.clock.Now()
	if is.Created.IsZero() {
		is.Created = now
	}
	if is.Updated.IsZero() {
		is.Updated = is.Created
	}
	rs.issues = append(rs.issues, &issueRec{seq: f.seq, issue: is, outside: true})
	rs.version++
	return is
}

// AddComment adds a comment on an issue and returns it with its id filled.
func (f *Forge) AddComment(repo forge.Repo, issue external.IssueRef, author string) forge.Comment {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	f.seq++
	now := f.clock.Now()
	c := forge.Comment{
		Comment: external.Comment{
			ID:     fmt.Sprintf("comment-%d", f.seq),
			URL:    fmt.Sprintf("%s/comments/%d", f.url, f.seq),
			Author: author,
			At:     now,
		},
		Issue:   issue,
		Updated: now,
	}
	rs.comments = append(rs.comments, &commentRec{seq: f.seq, comment: c})
	rs.version++
	return c
}

// EditComment sets the update time of a comment to now.
func (f *Forge) EditComment(repo forge.Repo, id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	for _, c := range rs.comments {
		if c.comment.ID == id {
			c.comment.Updated = f.clock.Now()
		}
	}
	rs.version++
}

// CloseIssueOutside closes an issue as someone else than the service.
func (f *Forge) CloseIssueOutside(repo forge.Repo, issue external.IssueRef, reason external.CloseReason) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	if r := rs.findIssue(issue); r != nil {
		r.issue.Open = false
		r.issue.CloseReason = reason
		r.issue.Updated = f.clock.Now()
	}
	rs.version++
}

// ReopenIssueOutside reopens an issue as someone else than the service.
func (f *Forge) ReopenIssueOutside(repo forge.Repo, issue external.IssueRef) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	if r := rs.findIssue(issue); r != nil {
		r.issue.Open = true
		r.issue.CloseReason = ""
		r.issue.Updated = f.clock.Now()
	}
	rs.version++
}

// SetHead sets the head of a branch. Every head a branch had stays in its
// history for Contains.
func (f *Forge) SetHead(repo forge.Repo, branch, head string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	rs.setHead(branch, head)
	rs.version++
}

// SetConclusion sets the conclusion of the checks on a commit, for branch and
// segment reads alike.
func (f *Forge) SetConclusion(repo forge.Repo, head string, c external.Conclusion) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	rs.conclusions[head] = c
	rs.version++
}

// SetCapacity sets what Capacity answers.
func (f *Forge) SetCapacity(repo forge.Repo, c external.Capacity) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.repo(repo).capacity = c
}

// SetRequestOpen opens or closes a check request.
func (f *Forge) SetRequestOpen(repo forge.Repo, req external.CheckRequestRef, open bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	if r := rs.findRequest(req); r != nil {
		r.open = open
	}
	rs.version++
}

// SetPageSize sets the page size of lists; 30 by default.
func (f *Forge) SetPageSize(n int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.pageSize = n
}

// SetListDelay leaves issues younger than d out of lists, to model list lag.
func (f *Forge) SetListDelay(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.delay = d
}

// SetFastForwardRefusal makes a fast-forward of branch that would move the
// head return external.FastForwardProtectionRejected with text as the forge's
// words, as a branch protection rule does; the head stays where it is. It holds
// until it is called again for the branch, and an empty text lifts it. A
// fast-forward that would give head-moved, or whose move already happened,
// is not affected.
func (f *Forge) SetFastForwardRefusal(repo forge.Repo, branch, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rs := f.repo(repo)
	if text == "" {
		delete(rs.refusals, branch)
		return
	}
	if rs.refusals == nil {
		rs.refusals = map[string]string{}
	}
	rs.refusals[branch] = text
}

// Error injection and recording.

// FailNext makes the next call of m return err.
func (f *Forge) FailNext(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failNext[m] = append(f.failNext[m], err)
}

// FailAlways makes every call of m return err until it is called again with
// a nil err.
func (f *Forge) FailAlways(m Method, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.failAlso, m)
		return
	}
	f.failAlso[m] = err
}

// FailNextOp makes the next Apply or Verify of an operation of kind k return
// err.
func (f *Forge) FailNextOp(k forge.OpKind, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opNext[k] = append(f.opNext[k], err)
}

// FailAlwaysOp makes every Apply and Verify of kind k return err until it is
// called again with a nil err.
func (f *Forge) FailAlwaysOp(k forge.OpKind, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.opAlways, k)
		return
	}
	f.opAlways[k] = err
}

// Calls returns every call so far, failed ones included.
func (f *Forge) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

// enter records the call and returns the injected error, if any. The caller
// holds f.mu.
func (f *Forge) enter(m Method, repo forge.Repo, kind forge.OpKind, args ...any) error {
	f.calls = append(f.calls, Call{Method: m, Repo: repo, Args: args})
	if q := f.failNext[m]; len(q) > 0 {
		f.failNext[m] = q[1:]
		return q[0]
	}
	if err, ok := f.failAlso[m]; ok {
		return err
	}
	if kind != "" {
		if q := f.opNext[kind]; len(q) > 0 {
			f.opNext[kind] = q[1:]
			return q[0]
		}
		if err, ok := f.opAlways[kind]; ok {
			return err
		}
	}
	return nil
}

// repo returns the state of a repository, creating an empty one for an
// unknown path. The caller holds f.mu.
func (f *Forge) repo(r forge.Repo) *repoState {
	rs, ok := f.repos[r.Path]
	if !ok {
		rs = &repoState{
			info:        forge.RepoInfo{Path: r.Path},
			heads:       map[string]string{},
			history:     map[string]map[string]bool{},
			conclusions: map[string]external.Conclusion{},
			links:       map[[2]external.IssueRef]bool{},
			lastList:    map[string]listSeen{},
		}
		f.repos[r.Path] = rs
	}
	return rs
}

func (f *Forge) issueRef(n int) external.IssueRef {
	return external.IssueRef{Ref: fmt.Sprintf("issue-%d", n), URL: fmt.Sprintf("%s/issues/%d", f.url, n)}
}

// rerunnable reports whether the conclusion set for head is failed with an
// entry that can be re-run.
func (rs *repoState) rerunnable(head string) bool {
	c := rs.conclusions[head]
	if c.State != external.ConclusionFailed {
		return false
	}
	for _, e := range c.Evidence {
		if e.Retryable {
			return true
		}
	}
	return false
}

// startRerun turns the conclusion of head pending, with no runs and no
// evidence.
func (rs *repoState) startRerun(head string) {
	rs.conclusions[head] = external.Conclusion{State: external.ConclusionPending}
}

// rerunVerdict is Verify's answer for the retry kinds.
func (rs *repoState) rerunVerdict(head string, reruns int, sent *forge.Sent) bool {
	if sent == nil {
		return !rs.rerunnable(head)
	}
	return reruns > sent.Reruns
}

func (rs *repoState) setHead(branch, head string) {
	rs.heads[branch] = head
	if rs.history[branch] == nil {
		rs.history[branch] = map[string]bool{}
	}
	rs.history[branch][head] = true
}

func (rs *repoState) findIssue(ref external.IssueRef) *issueRec {
	for _, r := range rs.issues {
		if r.issue.Ref.Ref == ref.Ref {
			return r
		}
	}
	return nil
}

func (rs *repoState) findRequest(ref external.CheckRequestRef) *requestRec {
	for _, r := range rs.requests {
		if r.ref.Ref == ref.Ref {
			return r
		}
	}
	return nil
}

func (rs *repoState) findRequestFor(branch, target string) *requestRec {
	for _, r := range rs.requests {
		if r.branch == branch && r.target == target {
			return r
		}
	}
	return nil
}

// Reads.

// ReadRepo implements forge.Forge.
func (f *Forge) ReadRepo(_ context.Context, repo forge.Repo) (forge.RepoInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodReadRepo, repo, ""); err != nil {
		return forge.RepoInfo{}, err
	}
	rs, ok := f.repos[repo.Path]
	if !ok {
		return forge.RepoInfo{}, fmt.Errorf("%w: repository %s", external.ErrNotFound, repo.Path)
	}
	return rs.info, nil
}

// visible reports whether an issue shows up in lists now. The caller holds
// f.mu.
func (f *Forge) visible(created time.Time) bool {
	return f.delay <= 0 || !f.clock.Now().Before(created.Add(f.delay))
}

// ListIssues implements forge.Reader.
func (f *Forge) ListIssues(_ context.Context, repo forge.Repo, q forge.ListQuery) (forge.IssuePage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodListIssues, repo, "", q); err != nil {
		return forge.IssuePage{}, err
	}
	rs := f.repo(repo)
	var recs []*issueRec
	for _, r := range rs.issues {
		if !r.issue.Updated.Before(q.Since) && f.visible(r.issue.Created) {
			recs = append(recs, r)
		}
	}
	sort.SliceStable(recs, func(i, j int) bool {
		if !recs[i].issue.Updated.Equal(recs[j].issue.Updated) {
			return recs[i].issue.Updated.Before(recs[j].issue.Updated)
		}
		return recs[i].seq < recs[j].seq
	})
	lo, hi := f.window(len(recs), q.Page)
	page := forge.IssuePage{Full: hi-lo == f.pageSize, NotModified: f.notModified(rs, "issues", q, len(recs))}
	for _, r := range recs[lo:hi] {
		page.Issues = append(page.Issues, r.issue)
		page.Latest = r.issue.Updated
	}
	return page, nil
}

// ListComments implements forge.Reader.
func (f *Forge) ListComments(_ context.Context, repo forge.Repo, q forge.ListQuery) (forge.CommentPage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodListComments, repo, "", q); err != nil {
		return forge.CommentPage{}, err
	}
	rs := f.repo(repo)
	var recs []*commentRec
	for _, r := range rs.comments {
		if !r.comment.Updated.Before(q.Since) {
			recs = append(recs, r)
		}
	}
	sort.SliceStable(recs, func(i, j int) bool {
		if !recs[i].comment.Updated.Equal(recs[j].comment.Updated) {
			return recs[i].comment.Updated.Before(recs[j].comment.Updated)
		}
		return recs[i].seq < recs[j].seq
	})
	lo, hi := f.window(len(recs), q.Page)
	page := forge.CommentPage{Full: hi-lo == f.pageSize, NotModified: f.notModified(rs, "comments", q, len(recs))}
	for _, r := range recs[lo:hi] {
		page.Comments = append(page.Comments, r.comment)
		page.Latest = r.comment.Updated
	}
	return page, nil
}

// window returns the bounds of page p (from 1) over n entries.
func (f *Forge) window(n, p int) (int, int) {
	if p < 1 {
		p = 1
	}
	lo := (p - 1) * f.pageSize
	if lo > n {
		lo = n
	}
	hi := lo + f.pageSize
	if hi > n {
		hi = n
	}
	return lo, hi
}

// notModified decides whether q repeats the previous query of the same kind
// with nothing changed in between, and remembers q. The caller holds f.mu.
func (f *Forge) notModified(rs *repoState, kind string, q forge.ListQuery, visible int) bool {
	prev, seen := rs.lastList[kind]
	rs.lastList[kind] = listSeen{q: q, version: rs.version, visible: visible}
	if q.Fresh || !seen {
		return false
	}
	return prev.q.Since.Equal(q.Since) && prev.q.Page == q.Page && !prev.q.Fresh &&
		prev.version == rs.version && prev.visible == visible
}

// Head implements forge.Reader.
func (f *Forge) Head(_ context.Context, repo forge.Repo, branch string) (external.BranchHead, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodHead, repo, "", branch); err != nil {
		return external.BranchHead{}, err
	}
	h, ok := f.repo(repo).heads[branch]
	return external.BranchHead{Head: h, Exists: ok}, nil
}

// Contains implements forge.Reader.
func (f *Forge) Contains(_ context.Context, repo forge.Repo, branch, commit string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodContains, repo, "", branch, commit); err != nil {
		return false, err
	}
	return f.repo(repo).history[branch][commit], nil
}

// BranchConclusion implements forge.Reader. A head without a set conclusion
// is pending.
func (f *Forge) BranchConclusion(_ context.Context, repo forge.Repo, branch, head string) (external.Conclusion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodBranchConclusion, repo, "", branch, head); err != nil {
		return external.Conclusion{}, err
	}
	return f.conclusion(f.repo(repo), head), nil
}

// SegmentConclusion implements forge.Reader.
func (f *Forge) SegmentConclusion(_ context.Context, repo forge.Repo, req external.CheckRequestRef, head, target string) (forge.SegmentResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodSegmentConclusion, repo, "", req, head, target); err != nil {
		return forge.SegmentResult{}, err
	}
	rs := f.repo(repo)
	r := rs.findRequest(req)
	if r == nil {
		return forge.SegmentResult{}, fmt.Errorf("%w: check request %s", external.ErrNotFound, req.Ref)
	}
	return forge.SegmentResult{Conclusion: f.conclusion(rs, head), RequestOpen: r.open}, nil
}

func (f *Forge) conclusion(rs *repoState, head string) external.Conclusion {
	if c, ok := rs.conclusions[head]; ok {
		return c
	}
	return external.Conclusion{State: external.ConclusionPending}
}

// Capacity implements forge.Reader.
func (f *Forge) Capacity(_ context.Context, repo forge.Repo) (external.Capacity, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodCapacity, repo, ""); err != nil {
		return external.Capacity{}, err
	}
	return f.repo(repo).capacity, nil
}

// Writes.

// Apply implements forge.Writer.
func (f *Forge) Apply(_ context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodApply, repo, op.Kind, op); err != nil {
		return forge.Outcome{}, err
	}
	if err := op.Validate(); err != nil {
		return forge.Outcome{}, err
	}
	rs := f.repo(repo)
	now := f.clock.Now()
	var out forge.Outcome
	switch op.Kind {
	case forge.OpOpenIssue:
		f.seq++
		ref := f.issueRef(f.seq)
		rs.issues = append(rs.issues, &issueRec{
			seq:   f.seq,
			title: op.Title,
			issue: forge.Issue{Ref: ref, Item: op.Item, Open: true, Created: now, Updated: now},
		})
		out.Issue = ref
	case forge.OpCloseIssue:
		r := rs.findIssue(op.Issue)
		if r == nil {
			return out, notFound("issue", op.Issue.Ref)
		}
		r.issue.Open, r.issue.CloseReason, r.issue.Updated = false, op.Reason, now
	case forge.OpReopenIssue:
		r := rs.findIssue(op.Issue)
		if r == nil {
			return out, notFound("issue", op.Issue.Ref)
		}
		r.issue.Open, r.issue.CloseReason, r.issue.Updated = true, "", now
	case forge.OpLinkSubIssue:
		rs.links[[2]external.IssueRef{op.Parent, op.Child}] = true
	case forge.OpUnlinkSubIssue:
		delete(rs.links, [2]external.IssueRef{op.Parent, op.Child})
	case forge.OpStartCheck:
		r := rs.findRequestFor(op.Branch, op.Target)
		if r == nil {
			f.seq++
			r = &requestRec{
				ref:    external.CheckRequestRef{Ref: fmt.Sprintf("request-%d", f.seq), URL: fmt.Sprintf("%s/requests/%d", f.url, f.seq)},
				branch: op.Branch, target: op.Target, head: op.Head, open: true,
			}
			rs.requests = append(rs.requests, r)
		} else if r.head != op.Head {
			return out, mismatch(op.Branch, op.Target)
		}
		out.Request = r.ref
	case forge.OpRetryCheck:
		r := rs.findRequest(op.Request)
		if r == nil {
			return out, notFound("check request", op.Request.Ref)
		}
		if rs.rerunnable(r.head) {
			r.reruns++
			r.cancelled = false
			rs.startRerun(r.head)
		}
	case forge.OpRetryBranchCheck:
		if rs.rerunnable(op.Head) {
			if rs.branchReruns == nil {
				rs.branchReruns = map[[2]string]int{}
			}
			rs.branchReruns[[2]string{op.Branch, op.Head}]++
			rs.startRerun(op.Head)
		}
	case forge.OpCancelCheck:
		r := rs.findRequest(op.Request)
		if r == nil {
			return out, notFound("check request", op.Request.Ref)
		}
		r.cancelled = true
	case forge.OpCloseCheckRequest:
		r := rs.findRequest(op.Request)
		if r == nil {
			return out, notFound("check request", op.Request.Ref)
		}
		r.open = false
	case forge.OpFastForward:
		head, ok := rs.heads[op.Branch]
		if !ok {
			return out, notFound("branch", op.Branch)
		}
		switch head {
		case op.Expected:
			if text, refused := rs.refusals[op.Branch]; refused {
				out.FastForward = external.FastForwardResult{Outcome: external.FastForwardProtectionRejected, Text: text}
				break
			}
			rs.setHead(op.Branch, op.Next)
			out.FastForward = external.FastForwardResult{Outcome: external.FastForwardSucceeded}
		case op.Next:
			out.FastForward = external.FastForwardResult{Outcome: external.FastForwardSucceeded}
		default:
			out.FastForward = external.FastForwardResult{Outcome: external.FastForwardHeadMoved}
		}
	case forge.OpDeleteBranch:
		if _, ok := rs.heads[op.Branch]; !ok {
			return out, notFound("branch", op.Branch)
		}
		delete(rs.heads, op.Branch)
	}
	rs.version++
	return out, nil
}

// Verify implements forge.Writer. For open-issue after a send it waits on the
// injected clock until 15 s after sent.At.
func (f *Forge) Verify(ctx context.Context, repo forge.Repo, op forge.Op, sent *forge.Sent) (forge.Verdict, error) {
	if op.Kind == forge.OpOpenIssue && sent != nil {
		if err := f.waitUntil(ctx, sent.At.Add(markerWait)); err != nil {
			return forge.Verdict{}, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(MethodVerify, repo, op.Kind, op, sent); err != nil {
		return forge.Verdict{}, err
	}
	if err := op.Validate(); err != nil {
		return forge.Verdict{}, err
	}
	rs := f.repo(repo)
	var v forge.Verdict
	switch op.Kind {
	case forge.OpOpenIssue:
		var found []*issueRec
		for _, r := range rs.issues {
			if r.issue.Item != op.Item || !f.visible(r.issue.Created) {
				continue
			}
			if sent != nil && r.issue.Created.Before(sent.At.Add(-markerLookback)) {
				continue
			}
			found = append(found, r)
		}
		if len(found) == 0 {
			return v, nil
		}
		sort.SliceStable(found, func(i, j int) bool {
			if !found[i].issue.Created.Equal(found[j].issue.Created) {
				return found[i].issue.Created.Before(found[j].issue.Created)
			}
			return found[i].seq < found[j].seq
		})
		now := f.clock.Now()
		for _, r := range found[1:] {
			if r.issue.Open {
				r.issue.Open, r.issue.CloseReason, r.issue.Updated = false, external.CloseNotPlanned, now
				rs.version++
			}
		}
		v.Applied, v.Outcome.Issue = true, found[0].issue.Ref
	case forge.OpCloseIssue:
		r := rs.findIssue(op.Issue)
		if r == nil {
			return v, notFound("issue", op.Issue.Ref)
		}
		v.Applied = !r.issue.Open && r.issue.CloseReason == op.Reason
	case forge.OpReopenIssue:
		r := rs.findIssue(op.Issue)
		if r == nil {
			return v, notFound("issue", op.Issue.Ref)
		}
		v.Applied = r.issue.Open
	case forge.OpLinkSubIssue:
		v.Applied = rs.links[[2]external.IssueRef{op.Parent, op.Child}]
	case forge.OpUnlinkSubIssue:
		v.Applied = !rs.links[[2]external.IssueRef{op.Parent, op.Child}]
	case forge.OpStartCheck:
		r := rs.findRequestFor(op.Branch, op.Target)
		if r == nil {
			return v, nil
		}
		if r.head != op.Head {
			return v, mismatch(op.Branch, op.Target)
		}
		v.Applied, v.Outcome.Request = true, r.ref
	case forge.OpRetryCheck:
		r := rs.findRequest(op.Request)
		if r == nil {
			return v, notFound("check request", op.Request.Ref)
		}
		v.Reruns = r.reruns
		v.Applied = rs.rerunVerdict(r.head, r.reruns, sent)
	case forge.OpRetryBranchCheck:
		v.Reruns = rs.branchReruns[[2]string{op.Branch, op.Head}]
		v.Applied = rs.rerunVerdict(op.Head, v.Reruns, sent)
	case forge.OpCancelCheck:
		r := rs.findRequest(op.Request)
		if r == nil {
			return v, notFound("check request", op.Request.Ref)
		}
		v.Applied = r.cancelled
	case forge.OpCloseCheckRequest:
		r := rs.findRequest(op.Request)
		if r == nil {
			return v, notFound("check request", op.Request.Ref)
		}
		v.Applied = !r.open
	case forge.OpFastForward:
		head, ok := rs.heads[op.Branch]
		if !ok {
			return v, notFound("branch", op.Branch)
		}
		switch head {
		case op.Next:
			v.Applied = true
			v.Outcome.FastForward = external.FastForwardResult{Outcome: external.FastForwardSucceeded}
		case op.Expected:
		default:
			v.Applied = true
			v.Outcome.FastForward = external.FastForwardResult{Outcome: external.FastForwardHeadMoved}
		}
	case forge.OpDeleteBranch:
		_, ok := rs.heads[op.Branch]
		v.Applied = !ok
	}
	return v, nil
}

// waitUntil blocks until the injected clock reaches t or ctx ends.
func (f *Forge) waitUntil(ctx context.Context, t time.Time) error {
	d := t.Sub(f.clock.Now())
	if d <= 0 {
		return nil
	}
	timer := f.clock.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func notFound(what, ref string) error {
	return fmt.Errorf("%w: %s %s", external.ErrNotFound, what, ref)
}

func mismatch(branch, target string) error {
	return fmt.Errorf("%w: check request of %s to %s has another head", external.ErrMismatch, branch, target)
}
