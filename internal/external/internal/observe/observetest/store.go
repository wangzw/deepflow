// Package observetest holds the in-memory store of package observe and the
// suite that checks any implementation of it. It does not import observe, so
// the tests of observe can use it; Port is observe.Store's method set.
package observetest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Method names a method of observe.Store.
type Method string

// The methods of observe.Store.
const (
	MethodInterval       Method = "Interval"
	MethodProgress       Method = "Progress"
	MethodIssues         Method = "Issues"
	MethodStoredComments Method = "StoredComments"
	MethodTargetBranches Method = "TargetBranches"
	MethodBranches       Method = "Branches"
	MethodSaveIssues     Method = "SaveIssues"
	MethodSaveComments   Method = "SaveComments"
	MethodSaveBranches   Method = "SaveBranches"
	MethodSaveRound      Method = "SaveRound"
	MethodChanges        Method = "Changes"
	MethodState          Method = "State"
)

// Call is one recorded call.
type Call struct {
	// Method is the method called.
	Method Method
	// Project is the project argument.
	Project ids.ProjectID
	// Tx is the transaction argument of Changes and State, as passed.
	Tx *gorm.DB
}

var errNoTenant = errors.New("observetest: context carries no tenant")

// Setup is what a test does to a store before observation: the rows other
// units write. *Store satisfies it; an SQL store's test supplies its own.
type Setup interface {
	// AddProject confirms a project observed since the given time.
	AddProject(ctx context.Context, project ids.ProjectID, since time.Time) error
	// AddPending records a first registration not yet confirmed.
	AddPending(ctx context.Context, project ids.ProjectID) error
	// AddIssue records an issue the service opened in the project.
	AddIssue(ctx context.Context, project ids.ProjectID, s external.IssueState) error
	// AddTargetBranch records a target branch of the project.
	AddTargetBranch(ctx context.Context, project ids.ProjectID, branch string) error
	// SetInterval sets the observation interval of the project.
	SetInterval(ctx context.Context, project ids.ProjectID, d time.Duration) error
}

type storedComment struct {
	issue string
	c     external.Comment
}

type project struct {
	pending     bool
	since       time.Time
	interval    time.Duration
	issuePos    time.Time
	commentPos  time.Time
	issues      []external.IssueState
	comments    map[string]storedComment
	targets     []string
	branches    map[string]external.BranchState
	lastSuccess time.Time
	lastRound   external.Round
}

type tenantData struct {
	projects map[ids.ProjectID]*project
	changes  []external.Change
}

// Store implements Port in memory, scoped by tenant. It is safe for
// concurrent use.
type Store struct {
	mu      sync.Mutex
	tenants map[tenant.ID]*tenantData
	last    int64
	calls   []Call
	next    map[Method][]error
}

var (
	_ Port  = (*Store)(nil)
	_ Setup = (*Store)(nil)
)

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{
		tenants: map[tenant.ID]*tenantData{},
		next:    map[Method][]error{},
	}
}

// FailNext makes the next call of m, after the calls already queued for m,
// return err without reading or writing anything.
func (s *Store) FailNext(m Method, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next[m] = append(s.next[m], err)
}

// Calls returns every call so far in order, failed ones included.
func (s *Store) Calls() []Call {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]Call(nil), s.calls...)
}

// enter records the call, then returns the tenant error or an injected error.
// The caller holds s.mu.
func (s *Store) enter(ctx context.Context, c Call) (*tenantData, error) {
	s.calls = append(s.calls, c)
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, errNoTenant
	}
	if q := s.next[c.Method]; len(q) > 0 {
		s.next[c.Method] = q[1:]
		return nil, q[0]
	}
	return s.data(id), nil
}

func (s *Store) data(id tenant.ID) *tenantData {
	d, ok := s.tenants[id]
	if !ok {
		d = &tenantData{projects: map[ids.ProjectID]*project{}}
		s.tenants[id] = d
	}
	return d
}

// setup returns the tenant's data for a set-up call, which is not recorded.
func (s *Store) setup(ctx context.Context) (*tenantData, error) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, errNoTenant
	}
	return s.data(id), nil
}

func (d *tenantData) find(id ids.ProjectID) (*project, error) {
	p, ok := d.projects[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", external.ErrProjectNotFound, id)
	}
	return p, nil
}

// AddProject implements Setup.
func (s *Store) AddProject(ctx context.Context, id ids.ProjectID, since time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.setup(ctx)
	if err != nil {
		return err
	}
	p, ok := d.projects[id]
	if !ok {
		p = newProject()
		d.projects[id] = p
	}
	p.pending = false
	p.since = since
	return nil
}

// AddPending implements Setup.
func (s *Store) AddPending(ctx context.Context, id ids.ProjectID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.setup(ctx)
	if err != nil {
		return err
	}
	if _, ok := d.projects[id]; !ok {
		p := newProject()
		p.pending = true
		d.projects[id] = p
	}
	return nil
}

// AddIssue implements Setup.
func (s *Store) AddIssue(ctx context.Context, id ids.ProjectID, is external.IssueState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.setup(ctx)
	if err != nil {
		return err
	}
	p, err := d.find(id)
	if err != nil {
		return err
	}
	is.Comments = nil
	p.issues = append(p.issues, is)
	return nil
}

// AddTargetBranch implements Setup.
func (s *Store) AddTargetBranch(ctx context.Context, id ids.ProjectID, branch string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.setup(ctx)
	if err != nil {
		return err
	}
	p, err := d.find(id)
	if err != nil {
		return err
	}
	for _, b := range p.targets {
		if b == branch {
			return nil
		}
	}
	p.targets = append(p.targets, branch)
	sort.Strings(p.targets)
	return nil
}

// SetInterval implements Setup.
func (s *Store) SetInterval(ctx context.Context, id ids.ProjectID, interval time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.setup(ctx)
	if err != nil {
		return err
	}
	p, err := d.find(id)
	if err != nil {
		return err
	}
	p.interval = interval
	return nil
}

func newProject() *project {
	return &project{
		comments: map[string]storedComment{},
		branches: map[string]external.BranchState{},
	}
}

// lookup records the call and returns the project.
func (s *Store) lookup(ctx context.Context, m Method, id ids.ProjectID, tx *gorm.DB) (*tenantData, *project, error) {
	d, err := s.enter(ctx, Call{Method: m, Project: id, Tx: tx})
	if err != nil {
		return nil, nil, err
	}
	p, err := d.find(id)
	if err != nil {
		return nil, nil, err
	}
	return d, p, nil
}

// Interval implements Port.
func (s *Store) Interval(ctx context.Context, id ids.ProjectID) (time.Duration, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodInterval, id, nil)
	if err != nil {
		return 0, err
	}
	return p.interval, nil
}

// Progress implements Port.
func (s *Store) Progress(ctx context.Context, id ids.ProjectID) (issues, comments time.Time, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodProgress, id, nil)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	issues, comments = p.issuePos, p.commentPos
	if issues.IsZero() {
		issues = p.since
	}
	if comments.IsZero() {
		comments = p.since
	}
	return issues, comments, nil
}

// Issues implements Port.
func (s *Store) Issues(ctx context.Context, id ids.ProjectID) ([]external.IssueState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodIssues, id, nil)
	if err != nil {
		return nil, err
	}
	return append([]external.IssueState(nil), p.issues...), nil
}

// StoredComments implements Port.
func (s *Store) StoredComments(ctx context.Context, id ids.ProjectID, commentIDs []string) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodStoredComments, id, nil)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, c := range commentIDs {
		if _, ok := p.comments[c]; ok {
			out = append(out, c)
		}
	}
	return out, nil
}

// TargetBranches implements Port.
func (s *Store) TargetBranches(ctx context.Context, id ids.ProjectID) ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodTargetBranches, id, nil)
	if err != nil {
		return nil, err
	}
	return append([]string(nil), p.targets...), nil
}

// Branches implements Port.
func (s *Store) Branches(ctx context.Context, id ids.ProjectID) ([]external.BranchState, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodBranches, id, nil)
	if err != nil {
		return nil, err
	}
	return p.observed(), nil
}

// observed returns the observed branches sorted by name.
func (p *project) observed() []external.BranchState {
	out := make([]external.BranchState, 0, len(p.branches))
	for _, b := range p.branches {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Branch < out[j].Branch })
	return out
}

// check validates the changes of a save call for project id.
func check(id ids.ProjectID, changes []external.Change) error {
	for i, c := range changes {
		if c.Project != id {
			return fmt.Errorf("%w: change %d names project %q, not %q", external.ErrInvalid, i, c.Project, id)
		}
		if !c.Kind.Valid() {
			return fmt.Errorf("%w: change %d has kind %q", external.ErrInvalid, i, c.Kind)
		}
	}
	return nil
}

// append assigns numbers to the changes and adds them to the tenant's table.
// The caller holds s.mu.
func (s *Store) append(d *tenantData, changes []external.Change) {
	for _, c := range changes {
		s.last++
		c.Number = s.last
		if c.Comment != nil {
			cc := *c.Comment
			c.Comment = &cc
		}
		d.changes = append(d.changes, c)
	}
}

// SaveIssues implements Port.
func (s *Store) SaveIssues(ctx context.Context, id ids.ProjectID, issues []external.IssueState, changes []external.Change, position time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, p, err := s.lookup(ctx, MethodSaveIssues, id, nil)
	if err != nil {
		return err
	}
	if err := check(id, changes); err != nil {
		return err
	}
	for _, in := range issues {
		for i := range p.issues {
			if p.issues[i].Issue.Ref == in.Issue.Ref {
				p.issues[i].Open = in.Open
			}
		}
	}
	s.append(d, changes)
	p.issuePos = position
	return nil
}

// SaveComments implements Port.
func (s *Store) SaveComments(ctx context.Context, id ids.ProjectID, comments []forge.Comment, changes []external.Change, position time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, p, err := s.lookup(ctx, MethodSaveComments, id, nil)
	if err != nil {
		return err
	}
	if err := check(id, changes); err != nil {
		return err
	}
	for _, c := range comments {
		if _, ok := p.comments[c.ID]; !ok {
			p.comments[c.ID] = storedComment{issue: c.Issue.Ref, c: c.Comment}
		}
	}
	s.append(d, changes)
	p.commentPos = position
	return nil
}

// SaveBranches implements Port. A branch that is not a recorded
// target branch is ignored, as an update of a row that does not exist.
func (s *Store) SaveBranches(ctx context.Context, id ids.ProjectID, branches []external.BranchState, changes []external.Change) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, p, err := s.lookup(ctx, MethodSaveBranches, id, nil)
	if err != nil {
		return err
	}
	if err := check(id, changes); err != nil {
		return err
	}
	for _, b := range branches {
		for _, t := range p.targets {
			if t == b.Branch {
				p.branches[b.Branch] = b
			}
		}
	}
	s.append(d, changes)
	return nil
}

// SaveRound implements Port.
func (s *Store) SaveRound(ctx context.Context, id ids.ProjectID, round external.Round) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodSaveRound, id, nil)
	if err != nil {
		return err
	}
	if round.Failure != nil {
		f := *round.Failure
		round.Failure = &f
	}
	p.lastRound = round
	if round.Succeeded {
		p.lastSuccess = round.Started
	}
	return nil
}

// Changes implements Port.
func (s *Store) Changes(ctx context.Context, tx *gorm.DB, id ids.ProjectID, after int64, limit int) ([]external.Change, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, _, err := s.lookup(ctx, MethodChanges, id, tx)
	if err != nil {
		return nil, err
	}
	if limit <= 0 {
		return nil, fmt.Errorf("%w: limit %d", external.ErrInvalid, limit)
	}
	var out []external.Change
	for _, c := range d.changes {
		if c.Project != id || c.Number <= after {
			continue
		}
		if c.Comment != nil {
			cc := *c.Comment
			c.Comment = &cc
		}
		out = append(out, c)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// State implements Port.
func (s *Store) State(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, p, err := s.lookup(ctx, MethodState, id, tx)
	if err != nil {
		return external.State{}, err
	}
	st := external.State{Project: id}
	if p.pending {
		return st, nil
	}
	st.Since = p.since
	st.LastSuccess = p.lastSuccess
	st.LastRound = p.lastRound
	if p.lastRound.Failure != nil {
		f := *p.lastRound.Failure
		st.LastRound.Failure = &f
	}
	st.Branches = p.observed()
	for _, is := range p.issues {
		is.Comments = p.commentsOf(is.Issue.Ref)
		st.Issues = append(st.Issues, is)
	}
	return st, nil
}

// commentsOf returns the stored comments of an issue ordered by time, then id.
func (p *project) commentsOf(ref string) []external.Comment {
	var out []external.Comment
	for _, c := range p.comments {
		if c.issue == ref {
			out = append(out, c.c)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].At.Equal(out[j].At) {
			return out[i].At.Before(out[j].At)
		}
		return out[i].ID < out[j].ID
	})
	return out
}
