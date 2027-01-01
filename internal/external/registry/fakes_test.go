package registry_test

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/registry"
)

// Names of the Store methods in the fake's call log.
const (
	mSavePending     = "SavePending"
	mProjectByRepo   = "ProjectByRepo"
	mConfirm         = "Confirm"
	mDeletePending   = "DeletePending"
	mSetInterval     = "SetInterval"
	mProject         = "Project"
	mProjectByName   = "ProjectByName"
	mListProjects    = "ListProjects"
	mListWithPending = "ListWithPending"
	mRemoteURL       = "RemoteURL"
	mProjectRepo     = "ProjectRepo"
)

// storeCall is one call the fake store received; at is set for SavePending
// and Confirm.
type storeCall struct {
	method  string
	project ids.ProjectID
	tx      *gorm.DB
	at      time.Time
}

// entry is a confirmed project or a pending registration.
type entry struct {
	project  external.Project
	remote   string
	forgeURL string
	repo     forge.RepoInfo
	isNew    bool
	interval time.Duration
	order    int
}

type space struct {
	projects map[ids.ProjectID]*entry
	pending  map[ids.ProjectID]*entry
}

// fakeStore is an in-memory registry.Store with the semantics of its
// interface, one space per tenant, one-shot error injection per method, a
// hook per method run before the call takes effect, and a call log. It is
// safe for concurrent use.
type fakeStore struct {
	mu     sync.Mutex
	spaces map[tenant.ID]*space
	calls  []storeCall
	fail   map[string]error
	hooks  map[string]func()
	order  int
	seq    seq
}

var _ registry.Store = (*fakeStore)(nil)

func newFakeStore() *fakeStore {
	return &fakeStore{spaces: map[tenant.ID]*space{}, fail: map[string]error{}, hooks: map[string]func(){}}
}

// failNext makes the next call of method return err without effect.
func (s *fakeStore) failNext(method string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[method] = err
}

// onCall runs f, outside the store's lock, at the start of every call of
// method.
func (s *fakeStore) onCall(method string, f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hooks[method] = f
}

// callLog returns the calls received so far.
func (s *fakeStore) callLog() []storeCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]storeCall(nil), s.calls...)
}

// callsTo returns the calls of method received so far.
func (s *fakeStore) callsTo(method string) []storeCall {
	var out []storeCall
	for _, c := range s.callLog() {
		if c.method == method {
			out = append(out, c)
		}
	}
	return out
}

// bump grows the ProjectsChanged sequence.
func (s *fakeStore) bump() { s.seq.bump() }

// addProject stores a confirmed project of repo on forgeURL with remote.
func (s *fakeStore) addProject(ctx context.Context, p external.Project, forgeURL string, repo forge.RepoInfo, remote string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.order++
	p.Pending = false
	s.space(ctx).projects[p.ID] = &entry{project: p, remote: remote, forgeURL: forgeURL, repo: repo, order: s.order}
}

// addPending stores a pending first registration of repo on forgeURL with
// remote.
func (s *fakeStore) addPending(ctx context.Context, p external.Project, forgeURL string, repo forge.RepoInfo, remote string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p.Pending = true
	s.space(ctx).pending[p.ID] = &entry{project: p, remote: remote, forgeURL: forgeURL, repo: repo, isNew: true}
}

// hasPending reports whether a registration of id is pending.
func (s *fakeStore) hasPending(ctx context.Context, id ids.ProjectID) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.space(ctx).pending[id]
	return ok
}

// pendingEntry returns a copy of the pending registration of id.
func (s *fakeStore) pendingEntry(ctx context.Context, id ids.ProjectID) (entry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	e := s.space(ctx).pending[id]
	if e == nil {
		return entry{}, false
	}
	return *e, true
}

// interval returns the interval of the confirmed project or pending first
// registration id.
func (s *fakeStore) interval(ctx context.Context, id ids.ProjectID) time.Duration {
	s.mu.Lock()
	defer s.mu.Unlock()
	if e := s.firstOrConfirmed(s.space(ctx), id); e != nil {
		return e.interval
	}
	return 0
}

// space returns the tenant's space; the caller holds s.mu and ctx carries a
// tenant.
func (s *fakeStore) space(ctx context.Context) *space {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		panic("fakeStore: no tenant in ctx")
	}
	sp := s.spaces[id]
	if sp == nil {
		sp = &space{projects: map[ids.ProjectID]*entry{}, pending: map[ids.ProjectID]*entry{}}
		s.spaces[id] = sp
	}
	return sp
}

// enter logs c, runs its hook, and returns with s.mu held the tenant's space,
// or the error the call returns.
func (s *fakeStore) enter(ctx context.Context, c storeCall) (*space, error) {
	s.mu.Lock()
	s.calls = append(s.calls, c)
	hook := s.hooks[c.method]
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	s.mu.Lock()
	if _, ok := tenant.FromContext(ctx); !ok {
		return nil, tenant.ErrNoTenantInContext
	}
	if err, ok := s.fail[c.method]; ok {
		delete(s.fail, c.method)
		return nil, err
	}
	return s.space(ctx), nil
}

// firstOrConfirmed returns the confirmed project id, else the pending first
// registration id, else nil.
func (s *fakeStore) firstOrConfirmed(sp *space, id ids.ProjectID) *entry {
	if e := sp.projects[id]; e != nil {
		return e
	}
	if e := sp.pending[id]; e != nil && e.isNew {
		return e
	}
	return nil
}

func notFound(id any) error {
	return fmt.Errorf("%w: %v", external.ErrProjectNotFound, id)
}

func (s *fakeStore) SavePending(ctx context.Context, p external.Project, remoteURL, forgeURL string, repo forge.RepoInfo, isNew bool, at time.Time) error {
	sp, err := s.enter(ctx, storeCall{method: mSavePending, project: p.ID, at: at})
	defer s.mu.Unlock()
	if err != nil {
		return err
	}
	for id, e := range sp.pending {
		if e.forgeURL == forgeURL && e.repo.ID == repo.ID {
			delete(sp.pending, id)
		}
	}
	p.Pending = isNew
	sp.pending[p.ID] = &entry{project: p, remote: remoteURL, forgeURL: forgeURL, repo: repo, isNew: isNew}
	return nil
}

func (s *fakeStore) ProjectByRepo(ctx context.Context, forgeURL, repoID string) (external.Project, error) {
	sp, err := s.enter(ctx, storeCall{method: mProjectByRepo})
	defer s.mu.Unlock()
	if err != nil {
		return external.Project{}, err
	}
	for _, e := range sp.projects {
		if e.forgeURL == forgeURL && e.repo.ID == repoID {
			return e.project, nil
		}
	}
	return external.Project{}, notFound(repoID)
}

func (s *fakeStore) Confirm(ctx context.Context, project ids.ProjectID, at time.Time) (bool, error) {
	sp, err := s.enter(ctx, storeCall{method: mConfirm, project: project, at: at})
	defer s.mu.Unlock()
	if err != nil {
		return false, err
	}
	pe := sp.pending[project]
	if pe == nil {
		if sp.projects[project] != nil {
			return false, nil
		}
		return false, notFound(project)
	}
	delete(sp.pending, project)
	if ce := sp.projects[project]; ce != nil {
		ce.project.Name, ce.project.DefaultBranch = pe.project.Name, pe.project.DefaultBranch
		ce.remote, ce.repo = pe.remote, pe.repo
	} else {
		s.order++
		pe.project.Pending, pe.isNew, pe.order = false, false, s.order
		sp.projects[project] = pe
	}
	s.seq.bump()
	return true, nil
}

func (s *fakeStore) DeletePending(ctx context.Context, project ids.ProjectID) error {
	sp, err := s.enter(ctx, storeCall{method: mDeletePending, project: project})
	defer s.mu.Unlock()
	if err != nil {
		return err
	}
	delete(sp.pending, project)
	return nil
}

func (s *fakeStore) SetInterval(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	sp, err := s.enter(ctx, storeCall{method: mSetInterval, project: project})
	defer s.mu.Unlock()
	if err != nil {
		return err
	}
	e := s.firstOrConfirmed(sp, project)
	if e == nil {
		return notFound(project)
	}
	e.interval = interval
	return nil
}

func (s *fakeStore) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error) {
	sp, err := s.enter(ctx, storeCall{method: mProject, project: id, tx: tx})
	defer s.mu.Unlock()
	if err != nil {
		return external.Project{}, err
	}
	if e := s.firstOrConfirmed(sp, id); e != nil {
		return e.project, nil
	}
	return external.Project{}, notFound(id)
}

func (s *fakeStore) ProjectByName(ctx context.Context, tx *gorm.DB, name string) (external.Project, error) {
	sp, err := s.enter(ctx, storeCall{method: mProjectByName, tx: tx})
	defer s.mu.Unlock()
	if err != nil {
		return external.Project{}, err
	}
	var found *entry
	for _, e := range sp.projects {
		if e.project.Name == name && (found == nil || e.order > found.order) {
			found = e
		}
	}
	if found == nil {
		return external.Project{}, notFound(name)
	}
	return found.project, nil
}

func (s *fakeStore) ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	sp, err := s.enter(ctx, storeCall{method: mListProjects, tx: tx})
	defer s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	list := make([]external.Project, 0, len(sp.projects))
	for _, e := range sp.projects {
		list = append(list, e.project)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list, nil
}

func (s *fakeStore) ListWithPending(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	sp, err := s.enter(ctx, storeCall{method: mListWithPending, tx: tx})
	defer s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	var list []external.Project
	for _, e := range sp.projects {
		list = append(list, e.project)
	}
	for _, e := range sp.pending {
		if e.isNew {
			list = append(list, e.project)
		}
	}
	return list, nil
}

func (s *fakeStore) RemoteURL(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (string, error) {
	sp, err := s.enter(ctx, storeCall{method: mRemoteURL, project: id, tx: tx})
	defer s.mu.Unlock()
	if err != nil {
		return "", err
	}
	if e := s.firstOrConfirmed(sp, id); e != nil {
		return e.remote, nil
	}
	return "", notFound(id)
}

func (s *fakeStore) ProjectRepo(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (string, forge.RepoInfo, error) {
	sp, err := s.enter(ctx, storeCall{method: mProjectRepo, project: id, tx: tx})
	defer s.mu.Unlock()
	if err != nil {
		return "", forge.RepoInfo{}, err
	}
	if e := s.firstOrConfirmed(sp, id); e != nil {
		return e.forgeURL, e.repo, nil
	}
	return "", forge.RepoInfo{}, notFound(id)
}

func (s *fakeStore) ProjectsChanged() changeseq.Waiter { return &s.seq }

// seq is a changeseq.Waiter the fake store grows.
type seq struct {
	mu sync.Mutex
	n  uint64
	ch chan struct{}
}

func (q *seq) ChangeSeq() uint64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

func (q *seq) bump() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.n++
	if q.ch != nil {
		close(q.ch)
		q.ch = nil
	}
}

func (q *seq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	for {
		q.mu.Lock()
		if q.n > seen {
			n := q.n
			q.mu.Unlock()
			return n, nil
		}
		if q.ch == nil {
			q.ch = make(chan struct{})
		}
		ch := q.ch
		q.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// fakeCredentials is a scripted registry.Credentials that records the forge
// URL of every call. It is safe for concurrent use.
type fakeCredentials struct {
	mu    sync.Mutex
	next  []error
	calls []string
}

var _ registry.Credentials = (*fakeCredentials)(nil)

// failNext makes the next call return err.
func (c *fakeCredentials) failNext(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.next = append(c.next, err)
}

// called returns the forge URLs of the calls so far.
func (c *fakeCredentials) called() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.calls...)
}

func (c *fakeCredentials) UpdateCredential(_ context.Context, forgeURL string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, forgeURL)
	if len(c.next) == 0 {
		return nil
	}
	err := c.next[0]
	c.next = c.next[1:]
	return err
}

const testTenant tenant.ID = "tenant-a"

const forgeURL = "https://forge.test"

var start = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

// rig is a Registry over fakes: one project root, one memory root and the
// forge at forgeURL first among the forges.
type rig struct {
	ctx         context.Context
	store       *fakeStore
	creds       *fakeCredentials
	tokens      *forgetest.TokenSource
	clock       *clocktest.Manual
	forge       *forgetest.Forge
	projectRoot string
	memoryRoot  string
	reg         *registry.Registry
}

// newRig builds a rig whose forges are its own followed by more.
func newRig(t *testing.T, more ...forge.Forge) *rig {
	t.Helper()
	clk := clocktest.New(start)
	r := &rig{
		ctx:         tenanttest.Enter(t, context.Background(), testTenant),
		store:       newFakeStore(),
		creds:       &fakeCredentials{},
		tokens:      forgetest.NewTokenSource(),
		clock:       clk,
		forge:       forgetest.NewForge(forgeURL, clk),
		projectRoot: t.TempDir(),
		memoryRoot:  t.TempDir(),
	}
	reg, err := registry.New(r.options(more...))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	r.reg = reg
	return r
}

// options returns the Options the rig builds its Registry from.
func (r *rig) options(more ...forge.Forge) registry.Options {
	return registry.Options{
		Store:        r.store,
		Forges:       append([]forge.Forge{r.forge}, more...),
		Tokens:       r.tokens,
		Credentials:  r.creds,
		Clock:        r.clock,
		ProjectRoots: []string{r.projectRoot},
		MemoryRoot:   r.memoryRoot,
	}
}

// project returns a project with a fresh id whose root is name under the
// project root and whose memory directory is its id under the memory root.
func (r *rig) project(name string) external.Project {
	id := ids.New[ids.ProjectID]()
	return external.Project{
		ID:            id,
		Name:          name,
		Root:          r.projectRoot + "/" + name,
		MemoryDir:     r.memoryRoot + "/" + string(id),
		DefaultBranch: "main",
	}
}
