// Package writestest provides an in-memory write-record store and the
// contract suite every store satisfies.
package writestest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
)

var _ writes.Store = (*Store)(nil)

var errNoTenant = errors.New("writestest: context carries no tenant")

// Method names one method of writes.Store, for error injection.
type Method string

// The methods of the store.
const (
	MethodRecord          Method = "Record"
	MethodPut             Method = "Put"
	MethodIssueOf         Method = "IssueOf"
	MethodPendingOpens    Method = "PendingOpens"
	MethodClosedByService Method = "ClosedByService"
	MethodAddTargetBranch Method = "AddTargetBranch"
)

type issueKey struct {
	project ids.ProjectID
	item    ids.ItemID
}

type tenantData struct {
	records  map[ids.IdempotencyKey]writes.Record
	issues   map[issueKey]external.IssueState
	branches map[ids.ProjectID]map[string]bool
}

// Store is an in-memory writes.Store, scoped by tenant and safe for
// concurrent use.
type Store struct {
	mu      sync.Mutex
	tenants map[tenant.ID]*tenantData
	next    map[Method]error
}

// NewStore returns an empty store.
func NewStore() *Store {
	return &Store{
		tenants: map[tenant.ID]*tenantData{},
		next:    map[Method]error{},
	}
}

// FailNext makes the next call of m return err without reading or writing
// anything.
func (s *Store) FailNext(m Method, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.next[m] = err
}

// enter returns the tenant's data, or the tenant error or an injected error.
// The caller holds s.mu.
func (s *Store) enter(ctx context.Context, m Method) (*tenantData, error) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, errNoTenant
	}
	if err, ok := s.next[m]; ok {
		delete(s.next, m)
		return nil, err
	}
	return s.data(id), nil
}

func (s *Store) data(id tenant.ID) *tenantData {
	d, ok := s.tenants[id]
	if !ok {
		d = &tenantData{
			records:  map[ids.IdempotencyKey]writes.Record{},
			issues:   map[issueKey]external.IssueState{},
			branches: map[ids.ProjectID]map[string]bool{},
		}
		s.tenants[id] = d
	}
	return d
}

// Record implements writes.Store.
func (s *Store) Record(ctx context.Context, key ids.IdempotencyKey) (writes.Record, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.enter(ctx, MethodRecord)
	if err != nil {
		return writes.Record{}, false, err
	}
	r, ok := d.records[key]
	return r, ok, nil
}

// Put implements writes.Store.
func (s *Store) Put(ctx context.Context, r writes.Record, issue *external.IssueState) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.enter(ctx, MethodPut)
	if err != nil {
		return err
	}
	if r.Key == "" {
		return fmt.Errorf("%w: empty key", external.ErrInvalid)
	}
	if !r.State.Valid() {
		return fmt.Errorf("%w: state %q", external.ErrInvalid, r.State)
	}
	if old, ok := d.records[r.Key]; ok && old.State == writes.StateSucceeded {
		return fmt.Errorf("writestest: record %q already succeeded", r.Key)
	}
	d.records[r.Key] = r
	if issue != nil {
		k := issueKey{r.Project, issue.Item}
		if _, mapped := d.issues[k]; !mapped {
			d.issues[k] = external.IssueState{Item: issue.Item, Issue: issue.Issue, Open: issue.Open}
		}
	}
	return nil
}

// IssueOf implements writes.Store.
func (s *Store) IssueOf(ctx context.Context, project ids.ProjectID, item ids.ItemID) (external.IssueRef, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.enter(ctx, MethodIssueOf)
	if err != nil {
		return external.IssueRef{}, false, err
	}
	st, ok := d.issues[issueKey{project, item}]
	return st.Issue, ok, nil
}

// PendingOpens implements writes.Store.
func (s *Store) PendingOpens(ctx context.Context, project ids.ProjectID, item ids.ItemID) ([]writes.Record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.enter(ctx, MethodPendingOpens)
	if err != nil {
		return nil, err
	}
	var out []writes.Record
	for _, r := range d.records {
		if r.Project == project && r.Op.Kind == forge.OpOpenIssue && r.Op.Item == item && r.State == writes.StateSent {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Sent.At.Equal(out[j].Sent.At) {
			return out[i].Sent.At.Before(out[j].Sent.At)
		}
		return out[i].Key < out[j].Key
	})
	return out, nil
}

// ClosedByService implements writes.Store.
func (s *Store) ClosedByService(ctx context.Context, project ids.ProjectID, req external.CheckRequestRef) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.enter(ctx, MethodClosedByService)
	if err != nil {
		return false, err
	}
	for _, r := range d.records {
		if r.Project == project && r.Op.Kind == forge.OpCloseCheckRequest && r.Op.Request.Ref == req.Ref &&
			(r.State == writes.StateSent || r.State == writes.StateSucceeded) {
			return true, nil
		}
	}
	return false, nil
}

// AddTargetBranch implements writes.Store.
func (s *Store) AddTargetBranch(ctx context.Context, project ids.ProjectID, branch string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.enter(ctx, MethodAddTargetBranch)
	if err != nil {
		return err
	}
	if branch == "" {
		return fmt.Errorf("%w: empty branch", external.ErrInvalid)
	}
	if d.branches[project] == nil {
		d.branches[project] = map[string]bool{}
	}
	d.branches[project][branch] = true
	return nil
}

// Records returns every record of the context's tenant, ordered by key.
func (s *Store) Records(ctx context.Context) []writes.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil
	}
	var out []writes.Record
	for _, r := range s.data(id).records {
		out = append(out, r)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out
}

// Issues returns the issue rows of the project in the context's tenant,
// ordered by item.
func (s *Store) Issues(ctx context.Context, project ids.ProjectID) []external.IssueState {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil
	}
	var out []external.IssueState
	for k, st := range s.data(id).issues {
		if k.project == project {
			out = append(out, st)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Item < out[j].Item })
	return out
}

// TargetBranches returns the target branches recorded for the project in the
// context's tenant, sorted.
func (s *Store) TargetBranches(ctx context.Context, project ids.ProjectID) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil
	}
	var out []string
	for b := range s.data(id).branches[project] {
		out = append(out, b)
	}
	sort.Strings(out)
	return out
}
