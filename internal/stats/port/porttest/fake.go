// Package porttest provides an in-memory double of the four ports of
// internal/stats/port. It serves scripted facts, records every call and models
// no counting rule.
package porttest

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

// Call is one recorded call. Tx is the transaction passed, HasTenant tells
// whether the context carried a tenant and Tenant is that tenant.
type Call struct {
	Method    string
	Tx        *gorm.DB
	HasTenant bool
	Tenant    tenant.ID
}

// Fake implements port.Projects, port.Items, port.Runs and port.Details over
// scripted facts. The zero value is usable and a Fake is safe for concurrent
// use. A call without a tenant in its context fails with an error wrapping
// tenant.ErrNoTenantInContext.
type Fake struct {
	mu       sync.Mutex
	projects []tally.ProjectFact
	items    []tally.ItemFact
	runs     []tally.RunFact
	details  map[ids.RunID]port.RunDetail
	failures map[string]error
	calls    []Call
}

var (
	_ port.Projects = (*Fake)(nil)
	_ port.Items    = (*Fake)(nil)
	_ port.Runs     = (*Fake)(nil)
	_ port.Details  = (*Fake)(nil)
)

// AddProject scripts a confirmed project.
func (f *Fake) AddProject(p tally.ProjectFact) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.projects = append(f.projects, p)
}

// AddItem scripts a task or unit.
func (f *Fake) AddItem(i tally.ItemFact) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.items = append(f.items, i)
}

// AddRun scripts a run; a run with a zero EndedAt is running.
func (f *Fake) AddRun(r tally.RunFact) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs = append(f.runs, r)
}

// SetDetail scripts the telemetry detail of a run.
func (f *Fake) SetDetail(id ids.RunID, d port.RunDetail) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.details == nil {
		f.details = map[ids.RunID]port.RunDetail{}
	}
	f.details[id] = d
}

// Fail makes every later call of the method fail with err, after the tenant
// check; a nil err removes the failure. The method is the port method's name,
// such as "Runs" or "RunDetails".
func (f *Fake) Fail(method string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.failures, method)
		return
	}
	if f.failures == nil {
		f.failures = map[string]error{}
	}
	f.failures[method] = err
}

// Calls returns every call so far in order, failed ones included.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// enter records the call and returns the error of a missing tenant or of a
// scripted failure. The caller holds no lock; enter returns with f.mu held
// only when it returns nil.
func (f *Fake) enter(ctx context.Context, method string, tx *gorm.DB) error {
	f.mu.Lock()
	t, ok := tenant.FromContext(ctx)
	f.calls = append(f.calls, Call{Method: method, Tx: tx, HasTenant: ok, Tenant: t})
	if !ok {
		f.mu.Unlock()
		return fmt.Errorf("porttest: %s: %w", method, tenant.ErrNoTenantInContext)
	}
	if err := f.failures[method]; err != nil {
		f.mu.Unlock()
		return err
	}
	return nil
}

// Project implements port.Projects.
func (f *Fake) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (tally.ProjectFact, error) {
	if err := f.enter(ctx, "Project", tx); err != nil {
		return tally.ProjectFact{}, err
	}
	defer f.mu.Unlock()
	for _, p := range f.projects {
		if p.ID == id {
			return p, nil
		}
	}
	return tally.ProjectFact{}, fmt.Errorf("porttest: project %s: %w", id, port.ErrNotFound)
}

// Projects implements port.Projects.
func (f *Fake) Projects(ctx context.Context, tx *gorm.DB) ([]tally.ProjectFact, error) {
	if err := f.enter(ctx, "Projects", tx); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	return slices.Clone(f.projects), nil
}

// Item implements port.Items.
func (f *Fake) Item(ctx context.Context, tx *gorm.DB, id ids.ItemID) (tally.ItemFact, error) {
	if err := f.enter(ctx, "Item", tx); err != nil {
		return tally.ItemFact{}, err
	}
	defer f.mu.Unlock()
	for _, i := range f.items {
		if i.ID == id {
			return i, nil
		}
	}
	return tally.ItemFact{}, fmt.Errorf("porttest: item %s: %w", id, port.ErrNotFound)
}

// ProjectItems implements port.Items.
func (f *Fake) ProjectItems(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]tally.ItemFact, error) {
	if err := f.enter(ctx, "ProjectItems", tx); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	var out []tally.ItemFact
	for _, i := range f.items {
		if i.Project == project {
			out = append(out, i)
		}
	}
	return out, nil
}

// UnitsOf implements port.Items.
func (f *Fake) UnitsOf(ctx context.Context, tx *gorm.DB, task ids.ItemID) ([]tally.ItemFact, error) {
	if err := f.enter(ctx, "UnitsOf", tx); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	var out []tally.ItemFact
	for _, i := range f.items {
		if i.Kind == tally.ItemUnit && i.Task == task {
			out = append(out, i)
		}
	}
	return out, nil
}

// Runs implements port.Runs.
func (f *Fake) Runs(ctx context.Context, tx *gorm.DB, sel port.RunSelect) ([]tally.RunFact, error) {
	if err := f.enter(ctx, "Runs", tx); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	var out []tally.RunFact
	for _, r := range f.runs {
		if len(sel.Projects) > 0 && !slices.Contains(sel.Projects, r.Project) {
			continue
		}
		if len(sel.Items) > 0 && !slices.Contains(sel.Items, r.Item) {
			continue
		}
		if r.EndedAt.IsZero() {
			if !sel.Running {
				continue
			}
		} else if (!sel.EndedFrom.IsZero() && r.EndedAt.Before(sel.EndedFrom)) ||
			(!sel.EndedTo.IsZero() && !r.EndedAt.Before(sel.EndedTo)) {
			continue
		}
		out = append(out, r)
	}
	return out, nil
}

// RunDetails implements port.Details.
func (f *Fake) RunDetails(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]port.RunDetail, error) {
	if err := f.enter(ctx, "RunDetails", tx); err != nil {
		return nil, err
	}
	defer f.mu.Unlock()
	out := map[ids.RunID]port.RunDetail{}
	for _, id := range runs {
		if d, ok := f.details[id]; ok {
			out[id] = d
		}
	}
	return out, nil
}
