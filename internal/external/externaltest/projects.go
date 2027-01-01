package externaltest

import (
	"context"
	"fmt"
	"path/filepath"
	"sort"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

type projectRec struct {
	project external.Project
	remote  string
}

type registration struct {
	reg external.PendingRegistration
	dir string
	err error
}

// AddProject adds a confirmed project with its registered remote.
func (f *Fake) AddProject(p external.Project, remote string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.projects[p.ID] = &projectRec{project: p, remote: remote}
}

// SetRegistration sets what Register(dir) returns. On success the registration
// becomes pending, as the contract says.
func (f *Fake) SetRegistration(dir string, reg external.PendingRegistration, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.byDir[dir] = registration{reg: reg, dir: dir, err: err}
}

// ChangeSeq implements changeseq.Waiter for the dashboard's sequence, which
// only Confirm moves.
func (f *Fake) ChangeSeq() uint64 { return f.dashboard.ChangeSeq() }

// WaitChange implements changeseq.Waiter for the dashboard's sequence.
func (f *Fake) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return f.dashboard.WaitChange(ctx, seen)
}

var _ changeseq.Waiter = (*Fake)(nil)

// Register implements external.Projects.
func (f *Fake) Register(ctx context.Context, dir string) (external.PendingRegistration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodRegister, Args: []any{dir}}); err != nil {
		return external.PendingRegistration{}, err
	}
	if !filepath.IsAbs(dir) {
		return external.PendingRegistration{}, invalid("directory %q is not absolute", dir)
	}
	r, ok := f.byDir[dir]
	if !ok {
		return external.PendingRegistration{}, &external.RegistrationError{
			Reason: external.RefusedRepositoryUnreadable,
			Text:   fmt.Sprintf("no registration set for %s", dir),
		}
	}
	if r.err != nil {
		return external.PendingRegistration{}, r.err
	}
	f.pending[r.reg.Project] = r
	return r.reg, nil
}

// Confirm implements external.Projects.
func (f *Fake) Confirm(ctx context.Context, project ids.ProjectID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodConfirm, Project: project}); err != nil {
		return err
	}
	r, ok := f.pending[project]
	if !ok {
		if _, done := f.projects[project]; done {
			return nil
		}
		return fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	delete(f.pending, project)
	rec := f.projects[project]
	if rec == nil {
		rec = &projectRec{project: external.Project{
			ID:        project,
			Root:      r.dir,
			MemoryDir: filepath.Join(r.dir, "memory"),
		}}
		f.projects[project] = rec
	}
	rec.project.Name = r.reg.Name
	rec.project.DefaultBranch = r.reg.DefaultBranch
	rec.project.Pending = false
	rec.remote = r.reg.RemoteURL
	f.dashboard.bump()
	return nil
}

// Withdraw implements external.Projects.
func (f *Fake) Withdraw(ctx context.Context, project ids.ProjectID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodWithdraw, Project: project}); err != nil {
		return err
	}
	delete(f.pending, project)
	return nil
}

// SetObservation implements external.Projects.
func (f *Fake) SetObservation(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodSetObservation, Project: project, Args: []any{interval}}); err != nil {
		return err
	}
	if interval <= 0 {
		return invalid("observation interval %v is not positive", interval)
	}
	if !f.known(project) {
		return fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	f.interval[project] = interval
	return nil
}

// Observation returns the interval last set for the project.
func (f *Fake) Observation(project ids.ProjectID) (time.Duration, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.interval[project]
	return d, ok
}

// known reports whether the project is confirmed or a pending first
// registration. The caller holds f.mu.
func (f *Fake) known(id ids.ProjectID) bool {
	if _, ok := f.projects[id]; ok {
		return true
	}
	_, ok := f.pending[id]
	return ok
}

// lookup returns the project as a reader sees it. The caller holds f.mu.
func (f *Fake) lookup(id ids.ProjectID) (external.Project, *projectRec, bool) {
	if rec, ok := f.projects[id]; ok {
		return rec.project, rec, true
	}
	if r, ok := f.pending[id]; ok {
		return external.Project{
			ID:            id,
			Name:          r.reg.Name,
			Root:          r.dir,
			MemoryDir:     filepath.Join(r.dir, "memory"),
			DefaultBranch: r.reg.DefaultBranch,
			Pending:       true,
		}, nil, true
	}
	return external.Project{}, nil, false
}

// Project implements external.Projects.
func (f *Fake) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodProject, Project: id, Tx: tx}); err != nil {
		return external.Project{}, err
	}
	p, _, ok := f.lookup(id)
	if !ok {
		return external.Project{}, fmt.Errorf("%w: %s", external.ErrProjectNotFound, id)
	}
	return p, nil
}

// ProjectByName implements external.Projects.
func (f *Fake) ProjectByName(ctx context.Context, tx *gorm.DB, name string) (external.Project, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodProjectByName, Tx: tx, Args: []any{name}}); err != nil {
		return external.Project{}, err
	}
	if name == "" {
		return external.Project{}, invalid("empty project name")
	}
	for _, rec := range f.projects {
		if rec.project.Name == name && !rec.project.Pending {
			return rec.project, nil
		}
	}
	return external.Project{}, fmt.Errorf("%w: %q", external.ErrProjectNotFound, name)
}

// ListProjects implements external.Projects.
func (f *Fake) ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodListProjects, Tx: tx}); err != nil {
		return nil, err
	}
	list := make([]external.Project, 0, len(f.projects))
	for _, rec := range f.projects {
		if !rec.project.Pending {
			list = append(list, rec.project)
		}
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
	return list, nil
}

var _ external.Projects = (*Fake)(nil)
