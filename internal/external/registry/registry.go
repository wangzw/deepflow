// Package registry registers projects from their directories on the host and
// looks them up over a Store, implementing external.Projects and, apart from
// ForgeTokenCredential, external.Materials.
package registry

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Options are what a Registry is built from.
type Options struct {
	// Store keeps the projects and pending registrations.
	Store Store
	// Forges are the supported forges with distinct URLs, in the order
	// Forges lists them.
	Forges []forge.Forge
	// Tokens obtains the forge token for a registration.
	Tokens Tokens
	// Credentials updates the forge token credential at registration.
	Credentials Credentials
	// Clock gives the instants of registration and confirmation.
	Clock clock.Clock
	// ProjectRoots are the absolute, clean directories the deployer keeps
	// projects in; a registered directory lies strictly inside one of them.
	ProjectRoots []string
	// MemoryRoot is the absolute, clean directory in which Confirm creates
	// the projects' memory directories; it must exist.
	MemoryRoot string
}

// Registry registers and looks up projects. Every method except ChangeSeq
// and WaitChange first requires a tenant in ctx and without one returns
// tenant.ErrNoTenantInContext, calling nothing. Errors of the Store are
// returned unchanged. Safe for concurrent use.
type Registry struct {
	o Options
	// registerMu is held by Register from its ProjectByRepo to its
	// SavePending and by Confirm throughout, so that neither another
	// registration nor a confirmation of a pending first registration comes
	// between Register's checks and its save.
	registerMu sync.Mutex
}

// New checks o and returns a Registry over it. It returns one error naming
// every problem: a nil Store, Tokens, Credentials or Clock; no forge, a nil
// forge or two forges with one URL; no project root; a project root or
// MemoryRoot that is empty, not absolute or not clean.
func New(o Options) (*Registry, error) {
	var problems []string
	for _, missing := range []struct {
		nil  bool
		name string
	}{
		{o.Store == nil, "store"},
		{o.Tokens == nil, "tokens"},
		{o.Credentials == nil, "credentials"},
		{o.Clock == nil, "clock"},
	} {
		if missing.nil {
			problems = append(problems, "no "+missing.name)
		}
	}
	if len(o.Forges) == 0 {
		problems = append(problems, "no forge")
	}
	seen := map[string]bool{}
	for i, f := range o.Forges {
		switch {
		case f == nil:
			problems = append(problems, fmt.Sprintf("forge %d is nil", i))
		case seen[f.URL()]:
			problems = append(problems, fmt.Sprintf("two forges with URL %s", f.URL()))
		default:
			seen[f.URL()] = true
		}
	}
	if len(o.ProjectRoots) == 0 {
		problems = append(problems, "no project root")
	}
	for _, dir := range o.ProjectRoots {
		problems = appendDirProblem(problems, "project root", dir)
	}
	problems = appendDirProblem(problems, "memory root", o.MemoryRoot)
	if len(problems) > 0 {
		return nil, fmt.Errorf("registry: invalid options: %s", strings.Join(problems, "; "))
	}
	o.Forges = slices.Clone(o.Forges)
	o.ProjectRoots = slices.Clone(o.ProjectRoots)
	return &Registry{o: o}, nil
}

func appendDirProblem(problems []string, what, dir string) []string {
	switch {
	case dir == "":
		return append(problems, what+" is empty")
	case !filepath.IsAbs(dir):
		return append(problems, fmt.Sprintf("%s %q is not absolute", what, dir))
	case filepath.Clean(dir) != dir:
		return append(problems, fmt.Sprintf("%s %q is not clean", what, dir))
	}
	return problems
}

func needTenant(ctx context.Context) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return nil
}

// ChangeSeq returns the sequence of Store.ProjectsChanged.
func (r *Registry) ChangeSeq() uint64 { return r.o.Store.ProjectsChanged().ChangeSeq() }

// WaitChange waits on the sequence of Store.ProjectsChanged.
func (r *Registry) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return r.o.Store.ProjectsChanged().WaitChange(ctx, seen)
}

// Confirm creates the project's memory directory inside MemoryRoot, mode 0700
// with missing parents, and then confirms the project in the store at the
// clock's instant. A memory directory outside MemoryRoot or one that cannot
// be created is an error and leaves the store unchanged. An already confirmed
// project returns nil; an unknown one external.ErrProjectNotFound.
func (r *Registry) Confirm(ctx context.Context, project ids.ProjectID) error {
	if err := needTenant(ctx); err != nil {
		return err
	}
	r.registerMu.Lock()
	defer r.registerMu.Unlock()
	p, err := r.o.Store.Project(ctx, nil, project)
	if err != nil {
		return err
	}
	if err = r.makeMemoryDir(p); err != nil {
		return err
	}
	_, err = r.o.Store.Confirm(ctx, project, clock.NowUTC(r.o.Clock))
	return err
}

// makeMemoryDir creates the memory directory of p; its errors name p and the
// directories by role.
func (r *Registry) makeMemoryDir(p external.Project) error {
	rel, err := filepath.Rel(r.o.MemoryRoot, p.MemoryDir)
	if err != nil || rel == "." || !filepath.IsLocal(rel) {
		return fmt.Errorf("registry: the memory directory of project %s is not inside the memory root", p.Name)
	}
	root, err := os.OpenRoot(r.o.MemoryRoot)
	if err != nil {
		return fmt.Errorf("registry: create the memory directory of project %s: %w", p.Name, withoutPath(err, "memory root"))
	}
	defer func() { _ = root.Close() }()
	if err = root.MkdirAll(rel, 0o700); err != nil {
		return fmt.Errorf("registry: create the memory directory of project %s: %w", p.Name, withoutPath(err, "memory directory"))
	}
	return nil
}

// withoutPath returns err, a *fs.PathError as os.OpenRoot and os.Root's
// methods return, with its path replaced by role, so that its text names no
// configured directory while errors.Is and errors.As match as before.
func withoutPath(err error, role string) error {
	if pe, ok := errors.AsType[*fs.PathError](err); ok {
		return &fs.PathError{Op: pe.Op, Path: role, Err: pe.Err}
	}
	return err
}

// Withdraw drops the pending registration of project, if any.
func (r *Registry) Withdraw(ctx context.Context, project ids.ProjectID) error {
	if err := needTenant(ctx); err != nil {
		return err
	}
	return r.o.Store.DeletePending(ctx, project)
}

// SetObservation sets the observation interval of a confirmed project or a
// pending first registration. A non-positive interval gives
// external.ErrInvalid without reaching the store. It does not reschedule
// observation.
func (r *Registry) SetObservation(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	if err := needTenant(ctx); err != nil {
		return err
	}
	if interval <= 0 {
		return fmt.Errorf("%w: observation interval %v is not positive", external.ErrInvalid, interval)
	}
	return r.o.Store.SetInterval(ctx, project, interval)
}

// Project implements external.Projects.
func (r *Registry) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error) {
	if err := needTenant(ctx); err != nil {
		return external.Project{}, err
	}
	return r.o.Store.Project(ctx, tx, id)
}

// ProjectByName implements external.Projects. An empty name gives
// external.ErrInvalid.
func (r *Registry) ProjectByName(ctx context.Context, tx *gorm.DB, name string) (external.Project, error) {
	if err := needTenant(ctx); err != nil {
		return external.Project{}, err
	}
	if name == "" {
		return external.Project{}, fmt.Errorf("%w: empty project name", external.ErrInvalid)
	}
	return r.o.Store.ProjectByName(ctx, tx, name)
}

// ListProjects implements external.Projects.
func (r *Registry) ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	if err := needTenant(ctx); err != nil {
		return nil, err
	}
	return r.o.Store.ListProjects(ctx, tx)
}

// RemoteURL implements external.Materials.
func (r *Registry) RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error) {
	if err := needTenant(ctx); err != nil {
		return "", err
	}
	return r.o.Store.RemoteURL(ctx, tx, project)
}

// ForgeGuide implements external.Materials with the Guide of the project's
// forge for its repository. A project whose forge is not among
// Options.Forges gives an error wrapping external.ErrUnknownForge.
func (r *Registry) ForgeGuide(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error) {
	if err := needTenant(ctx); err != nil {
		return "", err
	}
	forgeURL, repo, err := r.o.Store.ProjectRepo(ctx, tx, project)
	if err != nil {
		return "", err
	}
	for _, f := range r.o.Forges {
		if f.URL() == forgeURL {
			return f.Guide(&repo), nil
		}
	}
	return "", fmt.Errorf("%w: %s of project %s", external.ErrUnknownForge, forgeURL, project)
}

// BranchURL implements external.Materials with the web link of branch in the
// project's repository on its forge, formed from the registration without
// reading the forge. The branch need not exist. An empty branch is
// external.ErrInvalid; a project whose forge is not among Options.Forges
// gives an error wrapping external.ErrUnknownForge.
func (r *Registry) BranchURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error) {
	if err := needTenant(ctx); err != nil {
		return "", err
	}
	if branch == "" {
		return "", fmt.Errorf("%w: empty branch", external.ErrInvalid)
	}
	forgeURL, repo, err := r.o.Store.ProjectRepo(ctx, tx, project)
	if err != nil {
		return "", err
	}
	for _, f := range r.o.Forges {
		if f.URL() == forgeURL {
			return f.BranchURL(forge.Repo{Path: repo.Path}, branch), nil
		}
	}
	return "", fmt.Errorf("%w: %s of project %s", external.ErrUnknownForge, forgeURL, project)
}

// Forges implements external.Materials: Options.Forges in their order, each
// with its forge-level Guide.
func (r *Registry) Forges(ctx context.Context) ([]external.Forge, error) {
	if err := needTenant(ctx); err != nil {
		return nil, err
	}
	list := make([]external.Forge, 0, len(r.o.Forges))
	for _, f := range r.o.Forges {
		list = append(list, external.Forge{URL: f.URL(), CLI: f.CLI(), Guide: f.Guide(nil)})
	}
	return list, nil
}
