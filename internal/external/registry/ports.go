package registry

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Store keeps the projects and their pending registrations.
//
// Every method's ctx carries the tenant, and the store sees only that
// tenant's records. Write methods commit in a transaction of their own. Query
// methods take the caller's transaction tx, or nil, in which case they open a
// read-only one. Implementations are safe for concurrent use.
type Store interface {
	// SavePending stores a pending registration under p.ID with p.Name,
	// p.Root, p.MemoryDir, p.DefaultBranch, the remote, the forge and the
	// repository, marked as a first registration when isNew. It replaces any
	// pending registration of the same repository (forgeURL, repo.ID) and any
	// under p.ID.
	SavePending(ctx context.Context, p external.Project, remoteURL, forgeURL string, repo forge.RepoInfo, isNew bool, at time.Time) error

	// ProjectByRepo returns the confirmed project of the repository, or
	// external.ErrProjectNotFound.
	ProjectByRepo(ctx context.Context, forgeURL, repoID string) (external.Project, error)

	// Confirm makes the pending registration of project the project and
	// deletes it: a first registration becomes a project confirmed at at,
	// taking over the interval set on it; an update changes the project's
	// name, remote and default branch. It returns true when something
	// changed, and ProjectsChanged then grows after the commit; false when
	// nothing is pending but the project exists; external.ErrProjectNotFound
	// when neither.
	Confirm(ctx context.Context, project ids.ProjectID, at time.Time) (bool, error)

	// DeletePending drops the pending registration of project and leaves a
	// confirmed project as it was. Nothing pending returns nil.
	DeletePending(ctx context.Context, project ids.ProjectID) error

	// SetInterval sets the observation interval of the confirmed project, or
	// else of the pending first registration under the id, which Confirm
	// carries into the new project; a pending update does not take it.
	// Neither gives external.ErrProjectNotFound. The caller validates
	// interval.
	SetInterval(ctx context.Context, project ids.ProjectID, interval time.Duration) error

	// Project returns the confirmed project with the id, or the pending first
	// registration under it with Pending true; a pending update is not
	// visible. Neither gives external.ErrProjectNotFound.
	Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error)

	// ProjectByName returns the confirmed project with the name, the later
	// confirmed of two, or external.ErrProjectNotFound.
	ProjectByName(ctx context.Context, tx *gorm.DB, name string) (external.Project, error)

	// ListProjects returns the confirmed projects ordered by name.
	ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error)

	// ListWithPending returns every confirmed project and every pending first
	// registration (Pending true), in any order; pending updates are not
	// listed.
	ListWithPending(ctx context.Context, tx *gorm.DB) ([]external.Project, error)

	// RemoteURL returns the remote of the pending first registration with the
	// id, else that of the confirmed project, else
	// external.ErrProjectNotFound.
	RemoteURL(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (string, error)

	// ProjectRepo returns the forge URL and the repository of the confirmed
	// project or pending first registration with the id, else
	// external.ErrProjectNotFound.
	ProjectRepo(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (string, forge.RepoInfo, error)

	// ProjectsChanged is the sequence Confirm grows.
	ProjectsChanged() changeseq.Waiter
}

// Tokens obtains the forge token from the host command.
type Tokens interface {
	// Refresh runs the host token command of the forge and returns the
	// token; a failure wraps external.ErrTokenInvalid.
	Refresh(ctx context.Context, forgeURL string) (string, error)
}

// Credentials keeps the forge token credential of the credential module.
type Credentials interface {
	// UpdateCredential brings the forge's token credential up to date with
	// the token held, obtaining one when none is held.
	UpdateCredential(ctx context.Context, forgeURL string) error
}
