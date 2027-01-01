package writes

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Projects looks up registered projects and their remotes. external's project
// store satisfies it, and so does externaltest.Fake.
type Projects interface {
	// Project returns the project with the given id as
	// external.Projects.Project does: a pending first registration has
	// Pending set, an unknown id gives external.ErrProjectNotFound.
	Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error)
	// RemoteURL returns the registered remote of the project as
	// external.Materials.RemoteURL does.
	RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error)
}

// Options are the dependencies of a Service. Every field is required.
type Options struct {
	// Store holds the write records, the issue rows and the target branches.
	Store Store
	// Projects looks projects up.
	Projects Projects
	// Forges are the supported forges; a project's forge is the first whose
	// Recognize accepts the project's remote.
	Forges []forge.Forge
	// Gate is the request gate the forges admit their requests through.
	Gate forge.Gate
	// Clock gives the time an intent is committed.
	Clock clock.Clock
}

// Service performs the forge writes of flow and train at most once per
// idempotency key and reads the forge on the spot for train. It is safe for
// concurrent use.
type Service struct {
	store    Store
	projects Projects
	forges   []forge.Forge
	gate     forge.Gate
	clock    clock.Clock
	locks    keyLocks
}

// New returns a Service over o. It returns an error naming every missing
// dependency.
func New(o Options) (*Service, error) {
	var missing []string
	if o.Store == nil {
		missing = append(missing, "Store")
	}
	if o.Projects == nil {
		missing = append(missing, "Projects")
	}
	if len(o.Forges) == 0 {
		missing = append(missing, "Forges")
	}
	for i, f := range o.Forges {
		if f == nil {
			missing = append(missing, fmt.Sprintf("Forges[%d]", i))
		}
	}
	if o.Gate == nil {
		missing = append(missing, "Gate")
	}
	if o.Clock == nil {
		missing = append(missing, "Clock")
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("writes: missing %s", strings.Join(missing, ", "))
	}
	return &Service{
		store:    o.Store,
		projects: o.Projects,
		forges:   append([]forge.Forge(nil), o.Forges...),
		gate:     o.Gate,
		clock:    o.Clock,
	}, nil
}

var errNoTenant = errors.New("writes: context carries no tenant")

// target is the forge and the repository of a project.
type target struct {
	forge forge.Forge
	repo  forge.Repo
}

// resolve returns the forge and the repository of a confirmed project. An
// unknown project and a first registration not yet confirmed give
// external.ErrProjectNotFound.
func (s *Service) resolve(ctx context.Context, project ids.ProjectID) (target, error) {
	p, err := s.projects.Project(ctx, nil, project)
	if err != nil {
		return target{}, err
	}
	if p.Pending {
		return target{}, fmt.Errorf("%w: %s is not confirmed", external.ErrProjectNotFound, project)
	}
	remote, err := s.projects.RemoteURL(ctx, nil, project)
	if err != nil {
		return target{}, err
	}
	for _, f := range s.forges {
		if repo, ok := f.Recognize(remote); ok {
			return target{forge: f, repo: repo}, nil
		}
	}
	return target{}, fmt.Errorf("writes: no supported forge recognizes the remote of project %s", project)
}
