package assembly

import (
	"context"
	"errors"
	"strings"

	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

type externalAdapter struct {
	projects  external.Projects
	materials external.Materials
}

var _ port.External = (*externalAdapter)(nil)

func (a *externalAdapter) ProjectDirs(ctx context.Context, p ids.ProjectID) (port.ProjectDirs, error) {
	pr, err := a.projects.Project(ctx, nil, p)
	switch {
	case errors.Is(err, external.ErrProjectNotFound):
		return port.ProjectDirs{}, port.ErrUnknownProject
	case err != nil:
		return port.ProjectDirs{}, classed("read project: external failed", err)
	case pr.Pending:
		return port.ProjectDirs{}, port.ErrUnknownProject
	}
	return port.ProjectDirs{Root: pr.Root, Memory: pr.MemoryDir}, nil
}

func (a *externalAdapter) PlatformSection(ctx context.Context, p ids.ProjectID) (string, error) {
	if p != "" {
		guide, err := a.materials.ForgeGuide(ctx, nil, p)
		switch {
		case errors.Is(err, external.ErrProjectNotFound):
			return "", port.ErrUnknownProject
		case err != nil:
			return "", classed("read forge guide: external failed", err)
		}
		return guide, nil
	}
	forges, err := a.materials.Forges(ctx)
	if err != nil {
		return "", classed("list forges: external failed", err)
	}
	guides := make([]string, len(forges))
	for i, f := range forges {
		guides[i] = f.Guide
	}
	return strings.Join(guides, "\n\n"), nil
}
