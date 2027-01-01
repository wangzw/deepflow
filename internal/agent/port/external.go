package port

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// External is agent's view of external.
type External interface {
	// ProjectDirs returns the project's directories; it returns
	// ErrUnknownProject when there is none.
	ProjectDirs(ctx context.Context, p ids.ProjectID) (ProjectDirs, error)

	// PlatformSection returns the brief section on reading the code hosting
	// platform. An empty p asks for the global assistant's section.
	PlatformSection(ctx context.Context, p ids.ProjectID) (string, error)
}

// ProjectDirs are a project's host directories.
type ProjectDirs struct {
	Root, Memory string
}
