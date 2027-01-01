package assembly

import (
	"context"
	"errors"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

// TestExternalAdapter checks project directories, pending and unknown
// projects, and the platform section of a project and of no project.
func TestExternalAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "tenant-a")
	f := externaltest.New()
	project, pending, unknown := ids.New[ids.ProjectID](), ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	f.AddProject(external.Project{ID: project, Root: "/srv/p", MemoryDir: "/srv/memory/p"}, "https://github.com/o/p")
	f.AddProject(external.Project{ID: pending, Root: "/srv/q", MemoryDir: "/srv/memory/q", Pending: true}, "https://github.com/o/q")
	f.SetGuide(project, "Read GitHub with gh.")
	f.SetForges([]external.Forge{{URL: "https://github.com", Guide: "GitHub guide."}, {URL: "https://gitlab.com", Guide: "GitLab guide."}})
	a := &externalAdapter{projects: f, materials: f}

	if got, err := a.ProjectDirs(ctx, project); err != nil || got != (port.ProjectDirs{Root: "/srv/p", Memory: "/srv/memory/p"}) {
		t.Errorf("ProjectDirs = %+v, %v", got, err)
	}
	for _, id := range []ids.ProjectID{pending, unknown} {
		if _, err := a.ProjectDirs(ctx, id); !errors.Is(err, port.ErrUnknownProject) {
			t.Errorf("ProjectDirs of a pending or unknown project: error = %v", err)
		}
	}
	for p, want := range map[ids.ProjectID]string{project: "Read GitHub with gh.", "": "GitHub guide.\n\nGitLab guide."} {
		if got, err := a.PlatformSection(ctx, p); err != nil || got != want {
			t.Errorf("PlatformSection(%q) = %q, %v; want %q", p, got, err, want)
		}
	}
	if _, err := a.PlatformSection(ctx, unknown); !errors.Is(err, port.ErrUnknownProject) {
		t.Errorf("PlatformSection of an unknown project: error = %v", err)
	}
	for _, c := range f.Calls() {
		if c.Tx != nil {
			t.Errorf("%s got tx %p, want nil", c.Method, c.Tx)
		}
	}
}
