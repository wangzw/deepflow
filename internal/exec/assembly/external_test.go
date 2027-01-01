package assembly

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

// leakyText is what a failing host command might say; none of it may reach
// exec's errors.
const leakyText = "gh auth token: open /home/alice/.config/gh/hosts.yml: permission denied"

func newExternalPort(t *testing.T) (externalPort, *externaltest.Fake, context.Context) {
	t.Helper()
	fake := externaltest.New()
	return externalPort{projects: fake, materials: fake}, fake, tenanttest.Enter(t, t.Context(), "tenant-one")
}

func wantOwnText(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s: no error", what)
	}
	if strings.Contains(err.Error(), "/home/alice") || strings.Contains(err.Error(), "permission denied") {
		t.Errorf("%s: error %q carries external's text", what, err)
	}
}

// TestExternalAdapter checks how exec's port to external reads projects and
// platforms and that external's failure text stays out of what it returns.
func TestExternalAdapter(t *testing.T) {
	t.Run("project", func(t *testing.T) {
		a, fake, ctx := newExternalPort(t)
		id := ids.New[ids.ProjectID]()
		fake.AddProject(external.Project{ID: id, Name: "acme/app", Root: "/srv/projects/app"}, "git@github.com:acme/app.git")
		got, err := a.Project(ctx, id)
		if err != nil {
			t.Fatalf("Project: %v", err)
		}
		if want := (port.Project{Root: "/srv/projects/app", Remote: "git@github.com:acme/app.git"}); got != want {
			t.Errorf("Project = %+v, want %+v", got, want)
		}
		for _, c := range fake.Calls() {
			if c.Tx != nil {
				t.Errorf("%s called with a transaction, want nil", c.Method)
			}
		}
	})

	t.Run("pending first registration", func(t *testing.T) {
		a, fake, ctx := newExternalPort(t)
		id := ids.New[ids.ProjectID]()
		reg := external.PendingRegistration{Project: id, Name: "acme/new", RemoteURL: "https://github.com/acme/new.git"}
		fake.SetRegistration("/srv/projects/new", reg, nil)
		if _, err := fake.Register(ctx, "/srv/projects/new"); err != nil {
			t.Fatalf("Register: %v", err)
		}
		got, err := a.Project(ctx, id)
		if want := (port.Project{Root: "/srv/projects/new", Remote: reg.RemoteURL}); err != nil || got != want {
			t.Errorf("Project = %+v, %v; want %+v", got, err, want)
		}
	})

	t.Run("project not found", func(t *testing.T) {
		a, _, ctx := newExternalPort(t)
		if _, err := a.Project(ctx, ids.New[ids.ProjectID]()); !errors.Is(err, exec.ErrNoSuchProject) {
			t.Errorf("Project of an unknown id: %v, want ErrNoSuchProject", err)
		}
	})

	t.Run("project failure text kept out", func(t *testing.T) {
		for _, m := range []externaltest.Method{externaltest.MethodProject, externaltest.MethodRemoteURL} {
			a, fake, ctx := newExternalPort(t)
			id := ids.New[ids.ProjectID]()
			fake.AddProject(external.Project{ID: id, Root: "/srv/projects/app"}, "https://github.com/acme/app.git")
			fake.FailNext(m, errors.New(leakyText))
			_, err := a.Project(ctx, id)
			wantOwnText(t, string(m), err)
			if errors.Is(err, exec.ErrNoSuchProject) {
				t.Errorf("%s: %v matches ErrNoSuchProject", m, err)
			}
		}
	})

	t.Run("platforms", func(t *testing.T) {
		a, fake, ctx := newExternalPort(t)
		fake.SetForges([]external.Forge{
			{URL: "https://github.com", CLI: external.ForgeCLI{Name: "gh", TokenEnv: "GH_TOKEN"}},
			{URL: "https://gitlab.example.com", CLI: external.ForgeCLI{Name: "glab", TokenEnv: "GITLAB_TOKEN"}},
		})
		fake.SetForgeCredential("https://github.com", "cred-github", nil)
		fake.SetForgeCredential("https://gitlab.example.com", "", &external.TokenError{Failure: external.TokenUnobtainable, Text: leakyText})
		got, err := a.Platforms(ctx)
		if err != nil {
			t.Fatalf("Platforms: %v", err)
		}
		want := []port.Platform{
			{Address: "https://github.com", Credential: "cred-github", CLI: "gh", TokenEnv: "GH_TOKEN"},
			{Address: "https://gitlab.example.com", Unavailable: string(external.TokenUnobtainable), CLI: "glab", TokenEnv: "GITLAB_TOKEN"},
		}
		if !slices.Equal(got, want) {
			t.Errorf("Platforms = %+v, want %+v", got, want)
		}
	})

	t.Run("platform failure text kept out", func(t *testing.T) {
		a, fake, ctx := newExternalPort(t)
		fake.SetForges([]external.Forge{{URL: "https://github.com", CLI: external.ForgeCLI{Name: "gh", TokenEnv: "GH_TOKEN"}}})
		fake.SetForgeCredential("https://github.com", "", errors.New(leakyText))
		_, err := a.Platforms(ctx)
		wantOwnText(t, "ForgeTokenCredential", err)

		fake.FailNext(externaltest.MethodForges, errors.New(leakyText))
		_, err = a.Platforms(ctx)
		wantOwnText(t, "Forges", err)

		fake.FailNext(externaltest.MethodForges, context.Canceled)
		if _, err = a.Platforms(ctx); !errors.Is(err, context.Canceled) {
			t.Errorf("Forges cancelled: %v, want context.Canceled", err)
		}
	})
}
