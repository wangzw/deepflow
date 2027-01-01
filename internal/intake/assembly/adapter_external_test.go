package assembly

import (
	"context"
	"errors"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

// TestRegisteredProjectsAdapter checks that only a confirmed project counts
// as registered, that the caller's transaction reaches external, and that a
// failure keeps external's text out of the error.
func TestRegisteredProjectsAdapter(t *testing.T) {
	ctx := tenanttest.Enter(t, context.Background(), "t_alpha")
	f := externaltest.New()
	confirmed, pending := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	f.AddProject(external.Project{ID: confirmed, Name: "a"}, "")
	f.SetRegistration("/repos/b", external.PendingRegistration{Project: pending, Name: "b", New: true}, nil)
	if _, err := f.Register(ctx, "/repos/b"); err != nil {
		t.Fatal(err)
	}
	a := newRegisteredProjects(f)
	tx := &gorm.DB{}

	for _, tc := range []struct {
		name    string
		project ids.ProjectID
		want    bool
	}{
		{"confirmed", confirmed, true},
		{"pending", pending, false},
		{"unknown", ids.New[ids.ProjectID](), false},
	} {
		if got, err := a.ProjectRegistered(ctx, tx, tc.project); got != tc.want || err != nil {
			t.Errorf("%s: ProjectRegistered = %v, %v; want %v, nil", tc.name, got, err, tc.want)
		}
	}
	for _, c := range f.Calls() {
		if c.Method == externaltest.MethodProject && c.Tx != tx {
			t.Errorf("Project read in %p, want the caller's transaction %p", c.Tx, tx)
		}
	}

	cause := errors.New("sqlite: /var/lib/deepflow/state.db: disk I/O error")
	f.FailNext(externaltest.MethodProject, cause)
	got, err := a.ProjectRegistered(ctx, tx, confirmed)
	if got || !errors.Is(err, cause) || err.Error() != "intake: external: read project" {
		t.Errorf("failing ProjectRegistered = %v, %v; want false and a fixed text reaching the cause", got, err)
	}
}
