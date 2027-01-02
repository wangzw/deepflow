package assembly

import (
	"context"
	"errors"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
)

type listingProjects struct {
	external.Projects
	list  []external.Project
	err   error
	tx    *gorm.DB
	sawTx bool
}

func (l *listingProjects) ListProjects(_ context.Context, tx *gorm.DB) ([]external.Project, error) {
	l.tx, l.sawTx = tx, true
	return l.list, l.err
}

func TestExternalProjects(t *testing.T) {
	a, b := ids.New[ids.ProjectID](), ids.New[ids.ProjectID]()
	low := &listingProjects{list: []external.Project{
		{ID: a, Name: "alpha", Root: "/srv/secret/alpha", MemoryDir: "/srv/secret/mem/alpha", DefaultBranch: "main"},
		{ID: b, Name: "beta", Root: "/srv/secret/beta", MemoryDir: "/srv/secret/mem/beta", Pending: true},
	}}
	tx := &gorm.DB{}
	got, err := newProjects(low).Projects(context.Background(), tx)
	if err != nil {
		t.Fatalf("Projects: %v", err)
	}
	want := []dashboard.Project{{ID: a, Name: "alpha"}, {ID: b, Name: "beta"}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Errorf("Projects = %+v, want %+v", got, want)
	}
	if !low.sawTx || low.tx != tx {
		t.Errorf("the transaction was not passed unchanged")
	}

	low.list = nil
	got, err = newProjects(low).Projects(context.Background(), nil)
	if err != nil || len(got) != 0 {
		t.Errorf("no projects: got %+v, %v", got, err)
	}
	if low.tx != nil {
		t.Errorf("a nil transaction was replaced")
	}
}

func TestExternalProjectsFailureHidden(t *testing.T) {
	cause := errors.New("pq: connection to 10.1.2.3 refused")
	low := &listingProjects{err: cause}
	_, err := newProjects(low).Projects(context.Background(), nil)
	if err == nil {
		t.Fatal("Projects: no error")
	}
	if strings.Contains(err.Error(), "10.1.2.3") || err.Error() != "dashboard: external: list projects" {
		t.Errorf("Error() = %q", err)
	}
	if !errors.Is(err, cause) {
		t.Errorf("%q does not reach its cause", err)
	}
}
