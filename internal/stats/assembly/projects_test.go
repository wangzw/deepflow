package assembly

import (
	"context"
	"errors"
	"testing"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

// seen is what a lower call received from the adapter.
type seen struct {
	method string
	tx     *gorm.DB
	tenant tenant.ID
	hasT   bool
}

type callLog struct{ calls []seen }

func (l *callLog) note(ctx context.Context, method string, tx *gorm.DB) {
	t, ok := tenant.FromContext(ctx)
	l.calls = append(l.calls, seen{method: method, tx: tx, tenant: t, hasT: ok})
}

func (l *callLog) requireAll(t *testing.T, tx *gorm.DB, want tenant.ID) {
	t.Helper()
	if len(l.calls) == 0 {
		t.Fatal("no lower call was made")
	}
	for _, c := range l.calls {
		if c.tx != tx || !c.hasT || c.tenant != want {
			t.Errorf("%s got tx %p tenant %q (present %v), want tx %p tenant %q", c.method, c.tx, c.tenant, c.hasT, tx, want)
		}
	}
}

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), tenant.ID("t1"))
}

type projectsStub struct {
	external.Projects
	callLog
	byID map[ids.ProjectID]external.Project
	list []external.Project
	err  error
}

func (s *projectsStub) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error) {
	s.note(ctx, "Project", tx)
	if s.err != nil {
		return external.Project{}, s.err
	}
	p, ok := s.byID[id]
	if !ok {
		return external.Project{}, external.ErrProjectNotFound
	}
	return p, nil
}

func (s *projectsStub) ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	s.note(ctx, "ListProjects", tx)
	return s.list, s.err
}

func TestProjectsAdapter(t *testing.T) {
	t.Parallel()
	ctx := tenantCtx(t)
	tx := &gorm.DB{}
	stub := &projectsStub{
		byID: map[ids.ProjectID]external.Project{
			"p1": {ID: "p1", Name: "one", Root: "/r", DefaultBranch: "main"},
			"p2": {ID: "p2", Name: "two", Pending: true},
		},
		list: []external.Project{{ID: "p1", Name: "one"}, {ID: "p3", Name: "three"}},
	}
	a := newProjects(stub)

	got, err := a.Project(ctx, tx, "p1")
	if err != nil || got != (tally.ProjectFact{ID: "p1", Name: "one"}) {
		t.Fatalf("Project(p1) = %+v, %v", got, err)
	}
	if _, err = a.Project(ctx, tx, "p2"); !errors.Is(err, port.ErrNotFound) {
		t.Errorf("pending project: err = %v, want port.ErrNotFound", err)
	}
	if _, err = a.Project(ctx, tx, "nope"); !errors.Is(err, port.ErrNotFound) {
		t.Errorf("unknown project: err = %v, want port.ErrNotFound", err)
	}

	list, err := a.Projects(ctx, tx)
	want := []tally.ProjectFact{{ID: "p1", Name: "one"}, {ID: "p3", Name: "three"}}
	if err != nil || len(list) != 2 || list[0] != want[0] || list[1] != want[1] {
		t.Fatalf("Projects = %+v, %v", list, err)
	}
	stub.requireAll(t, tx, "t1")

	boom := errors.New("disk")
	stub.err = boom
	if _, err := a.Project(ctx, tx, "p1"); !errors.Is(err, boom) || errors.Is(err, port.ErrNotFound) {
		t.Errorf("read failure: err = %v, want boom and not ErrNotFound", err)
	}
	if _, err := a.Projects(ctx, tx); !errors.Is(err, boom) {
		t.Errorf("list failure: err = %v, want boom", err)
	}

	var nilTx *gorm.DB
	stub.err = nil
	stub.calls = nil
	if _, err := a.Projects(ctx, nilTx); err != nil {
		t.Fatal(err)
	}
	stub.requireAll(t, nilTx, "t1")
}
