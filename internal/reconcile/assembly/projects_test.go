package assembly

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

const projC = ids.ProjectID("0000000c-0000-4000-8000-000000000000")

// externalRig is a project lister and an external source over one
// externaltest.Fake, called with a tenant's ctx and a non-nil tx.
type externalRig struct {
	t      *testing.T
	ctx    context.Context
	tx     *gorm.DB
	ext    *externaltest.Fake
	lister *projectLister
	src    *externalSource
}

func newExternalRig(t *testing.T) *externalRig {
	t.Helper()
	ext := externaltest.New()
	r := &externalRig{t: t, ctx: tenanttest.Enter(t, context.Background(), "tenant-a"), tx: &gorm.DB{}, ext: ext}
	r.lister = newProjectLister(ext)
	r.src = newExternalSource(r.lister, ext)
	return r
}

// confirm adds the confirmed project id named name.
func (r *externalRig) confirm(id ids.ProjectID, name string) {
	r.ext.AddProject(external.Project{ID: id, Name: name, Root: "/srv/" + name, DefaultBranch: "main"}, "https://forge.example/"+name+".git")
}

// pend leaves a first registration of id named name pending.
func (r *externalRig) pend(id ids.ProjectID, name string) {
	r.t.Helper()
	r.ext.SetRegistration("/srv/"+name, external.PendingRegistration{Project: id, Name: name, New: true}, nil)
	if _, err := r.ext.Register(r.ctx, "/srv/"+name); err != nil {
		r.t.Fatalf("Register: %v", err)
	}
}

// TestProjectLister checks that the lister gives the confirmed projects in
// the order external lists them, leaves out a first registration not yet
// confirmed, reads once in the caller's tx and returns external's error
// unchanged.
func TestProjectLister(t *testing.T) {
	r := newExternalRig(t)
	r.confirm(projA, "beta")
	r.confirm(projB, "alpha")
	r.pend(projC, "gamma")

	got, err := r.lister.list(r.ctx, r.tx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if want := []ids.ProjectID{projB, projA}; !reflect.DeepEqual(got, want) {
		t.Errorf("list = %q, want %q", got, want)
	}
	var lists int
	for _, c := range r.ext.Calls() {
		if c.Method != externaltest.MethodListProjects {
			continue
		}
		lists++
		if c.Tx != r.tx {
			t.Errorf("ListProjects ran in tx %p, want the caller's %p", c.Tx, r.tx)
		}
	}
	if lists != 1 {
		t.Errorf("%d ListProjects calls, want 1", lists)
	}

	boom := errors.New("external failed")
	r.ext.FailNext(externaltest.MethodListProjects, boom)
	if _, err := r.lister.list(r.ctx, r.tx); !errors.Is(err, boom) {
		t.Errorf("list: %v, want %v", err, boom)
	}
}
