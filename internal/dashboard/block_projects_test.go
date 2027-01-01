package dashboard

import (
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestProjectsReaderListsAllSortedByName(t *testing.T) {
	db := sqlitetest.Open(t).DB()
	ctx := inTenant(t)
	port := &fakeLabelProjects{projects: []Project{
		{ID: "p3", Name: "Beta"}, {ID: "p2", Name: "Alpha"}, {ID: "p1", Name: "Alpha"}, {ID: "p4", Name: "Cedar"},
	}}
	r, err := newProjectsReader(db, port)
	if err != nil {
		t.Fatalf("newProjectsReader: %v", err)
	}
	want := []Project{{ID: "p1", Name: "Alpha"}, {ID: "p2", Name: "Alpha"}, {ID: "p3", Name: "Beta"}, {ID: "p4", Name: "Cedar"}}
	for _, project := range []string{"", "p3"} {
		v, rerr := r.Read(ctx, nil, ReadRequest{Project: ids.ProjectID(project)})
		if rerr != nil {
			t.Fatalf("Read(project %q): %v", project, rerr)
		}
		if got := v.(ProjectsBlock).Projects; !reflect.DeepEqual(got, want) {
			t.Errorf("Read(project %q) = %v, want %v", project, got, want)
		}
	}

	port.projects = nil
	v, err := r.Read(ctx, nil, ReadRequest{})
	if err != nil {
		t.Fatalf("Read with no project: %v", err)
	}
	if got := v.(ProjectsBlock).Projects; got == nil || len(got) != 0 {
		t.Errorf("no projects gives %#v, want an empty list", got)
	}

	boom := errors.New("boom")
	port.fail = boom
	if _, err := r.Read(ctx, nil, ReadRequest{}); !errors.Is(err, boom) || !strings.Contains(err.Error(), "projects") {
		t.Errorf("failed port: error %v, want one wrapping boom and naming the block", err)
	}

	checkReaderContract(t, BlockProjects, ReadRequest{Project: "p1"},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			p := &fakeLabelProjects{projects: []Project{{ID: "p2", Name: "Beta"}, {ID: "p3", Name: "Alpha"}, {ID: "p1", Name: "Alpha"}}}
			if reversed {
				p.projects = []Project{{ID: "p1", Name: "Alpha"}, {ID: "p3", Name: "Alpha"}, {ID: "p2", Name: "Beta"}}
			}
			r, err := newProjectsReader(db, p)
			if err != nil {
				t.Fatalf("newProjectsReader: %v", err)
			}
			return r, func() []*gorm.DB {
				var txs []*gorm.DB
				for _, c := range p.calls() {
					txs = append(txs, c.Tx)
				}
				return txs
			}
		})
}
