package dashboard

import (
	"cmp"
	"context"
	"slices"

	"gorm.io/gorm"
)

type projectsReader struct {
	db       *gorm.DB
	projects ProjectsPort
}

// newProjectsReader returns the reader of the projects block. The block holds
// every project the port returns, whatever project the request names. db is
// the handle a read opens its transaction on when it gets none.
func newProjectsReader(db *gorm.DB, projects ProjectsPort) (BlockReader, error) {
	var problems []string
	if db == nil {
		problems = append(problems, "nil db")
	}
	if projects == nil {
		problems = append(problems, "nil projects")
	}
	if err := joinProblems("dashboard: projects reader", problems); err != nil {
		return nil, err
	}
	return &projectsReader{db: db, projects: projects}, nil
}

func (*projectsReader) Name() BlockName { return BlockProjects }

// Read lists the projects ordered by name, then id.
func (r *projectsReader) Read(ctx context.Context, tx *gorm.DB, _ ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	var got []Project
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		var err error
		got, err = r.projects.Projects(ctx, tx)
		return err
	})
	if err != nil {
		return nil, blockError(BlockProjects, err)
	}
	out := ProjectsBlock{Projects: append([]Project{}, got...)}
	slices.SortFunc(out.Projects, func(a, b Project) int {
		return cmp.Or(cmp.Compare(a.Name, b.Name), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}
