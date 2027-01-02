package flowtest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
)

// SetRequirements sets what Requirements selects from, in submission order.
func (f *Fake) SetRequirements(v []flow.RequirementView) { set(f, &f.requirements, slices.Clone(v)) }

// SetReports sets what Reports selects from; a report belongs to the project
// that received it and to the one that sent it.
func (f *Fake) SetReports(v []flow.ReportView) { set(f, &f.reports, slices.Clone(v)) }

// SetGrants sets what Grants selects from.
func (f *Fake) SetGrants(v []flow.GrantView) { set(f, &f.grants, slices.Clone(v)) }

// SetInstructions sets what Instructions selects from.
func (f *Fake) SetInstructions(v []flow.InstructionView) { set(f, &f.instructions, slices.Clone(v)) }

// SetTrainBlockers sets what TrainBlockers selects from.
func (f *Fake) SetTrainBlockers(v []flow.TrainBlocker) { set(f, &f.blockers, slices.Clone(v)) }

// SetIneffectiveCancels sets what IneffectiveCancels selects from.
func (f *Fake) SetIneffectiveCancels(v []flow.IneffectiveCancel) { set(f, &f.cancels, slices.Clone(v)) }

// selectIn returns copies of the elements of all that keep selects.
func selectIn[T any](all []T, keep func(T) bool) []T {
	var out []T
	for _, v := range all {
		if keep(v) {
			out = append(out, v)
		}
	}
	return clone(out)
}

// listPage returns the page of selected that cursor and limit give, and the
// cursor of the next page. A cursor is the list's name and the offset of the
// page's first element; any other text, or one of another list, is
// flow.ErrInvalidRequest.
func listPage[T any](list string, selected []T, cursor string, limit int) ([]T, string, error) {
	start := 0
	if cursor != "" {
		name, offset, _ := strings.Cut(cursor, ":")
		n, err := strconv.Atoi(offset)
		if name != list || err != nil || n < 1 || n > len(selected) {
			return nil, "", fmt.Errorf("%w: cursor: not given out for the %s", flow.ErrInvalidRequest, list)
		}
		start = n
	}
	end := min(start+limit, len(selected))
	next := ""
	if end < len(selected) {
		next = list + ":" + strconv.Itoa(end)
	}
	return selected[start:end], next, nil
}

// Requirements returns a page of the requirements set that q selects.
func (f *Fake) Requirements(_ context.Context, tx *gorm.DB, q flow.RequirementQuery) (flow.RequirementPage, error) {
	if err := f.begin(Call{Method: "Requirements", TxNil: tx == nil, Project: q.Project, Limit: q.Limit}); err != nil {
		return flow.RequirementPage{}, err
	}
	if err := q.Validate(); err != nil {
		return flow.RequirementPage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	selected := selectIn(f.requirements, func(v flow.RequirementView) bool { return inProject(q.Project, v.Project) })
	out, next, err := listPage("requirements", selected, q.Cursor, q.Limit)
	return flow.RequirementPage{Requirements: out, Next: next}, err
}

// Reports returns a page of the reports set that q's project received or
// sent.
func (f *Fake) Reports(_ context.Context, tx *gorm.DB, q flow.ReportQuery) (flow.ReportPage, error) {
	if err := f.begin(Call{Method: "Reports", TxNil: tx == nil, Project: q.Project, Limit: q.Limit}); err != nil {
		return flow.ReportPage{}, err
	}
	if err := q.Validate(); err != nil {
		return flow.ReportPage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	selected := selectIn(f.reports, func(v flow.ReportView) bool {
		return inProject(q.Project, v.Project) || inProject(q.Project, v.From)
	})
	out, next, err := listPage("reports", selected, q.Cursor, q.Limit)
	return flow.ReportPage{Reports: out, Next: next}, err
}

// Grants returns a page of the grants set that q selects.
func (f *Fake) Grants(_ context.Context, tx *gorm.DB, q flow.GrantQuery) (flow.GrantPage, error) {
	if err := f.begin(Call{Method: "Grants", TxNil: tx == nil, Project: q.Project, Limit: q.Limit}); err != nil {
		return flow.GrantPage{}, err
	}
	if err := q.Validate(); err != nil {
		return flow.GrantPage{}, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	selected := selectIn(f.grants, func(v flow.GrantView) bool { return inProject(q.Project, v.Project) })
	out, next, err := listPage("grants", selected, q.Cursor, q.Limit)
	return flow.GrantPage{Grants: out, Next: next}, err
}

// records runs a record query of method that takes a project: it records the
// call, checks the project and returns the elements of all in it.
func records[T any](f *Fake, method string, tx *gorm.DB, project ids.ProjectID, all *[]T, of func(T) ids.ProjectID) ([]T, error) {
	if err := f.begin(Call{Method: method, TxNil: tx == nil, Project: project}); err != nil {
		return nil, err
	}
	if err := checkProject(project); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	return selectIn(*all, func(v T) bool { return inProject(project, of(v)) }), nil
}

// Instructions returns the instructions set for project, or for every project.
func (f *Fake) Instructions(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.InstructionView, error) {
	return records(f, "Instructions", tx, project, &f.instructions, func(v flow.InstructionView) ids.ProjectID { return v.Project })
}

// TrainBlockers returns the train blockers set for project, or for every
// project.
func (f *Fake) TrainBlockers(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.TrainBlocker, error) {
	return records(f, "TrainBlockers", tx, project, &f.blockers, func(v flow.TrainBlocker) ids.ProjectID { return v.Project })
}

// IneffectiveCancels returns the ineffective cancels set for project, or for
// every project.
func (f *Fake) IneffectiveCancels(_ context.Context, tx *gorm.DB, project ids.ProjectID) ([]flow.IneffectiveCancel, error) {
	return records(f, "IneffectiveCancels", tx, project, &f.cancels, func(v flow.IneffectiveCancel) ids.ProjectID { return v.Project })
}
