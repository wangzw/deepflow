package store

import (
	"errors"
	"fmt"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestRunRecords checks that PutRunRecord keeps one record per project,
// object and role, replacing it whole, that RunRecords narrows by project,
// object, role and a current run, that another tenant sees none of them, and
// that a record without an object kind or a role is refused with nothing
// written.
func TestRunRecords(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	keyOf := func(r RunRecord) string {
		return fmt.Sprintf("%s/%s/%s/%s=%s,%s@%d", r.Project, r.Object.Kind, r.Object.ID, r.Role, r.Run, r.Processed, r.RecordedAt.Unix())
	}
	unitA, taskA := unitObject("unit-a"), Object{Kind: "task", ID: "task-a"}
	if got, err := s.RunRecords(tn.first, nil, RunRecordFilter{}); err != nil || got != nil {
		t.Fatalf("records before any put: %v, %v; want none", got, err)
	}
	for _, r := range []RunRecord{
		{Project: projectA, Object: unitA, Role: "engineer", Run: "run-1", RecordedAt: at(1)},
		{Project: projectA, Object: unitA, Role: "reviewer", Processed: "run-2", RecordedAt: at(2)},
		{Project: projectA, Object: taskA, Role: "architect", Run: "run-3", RecordedAt: at(3)},
		{Project: projectB, Object: unitA, Role: "engineer", Run: "run-4", RecordedAt: at(4)},
		{Project: projectA, Object: unitA, Role: "engineer", Processed: "run-1", RecordedAt: at(5)},
	} {
		if err := putIn(tn.first, s, s.PutRunRecord, r); err != nil {
			t.Fatalf("PutRunRecord %s: %v", keyOf(r), err)
		}
	}
	engineerA := fmt.Sprintf("project-a/unit/unit-a/engineer=,run-1@%d", at(5).Unix())
	reviewerA := fmt.Sprintf("project-a/unit/unit-a/reviewer=,run-2@%d", at(2).Unix())
	architectA := fmt.Sprintf("project-a/task/task-a/architect=run-3,@%d", at(3).Unix())
	engineerB := fmt.Sprintf("project-b/unit/unit-a/engineer=run-4,@%d", at(4).Unix())
	all := []string{architectA, engineerA, reviewerA, engineerB}
	checkFilters(t, tn.first, s.RunRecords, keyOf, []filterCase[RunRecordFilter]{
		{"every record", RunRecordFilter{}, all},
		{"one project", RunRecordFilter{Projects: []ids.ProjectID{projectB}}, []string{engineerB}},
		{"one object", RunRecordFilter{Projects: []ids.ProjectID{projectA}, Objects: []Object{unitA}}, []string{engineerA, reviewerA}},
		{"one role", RunRecordFilter{Roles: []string{"engineer"}}, []string{engineerA, engineerB}},
		{"current runs", RunRecordFilter{Current: true}, []string{architectA, engineerB}},
		{"current engineer runs of a project", RunRecordFilter{Projects: []ids.ProjectID{projectA}, Roles: []string{"engineer"}, Current: true}, []string{}},
		{"no object", RunRecordFilter{Objects: []Object{}}, []string{}},
	})
	checkFilters(t, tn.second, s.RunRecords, keyOf, []filterCase[RunRecordFilter]{{"another tenant", RunRecordFilter{}, []string{}}})

	for _, r := range []RunRecord{
		{Project: projectA, Object: Object{ID: "unit-a"}, Role: "engineer", Run: "run-5", RecordedAt: at(6)},
		{Project: projectA, Object: unitA, Run: "run-5", RecordedAt: at(6)},
	} {
		if err := putIn(tn.first, s, s.PutRunRecord, r); !errors.Is(err, ErrInvalid) {
			t.Errorf("PutRunRecord %+v: %v, want ErrInvalid", r, err)
		}
	}
	checkFilters(t, tn.first, s.RunRecords, keyOf, []filterCase[RunRecordFilter]{{"after the refused puts", RunRecordFilter{}, all}})
}
