package store

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// TestActionSequences checks that an object never bumped has no sequence,
// that each bump adds one and returns the count, that counts are kept per
// project and object, that another tenant sees none of them and keeps its
// own, that pruning the actions leaves them, and that a bump of an object
// without Kind is refused with nothing written.
func TestActionSequences(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	bump := func(ctx context.Context, project ids.ProjectID, o Object) (int, error) {
		return inTx(ctx, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
			return s.BumpActionSequence(ctx, tx, project, o)
		})
	}
	keyOf := func(q ActionSequence) string {
		return fmt.Sprintf("%s/%s/%s=%d", q.Project, q.Object.Kind, q.Object.ID, q.Count)
	}
	unitA, unitB, whole := unitObject("unit-a"), unitObject("unit-b"), Object{Kind: "project"}

	if got, err := s.ActionSequences(tn.first, nil, SequenceFilter{}); err != nil || got != nil {
		t.Fatalf("sequences before any bump: %v, %v; want none", got, err)
	}
	for _, c := range []struct {
		project ids.ProjectID
		object  Object
		want    int
	}{
		{projectA, unitA, 1}, {projectA, unitA, 2}, {projectB, unitA, 1}, {projectA, unitB, 1}, {projectA, unitA, 3}, {projectA, whole, 1},
	} {
		if n, err := bump(tn.first, c.project, c.object); err != nil || n != c.want {
			t.Errorf("BumpActionSequence(%s, %v) = %d, %v; want %d", c.project, c.object, n, err, c.want)
		}
	}
	all := []string{"project-a/project/=1", "project-a/unit/unit-a=3", "project-a/unit/unit-b=1", "project-b/unit/unit-a=1"}
	cases := []filterCase[SequenceFilter]{
		{"every sequence", SequenceFilter{}, all},
		{"one project", SequenceFilter{Projects: []ids.ProjectID{projectB}}, []string{"project-b/unit/unit-a=1"}},
		{"one object", SequenceFilter{Objects: []Object{unitA}}, []string{"project-a/unit/unit-a=3", "project-b/unit/unit-a=1"}},
		{"project and object", SequenceFilter{Projects: []ids.ProjectID{projectA}, Objects: []Object{unitB}}, []string{"project-a/unit/unit-b=1"}},
		{"no object", SequenceFilter{Objects: []Object{}}, []string{}},
		{"an object never bumped", SequenceFilter{Objects: []Object{unitObject("unit-c")}}, []string{}},
	}
	checkFilters(t, tn.first, s.ActionSequences, keyOf, cases)

	checkFilters(t, tn.second, s.ActionSequences, keyOf, []filterCase[SequenceFilter]{{"another tenant", SequenceFilter{}, []string{}}})
	if n, err := bump(tn.second, projectA, unitA); err != nil || n != 1 {
		t.Errorf("BumpActionSequence in another tenant = %d, %v; want 1", n, err)
	}

	seed(t, tn.db.WithContext(tn.first),
		finishedActionRow("act-b", projectA, 1, ptr(at(1))), finishedActionRow("act-a", projectA, 2, ptr(at(2))))
	pruned, err := inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (int, error) {
		return s.PruneActions(ctx, tx, projectA, at(5))
	})
	if err != nil || pruned != 1 {
		t.Errorf("PruneActions: %d, %v; want 1", pruned, err)
	}

	if _, err := bump(tn.first, projectA, Object{ID: "unit-a"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("BumpActionSequence of an object without Kind: %v, want ErrInvalid", err)
	}
	checkFilters(t, tn.first, s.ActionSequences, keyOf, []filterCase[SequenceFilter]{{"after pruning and a refused bump", SequenceFilter{}, all}})
}
