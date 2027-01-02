package queries_test

import (
	"errors"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
)

var _ flow.Queries = (*queries.Queries)(nil)

// TestQueriesImplementContract calls each method of flow.Queries once
// through the interface on an empty store; the ones that read flow's tables
// return nothing, and the others reach State.
func TestQueriesImplementContract(t *testing.T) {
	r := open(t)
	var q flow.Queries = r.q
	ctx := r.ctx
	if _, err := q.Requirements(ctx, nil, flow.RequirementQuery{Limit: 1}); err != nil {
		t.Errorf("Requirements: %v", err)
	}
	if _, err := q.Reports(ctx, nil, flow.ReportQuery{Limit: 1}); err != nil {
		t.Errorf("Reports: %v", err)
	}
	if _, err := q.Grants(ctx, nil, flow.GrantQuery{Limit: 1}); err != nil {
		t.Errorf("Grants: %v", err)
	}
	if v, err := q.Instructions(ctx, nil, ""); err != nil || len(v) != 0 {
		t.Errorf("Instructions = %v, %v", v, err)
	}
	if v, err := q.TrainBlockers(ctx, nil, ""); err != nil || len(v) != 0 {
		t.Errorf("TrainBlockers = %v, %v", v, err)
	}
	if v, err := q.IneffectiveCancels(ctx, nil, ""); err != nil || len(v) != 0 {
		t.Errorf("IneffectiveCancels = %v, %v", v, err)
	}
	if v, err := q.Actions(ctx, nil, flow.ActionQuery{Limit: 1}); err != nil || len(v.Actions) != 0 {
		t.Errorf("Actions = %+v, %v", v, err)
	}
	if v, err := q.Stalls(ctx, nil, flow.StallQuery{ServiceLevel: true}); err != nil || len(v) != 0 {
		t.Errorf("Stalls = %v, %v", v, err)
	}
	if v, err := q.Positions(ctx, nil); err != nil || len(v.Projects) != 0 {
		t.Errorf("Positions = %+v, %v", v, err)
	}
	if v, err := q.Projects(ctx, nil, ""); err != nil || len(v) != 0 {
		t.Errorf("Projects = %v, %v", v, err)
	}
	if _, err := q.AssistantPolicy(ctx, nil, projectA); !errors.Is(err, flow.ErrUnknownProject) {
		t.Errorf("AssistantPolicy of an unregistered project: %v, want flow.ErrUnknownProject", err)
	}
	if _, err := q.Items(ctx, nil, flow.ItemQuery{}); err != nil {
		t.Errorf("Items: %v", err)
	}
	if _, err := q.Queues(ctx, nil, ""); err != nil {
		t.Errorf("Queues: %v", err)
	}
	if _, err := q.SessionWaits(ctx, nil, ""); err != nil {
		t.Errorf("SessionWaits: %v", err)
	}
	for _, m := range []string{"Items", "Queues", "SessionWaits"} {
		found := false
		for _, c := range r.state.got() {
			found = found || c.method == m
		}
		if !found {
			t.Errorf("State did not get %s", m)
		}
	}
}
