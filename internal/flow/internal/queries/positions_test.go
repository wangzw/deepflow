package queries_test

import (
	"context"
	"errors"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// TestPositions checks every project's position in every source, and the
// assistant position of the service level; the service level's other
// sources have no field.
func TestPositions(t *testing.T) {
	r := open(t)
	empty, err := r.q.Positions(r.ctx, nil)
	if err != nil || len(empty.Projects) != 0 || empty.Assistant != 0 {
		t.Fatalf("Positions of nothing = %+v, %v", empty, err)
	}
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, p := range []store.Position{
			{Project: projectA, Source: "ledger", Position: 12, UpdatedAt: at(1)},
			{Project: projectA, Source: "own", Position: 3, UpdatedAt: at(1)},
			{Project: projectB, Source: "train", Position: 7, UpdatedAt: at(1)},
			{Source: "agent", Position: 41, UpdatedAt: at(1)},
			{Source: "own", Position: 99, UpdatedAt: at(1)},
		} {
			if setErr := r.store.SetPosition(ctx, tx, p); setErr != nil {
				return setErr
			}
		}
		return nil
	})
	got, err := r.q.Positions(r.ctx, nil)
	if err != nil {
		t.Fatalf("Positions: %v", err)
	}
	want := map[ids.ProjectID]map[flow.InputSource]uint64{
		projectA: {flow.SourceLedger: 12, flow.SourceOwn: 3},
		projectB: {flow.SourceTrain: 7},
	}
	if got.Assistant != 41 || len(got.Projects) != len(want) {
		t.Fatalf("Positions = %+v, want the assistant at 41 and %v", got, want)
	}
	for p, sources := range want {
		for s, n := range sources {
			if got.Projects[p][s] != n {
				t.Errorf("position of %s in %s = %d, want %d", p, s, got.Projects[p][s], n)
			}
		}
		if len(got.Projects[p]) != len(sources) {
			t.Errorf("sources of %s = %v, want %v", p, got.Projects[p], sources)
		}
	}
}

// TestPositionsUnknownSource checks that a stored source flow does not know
// is an error, not a silently dropped position.
func TestPositionsUnknownSource(t *testing.T) {
	r := open(t)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		return r.store.SetPosition(ctx, tx, store.Position{Project: projectA, Source: "mystery", Position: 1, UpdatedAt: at(1)})
	})
	if _, err := r.q.Positions(r.ctx, nil); err == nil {
		t.Errorf("Positions with an unknown source: %v, want an error", err)
	}
}

// TestAssistantPolicy checks the policy decoded from the stored document, an
// empty project, a malformed one, and one that is not registered.
func TestAssistantPolicy(t *testing.T) {
	r := open(t)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		if err := r.store.PutPolicy(ctx, tx, store.Policy{Project: projectA, Document: []byte(`{"Loops":{"InvalidResults":4},"Image":"img:1"}`)}); err != nil {
			return err
		}
		return r.store.PutPolicy(ctx, tx, store.Policy{Project: projectB, Document: []byte(`{}`)})
	})
	got, err := r.q.AssistantPolicy(r.ctx, nil, projectA)
	if want := (flow.AssistantPolicy{Limit: 4, Image: "img:1"}); err != nil || got != want {
		t.Errorf("AssistantPolicy = %+v, %v, want %+v", got, err, want)
	}
	if got, err := r.q.AssistantPolicy(r.ctx, nil, projectB); err != nil || got != (flow.AssistantPolicy{}) {
		t.Errorf("AssistantPolicy of an empty document = %+v, %v", got, err)
	}
	if _, err := r.q.AssistantPolicy(r.ctx, nil, ""); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("AssistantPolicy of no project: %v, want flow.ErrInvalidRequest", err)
	}
	if _, err := r.q.AssistantPolicy(r.ctx, nil, "not-an-id"); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("AssistantPolicy of a malformed project: %v, want flow.ErrInvalidRequest", err)
	}
	if _, err := r.q.AssistantPolicy(r.ctx, nil, ids.ProjectID(uid(99))); !errors.Is(err, flow.ErrUnknownProject) {
		t.Errorf("AssistantPolicy of an unregistered project: %v, want flow.ErrUnknownProject", err)
	}
}
