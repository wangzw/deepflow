package queries_test

import (
	"context"
	"errors"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

func (r rig) addStalls(stalls ...store.Stall) {
	r.t.Helper()
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		for _, s := range stalls {
			if _, _, err := r.store.AddStall(ctx, tx, s); err != nil {
				return err
			}
			if s.ClearedAt != nil {
				if _, err := r.store.ClearStall(ctx, tx, s.Project, s.Key, *s.ClearedAt); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func stallIDs(stalls []flow.StallRecord) []string {
	var out []string
	for _, s := range stalls {
		out = append(out, s.ID)
	}
	return out
}

// TestStalls checks the selection by project and service level, that cleared
// records are absent, and the fields of a retry-limit record, a dispatch
// stop and a deferred input with its attempts, retry time and affected items.
func TestStalls(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA, projectB)
	taskX := ids.ItemID(uid(31))
	r.ledger.ItemsFunc = func(_ context.Context, _ *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
		var out []port.ItemInfo
		for _, id := range items {
			switch id {
			case unitA:
				out = append(out, port.ItemInfo{ID: id, Kind: port.ItemKindUnit, Project: projectA})
			case taskX:
				out = append(out, port.ItemInfo{ID: id, Kind: port.ItemKindTask, Project: projectA})
			}
		}
		return out, nil
	}
	cleared := at(9)
	due := at(20)
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		return r.store.PutTimer(ctx, tx, store.Timer{
			Project: projectA, Key: "deferred-input-retry/ledger/5", Kind: string(core.InputTimerDeferredInputRetry),
			Object: store.Object{Kind: string(flow.ObjectProject)}, DueAt: due,
			Payload: []byte(`{"source":"ledger","position":5,"attempts":3,"delay":60000000000}`),
		})
	})
	r.addStalls(
		store.Stall{
			Project: projectA, Key: "s1", Kind: string(flow.StallRetryLimit), Object: store.Object{Kind: string(flow.ObjectUnit), ID: uid(1)},
			Detail: "open-unit-issue failed", RecordedAt: at(1),
		},
		store.Stall{
			Project: projectA, Key: "s2", Kind: string(flow.StallDeferredInput), Object: store.Object{Kind: string(flow.ObjectProject)},
			Deferred: &store.InputRef{Source: "ledger", Project: projectA, Position: 5, Identity: "ev-5"}, Affected: []ids.ItemID{unitA, taskX},
			Detail: "handling failed 3 times in a row, class busy", RecordedAt: at(2),
		},
		store.Stall{
			Project: projectA, Key: "s3", Kind: string(flow.StallRetryLimit), Object: store.Object{Kind: string(flow.ObjectUnit), ID: uid(2)},
			RecordedAt: at(3), ClearedAt: &cleared,
		},
		store.Stall{
			Project: projectA, Key: "s4", Kind: string(flow.StallNoValidResult), Object: store.Object{Kind: string(flow.ObjectSession), ID: uid(8)},
			Run: ids.RunID(uid(9)), StopsDispatch: true, DispatchReason: string(flow.DispatchStopSandboxBackend), RecordedAt: at(4),
		},
		store.Stall{Project: projectB, Key: "s5", Kind: string(flow.StallRetryLimit), Object: store.Object{Kind: string(flow.ObjectUnit), ID: uid(3)}, RecordedAt: at(5)},
		store.Stall{Key: "s6", Kind: string(flow.StallRetryLimit), Object: store.Object{Kind: string(flow.ObjectService)}, RecordedAt: at(6)},
	)
	for name, c := range map[string]struct {
		q    flow.StallQuery
		want []string
	}{
		"project":                {flow.StallQuery{Project: projectA}, []string{"s1", "s2", "s4"}},
		"project and service":    {flow.StallQuery{Project: projectA, ServiceLevel: true}, []string{"s6", "s1", "s2", "s4"}},
		"every project":          {flow.StallQuery{}, []string{"s1", "s2", "s4", "s5"}},
		"every project, service": {flow.StallQuery{ServiceLevel: true}, []string{"s6", "s1", "s2", "s4", "s5"}},
		"other project":          {flow.StallQuery{Project: projectB}, []string{"s5"}},
		"unregistered":           {flow.StallQuery{Project: ids.ProjectID(uid(99))}, nil},
	} {
		got, err := r.q.Stalls(r.ctx, nil, c.q)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if ids := stallIDs(got); !slices.Equal(ids, c.want) {
			t.Errorf("%s: stalls %v, want %v", name, ids, c.want)
		}
	}
	got, err := r.q.Stalls(r.ctx, nil, flow.StallQuery{Project: projectA, ServiceLevel: true})
	if err != nil {
		t.Fatalf("Stalls: %v", err)
	}
	by := map[string]flow.StallRecord{}
	for _, s := range got {
		by[s.ID] = s
	}
	if s := by["s1"]; s.Kind != flow.StallRetryLimit || s.Project != projectA || s.Object != (flow.ObjectRef{Kind: flow.ObjectUnit, Project: projectA, ID: uid(1)}) ||
		!s.Since.Equal(at(1)) || s.Detail != "open-unit-issue failed" || s.StopsDispatch || s.Reason != "" || s.Deferred != nil || s.Affected != nil {
		t.Errorf("retry-limit record = %+v", s)
	}
	wantDeferred := &flow.DeferredInput{Source: flow.SourceLedger, Input: "5", Attempts: 3, RetryAt: due}
	if s := by["s2"]; s.Deferred == nil || *s.Deferred != *wantDeferred || s.Kind != flow.StallDeferredInput ||
		!slices.Equal(s.Affected, []flow.ObjectRef{
			{Kind: flow.ObjectUnit, Project: projectA, ID: string(unitA)}, {Kind: flow.ObjectTask, Project: projectA, ID: string(taskX)},
		}) {
		t.Errorf("deferred record = %+v, want deferred %+v and the unit and the task affected", by["s2"], wantDeferred)
	}
	if s := by["s4"]; !s.StopsDispatch || s.Reason != flow.DispatchStopSandboxBackend || s.Run != ids.RunID(uid(9)) ||
		s.Session != ids.SessionID(uid(8)) || s.Deferred != nil {
		t.Errorf("dispatch-stop record = %+v", s)
	}
	if s := by["s6"]; s.Project != "" || s.Object.Kind != flow.ObjectService || s.Object.Project != "" {
		t.Errorf("service-level record = %+v", s)
	}
}

// TestStallsDeferredWithoutTimer checks a deferred input whose retry is not
// armed: no attempts and no retry time.
func TestStallsDeferredWithoutTimer(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	r.addStalls(store.Stall{
		Project: projectA, Key: "d", Kind: string(flow.StallDeferredInput), Object: store.Object{Kind: string(flow.ObjectProject)},
		Deferred: &store.InputRef{Source: "train", Project: projectA, Position: 7}, RecordedAt: at(1),
	})
	got, err := r.q.Stalls(r.ctx, nil, flow.StallQuery{Project: projectA})
	want := flow.DeferredInput{Source: flow.SourceTrain, Input: "7"}
	if err != nil || len(got) != 1 || got[0].Deferred == nil || *got[0].Deferred != want || got[0].Affected != nil {
		t.Errorf("Stalls = %+v, %v, want the deferred input %+v with no retry", got, err, want)
	}
}

// TestStallsLedgerFailure checks that a failing ledger read names the class
// only.
func TestStallsLedgerFailure(t *testing.T) {
	r := open(t)
	r.registerProjects(projectA)
	r.addStalls(store.Stall{
		Project: projectA, Key: "d", Kind: string(flow.StallDeferredInput), Object: store.Object{Kind: string(flow.ObjectProject)},
		Deferred: &store.InputRef{Source: "train", Project: projectA, Position: 7}, Affected: []ids.ItemID{unitA}, RecordedAt: at(1),
	})
	const marker = "driver: secret-host-marker unreachable"
	boom := errors.New(marker)
	r.ledger.ItemsFunc = func(context.Context, *gorm.DB, []ids.ItemID) ([]port.ItemInfo, error) { return nil, boom }
	if _, err := r.q.Stalls(r.ctx, nil, flow.StallQuery{Project: projectA}); !errors.Is(err, boom) || containsText(err, marker) {
		t.Errorf("Stalls with the ledger failing: %v, want the cause wrapped and its text not in the message", err)
	}
	if _, err := r.q.Stalls(r.ctx, nil, flow.StallQuery{Project: "not-an-id"}); !errors.Is(err, flow.ErrInvalidRequest) {
		t.Errorf("Stalls of a malformed project: %v, want flow.ErrInvalidRequest", err)
	}
}
