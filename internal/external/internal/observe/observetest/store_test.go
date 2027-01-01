package observetest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/internal/observe"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

var _ observe.Store = observetest.Port(nil)

func enter(t *testing.T, id tenant.ID) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), id)
}

func TestFakeStoreContract(t *testing.T) {
	observetest.RunStoreContract(t, func(t *testing.T) observetest.Fixture {
		s := observetest.NewStore()
		return observetest.Fixture{Store: s, Setup: s, Enter: enter}
	})
}

func TestFakeStoreInjectsErrors(t *testing.T) {
	s := observetest.NewStore()
	ctx := enter(t, "tenant-a")
	if err := s.AddProject(ctx, "p", time.Now()); err != nil {
		t.Fatal(err)
	}
	boom := errors.New("boom")
	s.FailNext(observetest.MethodInterval, boom)
	if _, err := s.Interval(ctx, "p"); !errors.Is(err, boom) {
		t.Fatalf("first call: %v, want the injected error", err)
	}
	if _, err := s.Interval(ctx, "p"); err != nil {
		t.Fatalf("second call: %v, want the injection used up", err)
	}
	s.FailNext(observetest.MethodSaveRound, boom)
	if err := s.SaveRound(ctx, "p", external.Round{Succeeded: true}); !errors.Is(err, boom) {
		t.Fatalf("SaveRound: %v", err)
	}
	if st, _ := s.State(ctx, nil, "p"); !st.LastSuccess.IsZero() {
		t.Fatalf("an injected failure wrote the round")
	}
}

func TestFakeStoreRecordsCalls(t *testing.T) {
	s := observetest.NewStore()
	ctx := enter(t, "tenant-a")
	if err := s.AddProject(ctx, "p", time.Now()); err != nil {
		t.Fatal(err)
	}
	tx := &gorm.DB{}
	_, _ = s.Interval(ctx, "p")
	_, _ = s.Changes(ctx, tx, "p", 0, 1)
	_, _ = s.State(context.Background(), nil, "q")
	want := []observetest.Call{
		{Method: observetest.MethodInterval, Project: ids.ProjectID("p")},
		{Method: observetest.MethodChanges, Project: "p", Tx: tx},
		{Method: observetest.MethodState, Project: "q"},
	}
	got := s.Calls()
	if len(got) != len(want) {
		t.Fatalf("calls = %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("call %d = %+v, want %+v", i, got[i], want[i])
		}
	}
}
