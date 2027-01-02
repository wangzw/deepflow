package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/flowtest"
)

// flowAsked wraps the fake of flow's items and records the identifiers each
// read of them asked for.
type flowAsked struct {
	*flowtest.Fake
	asked [][]ids.ItemID
}

func (f *flowAsked) Items(ctx context.Context, tx *gorm.DB, q flow.ItemQuery) ([]flow.ItemView, error) {
	f.asked = append(f.asked, slices.Clone(q.Items))
	return f.Fake.Items(ctx, tx, q)
}

// TestFlowTrainBlockers checks that each unit with a hold becomes one fact in
// order of identifier, with every hold's kind and time, and that only a
// user's pause is the user's.
func TestFlowTrainBlockers(t *testing.T) {
	cp := ids.ItemID("unit-9")
	var holds []flow.HoldView
	var want []dashboard.WorkHoldFact
	for i, r := range []flow.HoldReason{flow.HoldHalted, flow.HoldAwaitingReReview, flow.HoldUserPause, flow.HoldDefinitionConflict, flow.HoldAwaitingArchitect, flow.HoldIterationLimit, flow.HoldAwaitingPending, "made-up"} {
		h := flow.HoldView{Reason: r, At: flowTime(i)}
		if i%2 == 0 {
			h.Counterpart = &cp
		}
		holds = append(holds, h)
		kind, ok := holdKinds[r]
		if !ok {
			kind = dashboard.HoldOther
		}
		want = append(want, dashboard.WorkHoldFact{Kind: kind, Since: flowTime(i), ByUser: r == flow.HoldUserPause})
	}
	fake := &flowtest.Fake{}
	fake.SetTrainBlockers([]flow.TrainBlocker{
		{Unit: "unit-2", Project: flowPr2, Holds: []flow.HoldView{{Reason: flow.HoldHalted, At: flowTime(7)}}},
		{Unit: "unit-3", Project: flowPr1},
		{Unit: "unit-1", Project: flowPr1, Holds: holds},
	})
	a := newTrainFlow(fake)
	got, err := a.Blockers(context.Background(), nil, "")
	wantAll := []dashboard.TrainHoldsFact{
		{Unit: "unit-1", Holds: want},
		{Unit: "unit-2", Holds: []dashboard.WorkHoldFact{{Kind: dashboard.HoldHalted, Since: flowTime(7)}}},
	}
	if err != nil || !reflect.DeepEqual(got, wantAll) {
		t.Errorf("Blockers(all) = %+v, %v; want %+v", got, err, wantAll)
	}
	for _, f := range got {
		for _, h := range f.Holds {
			if h.Reason != "" {
				t.Errorf("hold %+v has a reason text, want none", h)
			}
		}
	}
	got, err = a.Blockers(context.Background(), nil, flowPr2)
	if err != nil || len(got) != 1 || !reflect.DeepEqual(got, wantAll[1:]) {
		t.Errorf("Blockers(%q) = %+v, %v; want %+v", flowPr2, got, err, wantAll[1:])
	}
	if got, err := a.Blockers(context.Background(), nil, flowPr9); err != nil || len(got) != 0 {
		t.Errorf("Blockers(%q) = %+v, %v; want none", flowPr9, got, err)
	}
}

// The items of the usage tests; flow takes only identifiers as an item to
// look for.
const (
	usageTask1 ids.ItemID = "a0000001-0000-4000-8000-000000000000"
	usageTask2 ids.ItemID = "a0000002-0000-4000-8000-000000000000"
	usageUnit1 ids.ItemID = "b0000001-0000-4000-8000-000000000000"
	usageUnit2 ids.ItemID = "b0000002-0000-4000-8000-000000000000"
	usageGone  ids.ItemID = "c0000001-0000-4000-8000-000000000000"
)

// TestFlowUsageStatuses checks the status text of tasks and units, that
// items flow does not know are left out, and that identifiers are asked once
// and in batches.
func TestFlowUsageStatuses(t *testing.T) {
	fake := &flowAsked{Fake: &flowtest.Fake{}}
	fake.SetItems([]flow.ItemView{
		flowTaskItem(usageTask1, flowPr1, flow.TaskVerifying, 1),
		flowTaskItem(usageTask2, flowPr1, flow.TaskEnded, 2),
		flowUnitItem(usageUnit1, usageTask1, flowPr1, flow.UnitOnTrain, 3),
		flowUnitItem(usageUnit2, usageTask1, flowPr1, flow.UnitEnded, 4),
	})
	a := newUsageFlow(fake)
	got, err := a.Statuses(context.Background(), nil, []ids.ItemID{usageUnit2, usageTask2, usageUnit1, usageTask1, usageUnit2, usageGone})
	want := map[ids.ItemID]string{
		usageTask1: "open", usageTask2: "ended",
		usageUnit1: string(dashboard.StatusOnTrain), usageUnit2: string(dashboard.StatusEnded),
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Statuses = %v, %v; want %v", got, err, want)
	}
	if len(fake.asked) != 1 || len(fake.asked[0]) != 5 {
		t.Errorf("asked %v, want one read of the five distinct identifiers", fake.asked)
	}

	before := len(fake.asked)
	got, err = a.Statuses(context.Background(), nil, nil)
	if err != nil || len(got) != 0 || len(fake.asked) != before {
		t.Errorf("Statuses(nil) = %v, %v with %d new reads; want nothing and no read", got, err, len(fake.asked)-before)
	}

	var many []ids.ItemID
	for i := range 2500 {
		many = append(many, ids.ItemID(fmt.Sprintf("%08d-0000-4000-8000-000000000000", i+1)))
	}
	big := &flowAsked{Fake: &flowtest.Fake{}}
	got, err = newUsageFlow(big).Statuses(context.Background(), nil, append(slices.Clone(many), many[0]))
	var sizes []int
	for _, q := range big.asked {
		sizes = append(sizes, len(q))
	}
	if err != nil || len(got) != 0 || !reflect.DeepEqual(sizes, []int{1000, 1000, 500}) {
		t.Errorf("2500 identifiers: %d statuses, %v; batch sizes %v, want 1000, 1000, 500", len(got), err, sizes)
	}

	for _, v := range []flow.ItemView{
		flowTaskItem(usageTask1, flowPr1, "made-up", 1),
		flowUnitItem(usageUnit1, usageTask1, flowPr1, "made-up", 1),
		{Object: flow.ObjectRef{Kind: flow.ObjectUnit, Project: flowPr1, ID: string(usageUnit1)}, Kind: "made-up"},
	} {
		bad := &flowtest.Fake{}
		bad.SetItems([]flow.ItemView{v})
		got, err := newUsageFlow(bad).Statuses(context.Background(), nil, []ids.ItemID{usageUnit1, usageTask1})
		if err == nil || got != nil || strings.Contains(err.Error(), "made-up") || !errors.Is(err, errUnknownValue) {
			t.Errorf("item %+v: %v, %v; want a failure that names no value", v, got, err)
		}
	}
}

// TestFlowTrainUsageHideFailures checks that a failing read of flow gives a
// fixed text that reaches its cause, and that the caller's transaction
// reaches flow unchanged.
func TestFlowTrainUsageHideFailures(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		method, text string
		read         func(f *flowtest.Fake, tx *gorm.DB) error
	}{
		{"TrainBlockers", "dashboard: flow: read train blockers", func(f *flowtest.Fake, tx *gorm.DB) error {
			_, err := newTrainFlow(f).Blockers(ctx, tx, flowPr1)
			return err
		}},
		{"Items", "dashboard: flow: read items", func(f *flowtest.Fake, tx *gorm.DB) error {
			_, err := newUsageFlow(f).Statuses(ctx, tx, []ids.ItemID{usageUnit1})
			return err
		}},
	} {
		secret := errors.New(flowSecret)
		fake := &flowtest.Fake{}
		fake.FailMethod(c.method, secret)
		err := c.read(fake, nil)
		if err == nil || err.Error() != c.text || strings.Contains(err.Error(), "secret") || !errors.Is(err, secret) {
			t.Errorf("%s failing: %v; want %q that reaches the cause", c.method, err, c.text)
		}
		if n := flowCalls(t, fake, c.method, true); n != 1 {
			t.Errorf("%s: %d calls with a nil transaction, want 1", c.method, n)
		}
		inTx := &flowtest.Fake{}
		if err := c.read(inTx, &gorm.DB{}); err != nil {
			t.Errorf("%s in a transaction: %v", c.method, err)
		}
		if n := flowCalls(t, inTx, c.method, false); n != 1 {
			t.Errorf("%s: %d calls in the caller's transaction, want 1", c.method, n)
		}
	}
}
