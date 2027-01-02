package modelcheck

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
)

// TestWholeObjectsTakeEndedTasksToAnswer checks that deciding the whole
// project covers, besides the open objects, each ended task with a question
// or user's words neither delivered to its architect nor answered, and no
// other ended task; the open objects, which property 7 and the default goal
// read, do not take it.
func TestWholeObjectsTakeEndedTasksToAnswer(t *testing.T) {
	const project ids.ProjectID = "0190a0b2-0000-7000-8000-0000000000e1"
	task := func(n int) ids.ItemID { return ids.ItemID("0190a0b2-0000-7000-8000-0000000000f" + string(rune('0'+n))) }
	ended := func(n int, d ...core.Delivery) coretest.Option {
		return coretest.WithTask(task(n), flow.TaskEnded, func(v *core.TaskView) { v.Deliveries = d })
	}
	s := coretest.NewSnapshot(project, time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC),
		coretest.WithTask(task(1), flow.TaskAwaitingUnits),
		ended(2, core.Delivery{Kind: core.DeliveryQuestion, Ref: "q-2"}),
		ended(3, core.Delivery{Kind: core.DeliveryWords, Ref: "tell-3"}),
		ended(4, core.Delivery{Kind: core.DeliveryQuestion, Ref: "q-4", Delivered: true}),
		ended(5, core.Delivery{Kind: core.DeliveryWords, Ref: "tell-5", Answered: true}),
		ended(6, core.Delivery{Kind: core.DeliveryAnswer, Ref: "q-6"}),
		ended(7),
	)
	w := &World{Snapshot: s}
	ref := func(n int) core.ObjectRef { return core.ObjectRef{Kind: core.ObjectTask, ID: string(task(n))} }
	projectRef := core.ObjectRef{Kind: core.ObjectProject}
	for _, tc := range []struct {
		name string
		got  []core.ObjectRef
		want []core.ObjectRef
	}{
		{"whole project", w.wholeObjects(), []core.ObjectRef{ref(1), ref(2), ref(3), projectRef}},
		{"open objects", w.openObjects(), []core.ObjectRef{ref(1), projectRef}},
	} {
		if !reflect.DeepEqual(tc.got, tc.want) {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}
}
