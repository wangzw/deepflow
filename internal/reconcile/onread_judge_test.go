package reconcile_test

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/reconciletest"
)

var onReadNow = onReadAt(10)

func onReadJudge(t *testing.T, opts ...reconciletest.SnapshotOption) []reconcile.Anomaly {
	t.Helper()
	got, err := reconcile.JudgeOnRead(reconciletest.NewSnapshot(onReadNow, opts...))
	if err != nil {
		t.Fatalf("JudgeOnRead: %v", err)
	}
	return got
}

func onReadKeys(as []reconcile.Anomaly) []reconcile.CauseKey {
	var keys []reconcile.CauseKey
	for _, a := range as {
		keys = append(keys, a.Key)
	}
	return keys
}

func onReadFound(key reconcile.CauseKey, a reconcile.Affected) reconcile.Anomaly {
	return reconcile.Anomaly{
		Key: key, Source: reconcile.SourceReconcile, Affected: []reconcile.Affected{a}, Since: onReadNow,
	}
}

// TestJudgeUnexplained checks that open tasks, units and train entries with no
// direct wait are reported, that work items and ended entries are not judged,
// and that any one wait source or exclusion keeps an object from being
// reported.
func TestJudgeUnexplained(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	e1 := onReadObj("p1", reconcile.ObjectTrainEntry, "e1")
	e2 := onReadObj("p1", reconcile.ObjectTrainEntry, "e2")
	unit := reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: u1, Type: reconcile.ItemUnit, Since: onReadAt(1)})
	entry := reconciletest.WithTrainEntry(reconcile.TrainEntryFact{Object: e1, Since: onReadAt(2)})

	t.Run("types", func(t *testing.T) {
		t1 := onReadObj("p1", reconcile.ObjectItem, "t1")
		w1 := onReadObj("p1", reconcile.ObjectItem, "w1")
		got := onReadJudge(t, unit, entry,
			reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: t1, Type: reconcile.ItemTask, Since: onReadAt(3)}),
			reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: w1, Type: reconcile.ItemWorkItem, Since: onReadAt(4)}),
		)
		want := []reconcile.Anomaly{
			onReadFound("item-unexplained:e1", reconcile.Affected{Object: e1, Since: onReadAt(2)}),
			onReadFound("item-unexplained:t1", reconcile.Affected{Object: t1, Since: onReadAt(3)}),
			onReadFound("item-unexplained:u1", reconcile.Affected{Object: u1, Since: onReadAt(1)}),
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("JudgeOnRead =\n%+v\nwant\n%+v", got, want)
		}
	})

	counterpart := ids.ItemID("u2")
	u2 := onReadObj("p1", reconcile.ObjectItem, "u2")
	released := onReadAt(5)
	both := []reconcile.CauseKey{"item-unexplained:e1", "item-unexplained:u1"}
	onlyEntry := []reconcile.CauseKey{"item-unexplained:e1"}
	onlyUnit := []reconcile.CauseKey{"item-unexplained:u1"}
	for _, c := range []struct {
		name string
		opts []reconciletest.SnapshotOption
		want []reconcile.CauseKey
	}{
		{"nothing waits", nil, both},
		{
			"flow records a wait",
			[]reconciletest.SnapshotOption{reconciletest.WithItem(reconcile.FlowItem{
				Object: u1, Waits: []reconcile.WaitFact{onReadWait(reconcile.WaitDependency, u2, onReadT0)},
			})},
			onlyEntry,
		},
		{
			"train records a wait",
			[]reconciletest.SnapshotOption{reconciletest.WithTrainEntry(reconcile.TrainEntryFact{
				Object: e2, Waits: []reconcile.WaitFact{onReadWait(reconcile.WaitTrainOrder, u2, onReadT0)},
			})},
			both,
		},
		{
			"ended entry",
			[]reconciletest.SnapshotOption{reconciletest.WithTrainEntry(reconcile.TrainEntryFact{Object: e2, Since: onReadAt(3), State: reconcile.EntryLanded})},
			both,
		},
		{
			"active hold",
			[]reconciletest.SnapshotOption{reconciletest.WithHold(reconcile.HoldFact{Project: "p1", Item: "u1", Counterpart: &counterpart, At: onReadT0})},
			onlyEntry,
		},
		{
			"released hold",
			[]reconciletest.SnapshotOption{reconciletest.WithHold(reconcile.HoldFact{Project: "p1", Item: "u1", At: onReadT0, ReleasedAt: &released})},
			both,
		},
		{
			"unanswered pending item",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{Project: "p1", ID: "q1", Items: []ids.ItemID{"u1"}, Unanswered: true})},
			onlyEntry,
		},
		{
			"run of a session the unit owns",
			[]reconciletest.SnapshotOption{
				onReadWithSession(reconcile.SessionFact{Object: onReadObj("p1", reconcile.ObjectSession, "s1"), Owner: u1}),
				reconciletest.WithRun(reconcile.RunFact{ID: "r1", Project: "p1", Session: "s1", StartedAt: onReadT0}),
			},
			onlyEntry,
		},
		{
			"action not done",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u1, CreatedAt: onReadT0})},
			onlyEntry,
		},
		{
			"architect queue entry",
			[]reconciletest.SnapshotOption{reconciletest.WithQueueEntry(reconcile.QueueEntryFact{
				Object: onReadObj("p1", reconcile.ObjectQueueEntry, "qe1"), Session: "arch", Item: "u1", Since: onReadT0,
			})},
			onlyEntry,
		},
		{"unprocessed unit", []reconciletest.SnapshotOption{reconciletest.WithUnprocessed(u1)}, onlyEntry},
		{"unprocessed entry", []reconciletest.SnapshotOption{reconciletest.WithUnprocessed(e1)}, onlyUnit},
		{
			"external changes pending",
			[]reconciletest.SnapshotOption{onReadWithExternal(reconcile.ExternalProjectFact{Project: "p1", ChangesPending: true})},
			nil,
		},
		{
			"external changes pending in another project",
			[]reconciletest.SnapshotOption{onReadWithExternal(reconcile.ExternalProjectFact{Project: "p2", ChangesPending: true})},
			both,
		},
		{
			"deferred input",
			[]reconciletest.SnapshotOption{reconciletest.WithStall(reconcile.StallFact{
				Since: onReadT0, DeferredInput: true, Affected: []reconcile.Affected{{Object: u1}},
			})},
			onlyEntry,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := onReadKeys(onReadJudge(t, append([]reconciletest.SnapshotOption{unit, entry}, c.opts...)...))
			if !slices.Equal(got, c.want) {
				t.Errorf("keys = %v, want %v", got, c.want)
			}
		})
	}
}

// TestJudgeNeverMet checks that an unmeetable dependency or wait is reported
// under its writing on the waiting unit unless the waiting unit has an action
// not done, a queue entry of that unit names the same one, an unanswered
// pending item names the waiting unit, or the waiting unit is excluded, also
// when the waiting side is a work item.
func TestJudgeNeverMet(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	dep := reconcile.DependencyRef{
		Kind: reconcile.DependencyKindDependency, Project: "p1", Waiting: "u1", Counterpart: "u9", Until: "landed", Blocks: "start",
	}
	other := dep
	other.Blocks = "board"
	wait := reconcile.DependencyRef{Kind: reconcile.DependencyKindWait, Project: "p1", Waiting: "u1", Counterpart: "u8"}
	recorded := onReadWait(reconcile.WaitDependency, onReadObj("p1", reconcile.ObjectItem, "u9"), onReadT0)
	base := []reconciletest.SnapshotOption{
		reconciletest.WithUnmeetable(reconcile.UnmeetableFact{Ref: dep, Since: onReadAt(1), Unit: "u1"}),
		reconciletest.WithItem(reconcile.FlowItem{Object: u1, Waits: []reconcile.WaitFact{recorded}}),
	}
	queueOf := func(item ids.ItemID, answers reconcile.DependencyRef) reconciletest.SnapshotOption {
		return reconciletest.WithQueueEntry(reconcile.QueueEntryFact{
			Object: onReadObj("p1", reconcile.ObjectQueueEntry, "qe1"), Session: "arch", Item: item, Answers: answers, Since: onReadT0,
		})
	}
	queue := func(answers reconcile.DependencyRef) reconciletest.SnapshotOption { return queueOf("u1", answers) }
	pending := func(item ids.ItemID) reconciletest.SnapshotOption {
		return reconciletest.WithPending(reconcile.PendingFact{Project: "p1", ID: "q1", Items: []ids.ItemID{item}, Unanswered: true})
	}

	t.Run("writing", func(t *testing.T) {
		got := onReadJudge(t, append(slices.Clone(base), reconciletest.WithUnmeetable(reconcile.UnmeetableFact{Ref: wait, Since: onReadAt(2), Unit: "u1"}))...)
		want := []reconcile.Anomaly{
			onReadFound("never-met:dependency:u1:u9:landed:start",
				reconcile.Affected{Object: u1, Waiting: []reconcile.WaitFact{recorded}, Since: onReadAt(1)}),
			onReadFound("never-met:wait:u1:u8",
				reconcile.Affected{Object: u1, Waiting: []reconcile.WaitFact{recorded}, Since: onReadAt(2)}),
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("JudgeOnRead =\n%+v\nwant\n%+v", got, want)
		}
	})

	reported := []reconcile.CauseKey{"never-met:dependency:u1:u9:landed:start"}
	for _, c := range []struct {
		name string
		opts []reconciletest.SnapshotOption
		want []reconcile.CauseKey
	}{
		{"nobody handles it", nil, reported},
		{"queue entry about the same dependency", []reconciletest.SnapshotOption{queue(dep)}, nil},
		{"queue entry of another unit about the same dependency", []reconciletest.SnapshotOption{queueOf("u2", dep)}, reported},
		{"queue entry of the unit about another dependency", []reconciletest.SnapshotOption{queue(other)}, reported},
		{"queue entry of the unit naming no dependency", []reconciletest.SnapshotOption{queue(reconcile.DependencyRef{})}, reported},
		{"unanswered pending item naming the unit", []reconciletest.SnapshotOption{pending("u1")}, nil},
		{
			"answered pending item naming the unit",
			[]reconciletest.SnapshotOption{reconciletest.WithPending(reconcile.PendingFact{Project: "p1", ID: "q1", Items: []ids.ItemID{"u1"}})},
			reported,
		},
		{"unanswered pending item naming another unit", []reconciletest.SnapshotOption{pending("u2")}, reported},
		{
			"action not done on the waiting unit",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(reconcile.FlowAction{ID: "a1", Item: u1, CreatedAt: onReadT0})},
			nil,
		},
		{
			"action not done on another item",
			[]reconciletest.SnapshotOption{reconciletest.WithAction(reconcile.FlowAction{
				ID: "a1", Item: onReadObj("p1", reconcile.ObjectItem, "u2"), CreatedAt: onReadT0,
			})},
			reported,
		},
		{"unprocessed waiting unit", []reconciletest.SnapshotOption{reconciletest.WithUnprocessed(u1)}, nil},
		{
			"external changes pending",
			[]reconciletest.SnapshotOption{onReadWithExternal(reconcile.ExternalProjectFact{Project: "p1", ChangesPending: true})},
			nil,
		},
		{
			"deferred input affecting the waiting unit",
			[]reconciletest.SnapshotOption{reconciletest.WithStall(reconcile.StallFact{
				Since: onReadT0, DeferredInput: true, Affected: []reconcile.Affected{{Object: u1}},
			})},
			nil,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := onReadKeys(onReadJudge(t, append(slices.Clone(base), c.opts...)...))
			if !slices.Equal(got, c.want) {
				t.Errorf("keys = %v, want %v", got, c.want)
			}
		})
	}

	w1 := onReadObj("p1", reconcile.ObjectItem, "w1")
	ofWork := reconcile.DependencyRef{
		Kind: reconcile.DependencyKindDependency, Project: "p1", Waiting: "w1", Counterpart: "u9", Until: "landed", Blocks: "start",
	}
	work := []reconciletest.SnapshotOption{
		reconciletest.WithUnmeetable(reconcile.UnmeetableFact{Ref: ofWork, Since: onReadAt(3), Unit: "u1"}),
		reconciletest.WithItem(reconcile.FlowItem{Object: u1, Waits: []reconcile.WaitFact{recorded}}),
		reconciletest.WithItem(reconcile.FlowItem{Object: w1, Waits: []reconcile.WaitFact{onReadWait(reconcile.WaitHoldOpen, reconcile.Object{}, onReadT0)}}),
	}
	t.Run("waiting work item", func(t *testing.T) {
		got := onReadJudge(t, work...)
		want := []reconcile.Anomaly{onReadFound("never-met:dependency:w1:u9:landed:start",
			reconcile.Affected{Object: u1, Waiting: []reconcile.WaitFact{recorded}, Since: onReadAt(3)})}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("JudgeOnRead =\n%+v\nwant\n%+v", got, want)
		}
	})
	ofWorkReported := []reconcile.CauseKey{"never-met:dependency:w1:u9:landed:start"}
	for _, c := range []struct {
		name string
		opts []reconciletest.SnapshotOption
		want []reconcile.CauseKey
	}{
		{"unanswered pending item naming the unit", []reconciletest.SnapshotOption{pending("u1")}, nil},
		{"unanswered pending item naming only the work item", []reconciletest.SnapshotOption{pending("w1")}, ofWorkReported},
		{"queue entry of the unit", []reconciletest.SnapshotOption{queueOf("u1", ofWork)}, nil},
		{"queue entry naming the work item", []reconciletest.SnapshotOption{queueOf("w1", ofWork)}, ofWorkReported},
		{"unprocessed unit", []reconciletest.SnapshotOption{reconciletest.WithUnprocessed(u1)}, nil},
		{"unprocessed work item", []reconciletest.SnapshotOption{reconciletest.WithUnprocessed(w1)}, ofWorkReported},
	} {
		t.Run("waiting work item/"+c.name, func(t *testing.T) {
			got := onReadKeys(onReadJudge(t, append(slices.Clone(work), c.opts...)...))
			if !slices.Equal(got, c.want) {
				t.Errorf("keys = %v, want %v", got, c.want)
			}
		})
	}
}

// TestJudgeUnrecordedSandbox checks that only sandboxes with no record are
// reported, only when the backend answered, and regardless of the project
// exclusions.
func TestJudgeUnrecordedSandbox(t *testing.T) {
	b1 := reconcile.Object{Kind: reconcile.ObjectSandbox, ID: "b1"}
	destroyedAt := onReadAt(1)
	sandboxes := []reconciletest.SnapshotOption{
		reconciletest.WithSandbox(reconcile.SandboxFact{ID: "b1", State: reconcile.SandboxRecordNone}),
		reconciletest.WithSandbox(reconcile.SandboxFact{ID: "b2", State: reconcile.SandboxRecordValid}),
		reconciletest.WithSandbox(reconcile.SandboxFact{ID: "b3", State: reconcile.SandboxRecordDestroyed, DestroyedAt: &destroyedAt}),
	}
	want := []reconcile.Anomaly{onReadFound("sandbox-unrecorded:b1", reconcile.Affected{Object: b1, Since: onReadNow})}

	t.Run("reachable", func(t *testing.T) {
		if got := onReadJudge(t, sandboxes...); !reflect.DeepEqual(got, want) {
			t.Errorf("JudgeOnRead =\n%+v\nwant\n%+v", got, want)
		}
	})
	t.Run("unreachable", func(t *testing.T) {
		unreachable := func(s *reconcile.Snapshot) { s.Sandboxes.BackendReachable = false }
		if got := onReadJudge(t, append(slices.Clone(sandboxes), unreachable)...); got != nil {
			t.Errorf("JudgeOnRead = %+v, want nil", got)
		}
	})
	t.Run("no project exclusion", func(t *testing.T) {
		got := onReadJudge(t, append(slices.Clone(sandboxes),
			reconciletest.WithUnprocessed(b1),
			onReadWithExternal(reconcile.ExternalProjectFact{ChangesPending: true}),
		)...)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("JudgeOnRead =\n%+v\nwant\n%+v", got, want)
		}
	})
}

// TestJudgeOnReadFailsOnBadFact checks that a fact that cannot be keyed and an
// invalid DependencyRef fail the judgement with every such fact named and no
// result.
func TestJudgeOnReadFailsOnBadFact(t *testing.T) {
	good := reconciletest.WithSandbox(reconcile.SandboxFact{ID: "good", State: reconcile.SandboxRecordNone})
	for _, c := range []struct {
		name  string
		opts  []reconciletest.SnapshotOption
		names []string
	}{
		{
			"open item with an empty id",
			[]reconciletest.SnapshotOption{reconciletest.WithOpenItem(reconcile.OpenItemFact{
				Object: onReadObj("p1", reconcile.ObjectItem, ""), Type: reconcile.ItemUnit,
			})},
			[]string{`open item ""`},
		},
		{
			"open item of the zero type",
			[]reconciletest.SnapshotOption{reconciletest.WithOpenItem(reconcile.OpenItemFact{
				Object: onReadObj("p1", reconcile.ObjectItem, "u1"),
			})},
			[]string{`open item "u1"`},
		},
		{
			"open item of an undefined type",
			[]reconciletest.SnapshotOption{reconciletest.WithOpenItem(reconcile.OpenItemFact{
				Object: onReadObj("p1", reconcile.ObjectItem, "u2"), Type: reconcile.ItemKind(9),
			})},
			[]string{`open item "u2"`},
		},
		{
			"train entry with a blank in its id",
			[]reconciletest.SnapshotOption{reconciletest.WithTrainEntry(reconcile.TrainEntryFact{
				Object: onReadObj("p1", reconcile.ObjectTrainEntry, "e 1"),
			})},
			[]string{`train entry "e 1"`},
		},
		{
			"invalid dependency ref",
			[]reconciletest.SnapshotOption{reconciletest.WithUnmeetable(reconcile.UnmeetableFact{Ref: reconcile.DependencyRef{
				Kind: reconcile.DependencyKindWait, Project: "p1", Waiting: "u1", Counterpart: "u2", Until: "landed",
			}})},
			[]string{`unmeetable "wait:u1:u2"`},
		},
		{
			"unmeetable without its waiting unit",
			[]reconciletest.SnapshotOption{reconciletest.WithUnmeetable(reconcile.UnmeetableFact{Ref: reconcile.DependencyRef{
				Kind: reconcile.DependencyKindWait, Project: "p1", Waiting: "u1", Counterpart: "u2",
			}})},
			[]string{`unmeetable "wait:u1:u2"`},
		},
		{
			"sandbox with an empty id",
			[]reconciletest.SnapshotOption{reconciletest.WithSandbox(reconcile.SandboxFact{State: reconcile.SandboxRecordNone})},
			[]string{`sandbox ""`},
		},
		{
			"every bad fact",
			[]reconciletest.SnapshotOption{
				reconciletest.WithSandbox(reconcile.SandboxFact{State: reconcile.SandboxRecordNone}),
				reconciletest.WithTrainEntry(reconcile.TrainEntryFact{Object: onReadObj("p1", reconcile.ObjectTrainEntry, "e 1")}),
			},
			[]string{`sandbox ""`, `train entry "e 1"`},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := reconcile.JudgeOnRead(reconciletest.NewSnapshot(onReadNow, append(slices.Clone(c.opts), good)...))
			if !errors.Is(err, reconcile.ErrInvalidCauseKey) {
				t.Fatalf("JudgeOnRead error = %v, want ErrInvalidCauseKey", err)
			}
			for _, name := range c.names {
				if !strings.Contains(err.Error(), name) {
					t.Errorf("error %q does not name %s", err, name)
				}
			}
			if got != nil {
				t.Errorf("JudgeOnRead = %+v, want nil", got)
			}
		})
	}
}

// TestJudgeOnReadDeterministic checks that the result does not depend on the
// order of the facts and is sorted by key, then by object.
func TestJudgeOnReadDeterministic(t *testing.T) {
	opts := []reconciletest.SnapshotOption{
		reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: onReadObj("p2", reconcile.ObjectItem, "u1"), Type: reconcile.ItemUnit}),
		reconciletest.WithSandbox(reconcile.SandboxFact{ID: "b1", State: reconcile.SandboxRecordNone}),
		reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: onReadObj("p1", reconcile.ObjectItem, "u1"), Type: reconcile.ItemUnit}),
		reconciletest.WithTrainEntry(reconcile.TrainEntryFact{Object: onReadObj("p1", reconcile.ObjectTrainEntry, "e1")}),
		reconciletest.WithUnmeetable(reconcile.UnmeetableFact{Ref: reconcile.DependencyRef{
			Kind: reconcile.DependencyKindWait, Project: "p1", Waiting: "u3", Counterpart: "u4",
		}, Unit: "u3"}),
		reconciletest.WithOpenItem(reconcile.OpenItemFact{Object: onReadObj("p1", reconcile.ObjectItem, "t1"), Type: reconcile.ItemTask}),
	}
	got := onReadJudge(t, opts...)
	reversed := slices.Clone(opts)
	slices.Reverse(reversed)
	if again := onReadJudge(t, reversed...); !reflect.DeepEqual(got, again) {
		t.Errorf("facts in reverse order give\n%+v\nwant\n%+v", again, got)
	}

	type keyed struct {
		key     reconcile.CauseKey
		project ids.ProjectID
	}
	want := []keyed{
		{"item-unexplained:e1", "p1"},
		{"item-unexplained:t1", "p1"},
		{"item-unexplained:u1", "p1"},
		{"item-unexplained:u1", "p2"},
		{"never-met:wait:u3:u4", "p1"},
		{"sandbox-unrecorded:b1", ""},
	}
	var order []keyed
	for _, a := range got {
		order = append(order, keyed{a.Key, a.Affected[0].Object.Project})
	}
	if !slices.Equal(order, want) {
		t.Errorf("order = %v, want %v", order, want)
	}
}
