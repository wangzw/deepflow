package reconcile

import "testing"

func TestWaitTargetKindIsEdgeOrEnd(t *testing.T) {
	texts := []string{
		"unknown", "dependency", "hold-counterpart", "train-order", "session-queue",
		"user-answer", "hold-open", "user-pause", "dispatch-stopped", "timed-resume",
		"engineer-quota", "target-branch-fault", "run", "action", "merge-segment",
		"child-item", "own-entry", "owner-unit", "train-segment", "segment-build",
		"check-capacity", "stall-record",
	}
	for i, want := range texts {
		if got := WaitTargetKind(i).String(); got != want {
			t.Errorf("WaitTargetKind(%d) = %q, want %q", i, got, want)
		}
	}
	edges := map[WaitTargetKind]bool{
		WaitDependency: true, WaitHoldCounterpart: true, WaitTrainOrder: true,
		WaitSessionQueue: true, WaitChildItem: true, WaitOwnEntry: true,
		WaitOwnerUnit: true, WaitTrainSegment: true,
	}
	ends := map[WaitTargetKind]EndKind{
		WaitUserAnswer:        EndUserAnswer,
		WaitHoldOpen:          EndHoldOpen,
		WaitUserPause:         EndUserPause,
		WaitDispatchStopped:   EndDispatchStopped,
		WaitTimedResume:       EndTimedResume,
		WaitEngineerQuota:     EndEngineerQuota,
		WaitTargetBranchFault: EndTargetBranchFault,
		WaitRun:               EndRun,
		WaitAction:            EndAction,
		WaitMergeSegment:      EndSegmentCheck,
		WaitSegmentBuild:      EndSegmentBuild,
		WaitCheckCapacity:     EndCheckCapacity,
		WaitStallRecord:       EndStallRecord,
	}
	if len(edges) != 8 || len(edges)+len(ends) != len(texts)-1 {
		t.Fatalf("%d edges and %d ends for %d valid kinds", len(edges), len(ends), len(texts)-1)
	}
	reached := map[EndKind]int{}
	for i := 1; i < len(texts); i++ {
		k := WaitTargetKind(i)
		if !k.Valid() {
			t.Errorf("%v is not valid", k)
		}
		if k.IsEdge() == k.End().Valid() {
			t.Errorf("%v: IsEdge %v, End %v; want exactly one", k, k.IsEdge(), k.End())
		}
		if k.IsEdge() != edges[k] {
			t.Errorf("%v.IsEdge() = %v, want %v", k, k.IsEdge(), edges[k])
		}
		if want, ok := ends[k]; ok {
			if k.End() != want {
				t.Errorf("%v.End() = %v, want %v", k, k.End(), want)
			}
			reached[k.End()]++
		} else if k.End() != EndKindUnknown {
			t.Errorf("edge %v.End() = %v, want unknown", k, k.End())
		}
	}
	for e := EndUserAnswer; e.Valid(); e++ {
		if reached[e] != 1 {
			t.Errorf("end kind %v is reached by %d wait target kinds, want 1", e, reached[e])
		}
	}
	for _, k := range []WaitTargetKind{WaitTargetUnknown, WaitTargetKind(-1), WaitTargetKind(len(texts))} {
		if k.Valid() || k.IsEdge() || k.End() != EndKindUnknown {
			t.Errorf("invalid kind %d: Valid %v, IsEdge %v, End %v", int(k), k.Valid(), k.IsEdge(), k.End())
		}
	}
}

func TestEndKindClass(t *testing.T) {
	classTexts := []string{"unknown", "indefinite", "progressing", "anomaly"}
	for i, want := range classTexts {
		if got := EndClass(i).String(); got != want {
			t.Errorf("EndClass(%d) = %q, want %q", i, got, want)
		}
	}
	if EndClass(len(classTexts)).Valid() || EndClassUnknown.Valid() {
		t.Error("an invalid end class is valid")
	}

	cases := []struct {
		text  string
		class EndClass
	}{
		{"unknown", EndClassUnknown},
		{"user-answer", Indefinite},
		{"hold-open", Indefinite},
		{"user-pause", Indefinite},
		{"dispatch-stopped", Indefinite},
		{"timed-resume", Indefinite},
		{"engineer-quota", Indefinite},
		{"target-branch-fault", Indefinite},
		{"run", Progressing},
		{"action", Progressing},
		{"segment-build", Progressing},
		{"segment-check", Progressing},
		{"check-capacity", Indefinite},
		{"stall-record", AlreadyAnomaly},
	}
	for i, c := range cases {
		k := EndKind(i)
		if k.String() != c.text || k.Class() != c.class {
			t.Errorf("EndKind(%d) = %q class %v, want %q class %v", i, k.String(), k.Class(), c.text, c.class)
		}
		if k.Valid() != (i > 0) {
			t.Errorf("%v.Valid() = %v", k, k.Valid())
		}
	}
	if EndCheckCapacity.Class() != Indefinite || EndStallRecord.Class() != AlreadyAnomaly {
		t.Error("the two added end kinds are in the wrong class")
	}
	for _, k := range []EndKind{EndKind(-1), EndKind(len(cases))} {
		if k.Valid() || k.Class() != EndClassUnknown {
			t.Errorf("invalid end kind %d: Valid %v, Class %v", int(k), k.Valid(), k.Class())
		}
	}
}

// TestObjectKindTexts checks that the object kinds of flow's stall records
// follow the earlier kinds with their texts, leaving the earlier texts where
// they were.
func TestObjectKindTexts(t *testing.T) {
	texts := []string{
		"unknown", "item", "run", "session", "action", "train-entry", "merge-segment",
		"sandbox", "project", "queue-entry", "report", "requirement", "target-branch", "service",
	}
	for i, want := range texts {
		k := ObjectKind(i)
		if k.String() != want {
			t.Errorf("ObjectKind(%d) = %q, want %q", i, k.String(), want)
		}
		if k.Valid() != (i > 0) {
			t.Errorf("ObjectKind(%d).Valid() = %v", i, k.Valid())
		}
	}
	for k, want := range map[ObjectKind]string{
		ObjectQueueEntry: "queue-entry", ObjectReport: "report", ObjectRequirement: "requirement",
		ObjectTargetBranch: "target-branch", ObjectService: "service",
	} {
		if k.String() != want {
			t.Errorf("object kind %d = %q, want %q", int(k), k.String(), want)
		}
	}
	for _, k := range []ObjectKind{ObjectKind(-1), ObjectKind(len(texts))} {
		if k.Valid() || k.String() != "unknown" {
			t.Errorf("invalid object kind %d: Valid %v, String %q", int(k), k.Valid(), k.String())
		}
	}
}

func TestItemKindStrings(t *testing.T) {
	texts := []string{"unknown", "task", "unit", "work-item"}
	for i, want := range texts {
		k := ItemKind(i)
		if k.String() != want {
			t.Errorf("ItemKind(%d) = %q, want %q", i, k.String(), want)
		}
		if k.Valid() != (i > 0) {
			t.Errorf("%v.Valid() = %v", k, k.Valid())
		}
	}
	if ItemTask.String() != "task" || ItemUnit.String() != "unit" || ItemWorkItem.String() != "work-item" {
		t.Error("named item kinds have the wrong text")
	}
	for _, k := range []ItemKind{ItemKind(-1), ItemKind(len(texts))} {
		if k.Valid() || k.String() != "unknown" {
			t.Errorf("invalid item kind %d: Valid %v, String %q", int(k), k.Valid(), k.String())
		}
	}
}
