package reconciletest

import (
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/reconcile"
)

// TestTimedSnapshotOptions checks that each option of the timed rows adds its
// fact unchanged, and that WithLimits with the empty project sets the service
// default while a named project gets its own limits.
func TestTimedSnapshotOptions(t *testing.T) {
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	checkAt := now.Add(-time.Hour)
	entry := reconcile.Object{Project: "p", Kind: reconcile.ObjectTrainEntry, ID: "e1"}
	seg := reconcile.SegmentFact{
		Object:         reconcile.Object{Project: "p", Kind: reconcile.ObjectMergeSegment, ID: "s1"},
		Entry:          entry,
		State:          reconcile.SegmentChecking,
		CheckStartedAt: &checkAt,
	}
	blocked := reconcile.BlockedActionFact{
		Entry:          entry,
		ID:             "a1",
		NeedsPlatform:  true,
		NeedsSandbox:   true,
		Step:           reconcile.BlockedStepLand,
		FirstFailureAt: checkAt,
		LastError:      "boom",
	}
	ext := reconcile.ExternalProjectFact{Project: "p", LastSuccessAt: &checkAt, Failure: reconcile.PlatformRateLimit}
	def := reconcile.Limits{Resolved: reconcile.ResolvedLimits{SilentFor: time.Minute}}
	own := reconcile.Limits{Resolved: reconcile.ResolvedLimits{SilentFor: time.Hour}}

	s := NewSnapshot(now,
		WithSegment(seg),
		WithBlockedAction(blocked),
		WithExternalProject(ext),
		WithLimits("", def),
		WithLimits("p", own),
	)
	if len(s.Train.Segments) != 1 || !reflect.DeepEqual(s.Train.Segments[0], seg) {
		t.Errorf("segments = %+v, want [%+v]", s.Train.Segments, seg)
	}
	if len(s.Train.Blocked) != 1 || !reflect.DeepEqual(s.Train.Blocked[0], blocked) {
		t.Errorf("blocked actions = %+v, want [%+v]", s.Train.Blocked, blocked)
	}
	if len(s.External.Projects) != 1 || !reflect.DeepEqual(s.External.Projects[0], ext) {
		t.Errorf("external projects = %+v, want [%+v]", s.External.Projects, ext)
	}
	if s.Limits.Default != def {
		t.Errorf("default limits = %+v, want %+v", s.Limits.Default, def)
	}
	if got := s.Limits.For("p"); got != own {
		t.Errorf("limits of p = %+v, want %+v", got, own)
	}
	if got := s.Limits.For("q"); got != def {
		t.Errorf("limits of q = %+v, want the default %+v", got, def)
	}

	var bare reconcile.Snapshot
	WithLimits("p", own)(&bare)
	if got := bare.Limits.For("p"); got != own {
		t.Errorf("limits of p on a bare snapshot = %+v, want %+v", got, own)
	}
}
