package query

import (
	"testing"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// positions returns the position of each of the segments by ID, whether
// it is on the train or ended.
func positions(t *testing.T, f *fixture, ids ...train.SegmentID) map[train.SegmentID]int {
	t.Helper()
	views, err := f.queries.Segments(f.first, nil, projA, ids)
	if err != nil {
		t.Fatalf("Segments: %v", err)
	}
	out := map[train.SegmentID]int{}
	for _, s := range views {
		out[s.ID] = s.Position
	}
	return out
}

// TestSegmentPositionCountsFromOne checks that a segment's position counts
// from 1 among the segments on its target branch's train whatever number the
// core gave it, and is 0 once it ended, in the train view and in the segment
// reads.
func TestSegmentPositionCountsFromOne(t *testing.T) {
	tests := []struct {
		name string
		sc   scenario
		want map[train.SegmentID]int
	}{
		{
			name: "voided ahead",
			sc: scenario{
				project: projA,
				targets: []store.TargetRecord{target(projA, "main")},
				entries: []store.EntryRecord{state(projA, 1, train.EntryOnTrain)},
				segments: []store.SegmentRecord{
					with(onTrain(projA, 1, 1, 1, train.SegmentVoided, 1), func(g *store.SegmentRecord) { g.VoidReason = train.VoidCascaded }),
					with(onTrain(projA, 2, 1, 2, train.SegmentVoided, 2), func(g *store.SegmentRecord) { g.VoidReason = train.VoidCascaded }),
					onTrain(projA, 3, 1, 3, train.SegmentChecking, 3),
				},
			},
			want: map[train.SegmentID]int{"1": 0, "2": 0, "3": 1},
		},
		{
			name: "first of two landed",
			sc: scenario{
				project: projA,
				targets: []store.TargetRecord{target(projA, "main")},
				entries: []store.EntryRecord{
					with(state(projA, 1, train.EntryLanded), func(e *store.EntryRecord) { e.EndedAt = minutes(5) }),
					state(projA, 2, train.EntryOnTrain),
				},
				segments: []store.SegmentRecord{
					onTrain(projA, 1, 1, 0, train.SegmentLanded, 1),
					onTrain(projA, 2, 2, 2, train.SegmentPassed, 2),
				},
			},
			want: map[train.SegmentID]int{"1": 0, "2": 1},
		},
		{
			name: "two target branches",
			sc: scenario{
				project: projA,
				targets: []store.TargetRecord{target(projA, "main"), target(projA, "rel")},
				entries: []store.EntryRecord{
					state(projA, 1, train.EntryOnTrain),
					on("rel", state(projA, 2, train.EntryOnTrain)),
					on("rel", state(projA, 4, train.EntryOnTrain)),
				},
				segments: []store.SegmentRecord{
					with(onTrain(projA, 1, 1, 1, train.SegmentVoided, 1), func(g *store.SegmentRecord) { g.VoidReason = train.VoidCascaded }),
					with(onTrain(projA, 2, 2, 1, train.SegmentPassed, 2), func(g *store.SegmentRecord) { g.Target = "rel" }),
					onTrain(projA, 3, 1, 2, train.SegmentChecking, 3),
					with(onTrain(projA, 4, 4, 2, train.SegmentChecking, 4), func(g *store.SegmentRecord) { g.Target = "rel" }),
				},
			},
			want: map[train.SegmentID]int{"1": 0, "2": 1, "3": 1, "4": 2},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := newFixture(t)
			f.seed(f.first, tt.sc)
			var all []train.SegmentID
			for id := range tt.want {
				all = append(all, id)
			}
			checkEqual(t, "Segments positions", positions(t, f, all...), tt.want)
			v, err := f.queries.TrainView(f.first, nil, projA)
			if err != nil {
				t.Fatalf("TrainView: %v", err)
			}
			got := map[train.SegmentID]int{}
			for _, b := range v.Branches {
				for _, s := range b.Train {
					got[s.ID] = s.Position
				}
			}
			for id, n := range tt.want {
				if n > 0 && got[id] != n {
					t.Errorf("TrainView position of segment %s = %d, want %d", id, got[id], n)
				}
			}
		})
	}
}
