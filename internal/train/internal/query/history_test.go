package query

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// TestSegmentHistory checks that SegmentHistory gives every segment of every
// entry of the unit oldest first, a waiver with its reason, who and the
// answered report's evidence, and waits on the unfinished segments only.
func TestSegmentHistory(t *testing.T) {
	f := newFixture(t)
	by := ids.RunID("00000000-0000-4000-a000-000000000001")
	evidence := train.Evidence{Base: commit('0'), ChangedFiles: []string{"a.go"}}
	f.seed(f.first, scenario{
		project: projA,
		targets: []store.TargetRecord{target(projA, "main")},
		entries: []store.EntryRecord{
			endedAs(queued(projA, 1), train.EntryAlighted, 3),
			ofUnit(1, state(projA, 2, train.EntryOnTrain)),
			state(projA, 3, train.EntryOnTrain),
		},
		segments: []store.SegmentRecord{
			with(onTrain(projA, 1, 1, 0, train.SegmentVoided, 3), func(g *store.SegmentRecord) { g.VoidReason = train.VoidAlighted }),
			with(onTrain(projA, 2, 2, 1, train.SegmentPassed, 5), func(g *store.SegmentRecord) {
				g.LandingKey, g.WaiverReason, g.WaiverBy, g.WaiverReport = "ff/2", "flaky", by, 4
			}),
			onTrain(projA, 3, 3, 2, train.SegmentChecking, 6),
		},
		reports: []store.ReportRecord{{
			Project: projA, Number: 4, Entry: 2, Segment: 2, Kind: train.ReportNeedsJudgement,
			Reason: train.ReasonCheckFailedUnrelated, Evidence: evidence, CanWaive: true, IssuedAt: minutes(4),
			AnswerKind: train.AnswerWaive, AnsweredAt: minutes(5),
			Answer: store.ReportAnswer{Waiver: &train.Waiver{Reason: "flaky", By: by, Report: 4}},
		}},
	})
	history, err := f.queries.SegmentHistory(f.first, nil, projA, unitOf(1))
	if err != nil {
		t.Fatalf("SegmentHistory: %v", err)
	}
	if got := segmentIDs(history); len(got) != 2 || got[0] != "1" || got[1] != "2" {
		t.Fatalf("SegmentHistory = %v, want segments 1 and 2", got)
	}
	voided, passed := history[0], history[1]
	checkEqual(t, "voided segment", []any{voided.Entry, voided.Position, voided.VoidReason, voided.Waits},
		[]any{train.EntryID("1"), 0, train.VoidAlighted, []train.Wait(nil)})
	checkEqual(t, "waived segment", []any{passed.Entry, passed.Unit, passed.Waiver, passed.Waits},
		[]any{
			train.EntryID("2"), unitOf(1), &train.Waiver{Reason: "flaky", By: by, Report: 4, Evidence: evidence},
			[]train.Wait{{On: train.WaitOnAction, Action: "ff/2"}},
		})
}
