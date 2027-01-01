package mapping

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

func eventState() core.State {
	return core.State{
		Branch: core.TargetBranch{Name: "main"},
		Segments: []core.Segment{
			{ID: 7, Entry: 1, Base: "base-7", Tip: "tip-7", Status: core.SegmentVoided, VoidReason: core.VoidExternalChange},
			{ID: 8, Entry: 2, Base: "base-8", Tip: "tip-8", Status: core.SegmentLanded, Waiver: &core.Waiver{Reason: "flaky", By: "run-1"}},
			{ID: 9, Entry: 3, Base: "tip-8", Tip: "tip-9", Status: core.SegmentAwaitingCheck},
			{ID: 10, Entry: 5, Base: "base-10", Tip: "tip-10", Status: core.SegmentLanded},
		},
	}
}

func entryOf(n string) *train.EntryRef {
	return &train.EntryRef{Unit: ids.ItemID("u" + n), Approval: ids.ApprovalID("a" + n), Target: "main"}
}

// TestEventsMapped checks that each core event becomes the contract's event
// with its envelope and a payload train.DecodePayload accepts.
func TestEventsMapped(t *testing.T) {
	conflict := core.Evidence{Base: "base-4", ConflictCommits: []core.CommitRef{"conflict"}, ConflictFiles: []string{"a.go"}, Retryable: true}
	failure := core.Evidence{
		Base:         "tip-8",
		Failures:     []core.CheckFailure{{Check: "unit", Test: "TestRace", Link: "https://host/log/1", Files: []string{"b.go"}}},
		ChangedFiles: []string{"b.go"}, Basis: "basis", Retryable: true, Waivable: true,
	}
	events := []core.Event{
		core.Boarded{Unit: "u3", Approval: "a3", Segment: 9, Base: "tip-8", Tip: "tip-9", Branch: "train/main/9"},
		core.Voided{Unit: "u1", Approval: "a1", Segment: 7, Reason: core.VoidExternalChange, Next: core.NextRequeue},
		core.Landed{
			Unit: "u2", Approval: "a2", Segment: 8, Base: "base-8", Tip: "tip-8", CheckRequest: "cr-8", CheckRequestLink: "https://host/cr/8",
			Checks: []core.Check{{Ref: "unit", Link: "https://host/check/1", Started: at(1), Finished: at(2)}},
		},
		core.Landed{Unit: "u5", Approval: "a5", Segment: 10, Base: "base-10", Tip: "tip-10"},
		core.AuthorNeeded{ReportDetail: core.ReportDetail{Unit: "u4", Approval: "a4", Number: 4, Reason: core.ReasonReplayConflict, Evidence: conflict}},
		core.JudgementNeeded{ReportDetail: core.ReportDetail{Unit: "u3", Approval: "a3", Number: 5, Reason: core.ReasonCheckFailedUnclear, Evidence: failure}},
		core.Yielded{Unit: "u6", Approval: "a6", Cause: core.YieldHold},
	}
	want := []train.Event{
		{
			Project: proj, Kind: train.EventBoarded, At: at(30), Entry: entryOf("3"),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(9), Base: "tip-8", Tip: "tip-9"},
			Payload: train.BoardedPayload{Branch: "train/main/9"},
		},
		{
			Project: proj, Kind: train.EventVoided, At: at(30), Entry: entryOf("1"),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(7), Base: "base-7", Tip: "tip-7"},
			Payload: train.VoidedPayload{Reason: train.VoidTargetChanged, Next: train.NextQueued},
		},
		{
			Project: proj, Kind: train.EventLanded, At: at(30), Entry: entryOf("2"),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(8), Base: "base-8", Tip: "tip-8"},
			Payload: train.LandedPayload{
				CheckRequest: &train.CheckRequestRef{Ref: "cr-8", Link: "https://host/cr/8"},
				Checks:       []train.CheckRun{{Name: "unit", Link: "https://host/check/1", StartedAt: at(1), EndedAt: at(2)}},
				Waiver:       &train.Waiver{Reason: "flaky", By: "run-1"},
			},
		},
		{
			Project: proj, Kind: train.EventLanded, At: at(30), Entry: entryOf("5"),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(10), Base: "base-10", Tip: "tip-10"},
			Payload: train.LandedPayload{},
		},
		{
			Project: proj, Kind: train.EventNeedsAuthor, At: at(30), Entry: entryOf("4"),
			Payload: train.ReportPayload{
				Report: 4, Reason: train.ReasonReplayConflict, CanRetry: true,
				Evidence: train.Evidence{Base: "base-4", ConflictCommit: "conflict", ConflictFiles: []string{"a.go"}},
			},
		},
		{
			Project: proj, Kind: train.EventNeedsJudgement, At: at(30), Entry: entryOf("3"),
			Payload: train.ReportPayload{
				Report: 5, Reason: train.ReasonCheckFailedUnrelated, CanRetry: true, CanWaive: true,
				Evidence: train.Evidence{
					Base:         "tip-8",
					FailedChecks: []train.FailedCheck{{Name: "unit", Test: "TestRace", Link: "https://host/log/1", Files: []string{"b.go"}}},
					ChangedFiles: []string{"b.go"}, Basis: "basis",
				},
			},
		},
		{Project: proj, Kind: train.EventYielded, At: at(30), Entry: entryOf("6"), Payload: train.YieldedPayload{Cause: train.YieldHold}},
	}
	got, err := Events(proj, eventState(), events, at(30))
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	checkEqual(t, "events", got, want)
	for _, e := range got {
		data, encodeErr := json.Marshal(e.Payload)
		if encodeErr != nil {
			t.Fatalf("encode %s payload: %v", e.Kind, encodeErr)
		}
		decoded, decodeErr := train.DecodePayload(e.Kind, data)
		if decodeErr != nil {
			t.Errorf("DecodePayload(%s): %v", e.Kind, decodeErr)
		}
		checkEqual(t, string(e.Kind)+" payload decoded", decoded, e.Payload)
	}

	none, err := Events(proj, eventState(), nil, at(30))
	if err != nil || none != nil {
		t.Errorf("Events of no event = %v, %v; want nil, nil", none, err)
	}
}

type strayEvent struct{ core.Yielded }

// TestUnknownCoreTypesRefused checks that a core event the mapping cannot map,
// one of a type it does not know included, is refused with an error naming the
// event.
func TestUnknownCoreTypesRefused(t *testing.T) {
	yielded := core.Yielded{Unit: "u6", Approval: "a6", Cause: core.YieldHold}
	twoConflicts := core.Evidence{ConflictCommits: []core.CommitRef{"c1", "c2"}}
	for name, tc := range map[string]struct {
		event core.Event
		want  []string
	}{
		"unknown event type": {strayEvent{yielded}, []string{"event 1", "mapping.strayEvent"}},
		"unknown void reason": {
			core.Voided{Unit: "u1", Approval: "a1", Segment: 7, Reason: "lost", Next: core.NextEnd},
			[]string{"event 1", "core.Voided", `"lost"`},
		},
		"unknown void next": {
			core.Voided{Unit: "u1", Approval: "a1", Segment: 7, Reason: core.VoidAlight, Next: "linger"},
			[]string{"event 1", `"linger"`},
		},
		"unknown yield cause": {core.Yielded{Unit: "u6", Approval: "a6", Cause: "nap"}, []string{"event 1", `"nap"`}},
		"unknown report reason": {
			core.JudgementNeeded{ReportDetail: core.ReportDetail{Unit: "u3", Approval: "a3", Number: 5, Reason: "hunch"}},
			[]string{"event 1", `"hunch"`},
		},
		"voided segment not in the state": {
			core.Voided{Unit: "u1", Approval: "a1", Segment: 99, Reason: core.VoidAlight, Next: core.NextEnd},
			[]string{"event 1", "segment 99"},
		},
		"landed segment not in the state": {
			core.Landed{Unit: "u2", Approval: "a2", Segment: 98, Base: "b", Tip: "t"},
			[]string{"event 1", "segment 98"},
		},
		"two conflict commits": {
			core.AuthorNeeded{ReportDetail: core.ReportDetail{Unit: "u4", Approval: "a4", Number: 4, Reason: core.ReasonReplayConflict, Evidence: twoConflicts}},
			[]string{"event 1", "core.AuthorNeeded", "conflict commits"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Events(proj, eventState(), []core.Event{yielded, tc.event}, at(30))
			for _, want := range tc.want {
				if err == nil || !strings.Contains(err.Error(), want) {
					t.Errorf("Events error %v does not name %s", err, want)
				}
			}
		})
	}
}
