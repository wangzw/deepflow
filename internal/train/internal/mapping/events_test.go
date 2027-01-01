package mapping

import (
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// eventState holds entries 1 to 7 of units u1 to u7 with approvals a1 to a7,
// then two later entries of u6, one with its approval and one with another.
func eventState() core.State {
	var entries []core.BoardingEntry
	for seq := core.SequenceNumber(1); seq <= 7; seq++ {
		n := strconv.Itoa(int(seq))
		entries = append(entries, core.BoardingEntry{Sequence: seq, Unit: core.UnitRef("u" + n), Approval: core.ApprovalRef("a" + n)})
	}
	return core.State{
		Branch: core.TargetBranch{Name: "main"},
		Entries: append(entries,
			core.BoardingEntry{Sequence: 11, Unit: "u6", Approval: "a6"}, core.BoardingEntry{Sequence: 12, Unit: "u6", Approval: "a9"}),
		Segments: []core.Segment{
			{ID: 7, Entry: 1, Base: "base-7", Tip: "tip-7", Status: core.SegmentVoided, VoidReason: core.VoidExternalChange},
			{ID: 8, Entry: 2, Base: "base-8", Tip: "tip-8", Status: core.SegmentLanded, Waiver: &core.Waiver{Reason: "flaky", By: "run-1"}},
			{ID: 9, Entry: 3, Base: "tip-8", Tip: "tip-9", Status: core.SegmentAwaitingCheck},
			{ID: 10, Entry: 5, Base: "base-10", Tip: "tip-10", Status: core.SegmentLanded},
		},
		Reports: []core.TrainReport{
			{Number: 3, Entry: 2, Reason: core.ReasonCheckFailedUnclear, Evidence: core.Evidence{Base: "base-8", Basis: "flaky", Waivable: true}},
			{Number: 4, Entry: 4, Reason: core.ReasonReplayConflict},
			{Number: 5, Entry: 3, Reason: core.ReasonCheckFailedUnclear},
		},
	}
}

func entryOf(n string, seq int64) *train.EntryRef {
	return &train.EntryRef{ID: store.EntryIDOf(seq), Unit: ids.ItemID("u" + n), Approval: ids.ApprovalID("a" + n), Target: "main"}
}

// TestEventsMapped checks that each core event becomes the contract's event
// with its envelope and a payload train.DecodePayload accepts: an event of a
// boarding entry with the entry's id, the target-branch and project events
// without an entry.
func TestEventsMapped(t *testing.T) {
	conflict := core.Evidence{Base: "base-4", ConflictCommits: []core.CommitRef{"conflict"}, ConflictFiles: []string{"a.go"}, Retryable: true}
	failure := core.Evidence{
		Base: "tip-8",
		Failures: []core.CheckFailure{{
			Check: "unit", Test: "TestRace", Link: "https://host/log/1", Class: core.FailureTestOrCode, Retryable: true,
			Files: []string{"b.go"}, FilesKnown: true,
		}},
		ChangedFiles: []string{"b.go"}, Basis: "basis", Retryable: true, Waivable: true, NotRestored: true,
	}
	events := []core.Event{
		core.Boarded{Unit: "u3", Approval: "a3", Segment: 9, Base: "tip-8", Tip: "tip-9", Branch: "train/main/9", BasicCheckFailure: "lint: base"},
		core.Voided{Unit: "u1", Approval: "a1", Segment: 7, Reason: core.VoidExternalChange, Next: core.NextRequeue},
		core.Landed{
			Unit: "u2", Approval: "a2", Segment: 8, Base: "base-8", Tip: "tip-8", CheckRequest: "cr-8", CheckRequestLink: "https://host/cr/8",
			Checks: []core.Check{{Ref: "unit", Link: "https://host/check/1", Started: at(1), Finished: at(2)}},
			Waiver: &core.Waiver{Reason: "flaky", By: "run-1", Report: 3},
		},
		core.Landed{Unit: "u5", Approval: "a5", Segment: 10, Base: "base-10", Tip: "tip-10"},
		core.Landed{Unit: "u7", Approval: "a7", Base: "base-7l", AsLanded: true},
		core.AuthorNeeded{ReportDetail: core.ReportDetail{Unit: "u4", Approval: "a4", Number: 4, Reason: core.ReasonReplayConflict, Evidence: conflict}},
		core.JudgementNeeded{ReportDetail: core.ReportDetail{Unit: "u3", Approval: "a3", Number: 5, Reason: core.ReasonCheckFailedUnclear, Evidence: failure}},
		core.Yielded{Unit: "u6", Approval: "a6", Cause: core.YieldHold, NotRestored: true},
		core.TargetBroken{
			Failures:     []core.CheckFailure{{Check: "unit", Link: "https://host/log/2", Class: core.FailureTimeout, Retryable: true}},
			FailedCommit: "tip-9", LastPassed: "tip-8", LandedSince: []core.UnitRef{"u2", "u5"}, Continued: true,
		},
		core.TargetRecovered{PassedCommit: "tip-10", LandedDuring: []core.UnitRef{"u5"}},
		core.LandedContentGone{OldTip: "tip-10", NewTip: "tip-8", Units: []core.GoneUnit{
			{Entry: 5, Unit: "u5", Approval: "a5", LandedTip: "tip-10"}, {Entry: 7, Unit: "u7", Approval: "a7", LandedTip: "base-7l", AsLanded: true},
		}},
		core.SandboxUnusable{Cause: core.BlockMountRefused, Directory: "/srv/cache"},
		core.SandboxUnusable{Cause: core.BlockCredentialsMissing, Credentials: []string{"registry-login"}},
	}
	want := []train.Event{
		{
			Project: proj, Kind: train.EventBoarded, At: at(30), Entry: entryOf("3", 3),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(9), Base: "tip-8", Tip: "tip-9"},
			Payload: train.BoardedPayload{Branch: "train/main/9", BasicCheckFailure: "lint: base"},
		},
		{
			Project: proj, Kind: train.EventVoided, At: at(30), Entry: entryOf("1", 1),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(7), Base: "base-7", Tip: "tip-7"},
			Payload: train.VoidedPayload{Reason: train.VoidTargetChanged, Next: train.NextQueued},
		},
		{
			Project: proj, Kind: train.EventLanded, At: at(30), Entry: entryOf("2", 2),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(8), Base: "base-8", Tip: "tip-8"},
			Payload: train.LandedPayload{
				CheckRequest: &train.CheckRequestRef{Ref: "cr-8", Link: "https://host/cr/8"},
				Checks:       []train.CheckRun{{Name: "unit", Link: "https://host/check/1", StartedAt: at(1), EndedAt: at(2)}},
				Waiver:       &train.Waiver{Reason: "flaky", By: "run-1", Report: 3, Evidence: train.Evidence{Base: "base-8", Basis: "flaky"}},
			},
		},
		{
			Project: proj, Kind: train.EventLanded, At: at(30), Entry: entryOf("5", 5),
			Segment: &train.SegmentRef{ID: store.SegmentIDOf(10), Base: "base-10", Tip: "tip-10"},
			Payload: train.LandedPayload{},
		},
		{
			Project: proj, Kind: train.EventLanded, At: at(30), Entry: entryOf("7", 7),
			Payload: train.LandedPayload{AsLanded: true, Base: "base-7l"},
		},
		{
			Project: proj, Kind: train.EventNeedsAuthor, At: at(30), Entry: entryOf("4", 4),
			Payload: train.ReportPayload{
				Report: 4, Reason: train.ReasonReplayConflict, CanRetry: true,
				Evidence: train.Evidence{Base: "base-4", ConflictCommit: "conflict", ConflictFiles: []string{"a.go"}},
			},
		},
		{
			Project: proj, Kind: train.EventNeedsJudgement, At: at(30), Entry: entryOf("3", 3),
			Payload: train.ReportPayload{
				Report: 5, Reason: train.ReasonCheckFailedUnrelated, CanRetry: true, CanWaive: true,
				Evidence: train.Evidence{
					Base: "tip-8",
					FailedChecks: []train.FailedCheck{{
						Name: "unit", Test: "TestRace", Link: "https://host/log/1", Class: train.FailureTestOrCode, Retryable: true,
						Files: []string{"b.go"}, FilesKnown: true,
					}},
					ChangedFiles: []string{"b.go"}, Basis: "basis", NotRestored: true,
				},
			},
		},
		{
			Project: proj, Kind: train.EventYielded, At: at(30), Entry: entryOf("6", 11),
			Payload: train.YieldedPayload{Cause: train.YieldHold, NotRestored: true},
		},
		{Project: proj, Kind: train.EventTargetBroken, At: at(30), Payload: train.TargetBrokenPayload{
			Target:       "main",
			FailedChecks: []train.FailedCheck{{Name: "unit", Link: "https://host/log/2", Class: train.FailureTimeout, Retryable: true}},
			FailedCommit: "tip-9", LastPassed: "tip-8", LandedSince: []ids.ItemID{"u2", "u5"}, Continued: true,
		}},
		{Project: proj, Kind: train.EventTargetRecovered, At: at(30), Payload: train.TargetRecoveredPayload{
			Target: "main", PassedCommit: "tip-10", LandedDuring: []ids.ItemID{"u5"},
		}},
		{Project: proj, Kind: train.EventLandedContentGone, At: at(30), Payload: train.LandedContentGonePayload{
			Target: "main", OldTip: "tip-10", NewTip: "tip-8", Units: []train.GoneUnit{
				{Unit: "u5", Approval: "a5", LandedTip: "tip-10"}, {Unit: "u7", Approval: "a7", LandedTip: "base-7l", AsLanded: true},
			},
		}},
		{Project: proj, Kind: train.EventSandboxUnusable, At: at(30), Payload: train.SandboxUnusablePayload{
			Cause: train.SandboxMountRejected, Directory: "/srv/cache",
		}},
		{Project: proj, Kind: train.EventSandboxUnusable, At: at(30), Payload: train.SandboxUnusablePayload{
			Cause: train.SandboxCredentialsMissing, Credentials: []string{"registry-login"},
		}},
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
	checkEnum(t, sandboxCauses, []pair[core.BlockCause, train.SandboxCause]{
		{core.BlockMountRefused, train.SandboxMountRejected},
		{core.BlockCredentialsMissing, train.SandboxCredentialsMissing},
	})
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
		"report not in the state": {
			core.AuthorNeeded{ReportDetail: core.ReportDetail{Unit: "u4", Approval: "a4", Number: 97, Reason: core.ReasonReplayConflict}},
			[]string{"event 1", "report 97"},
		},
		"waived report not in the state": {
			core.Landed{Unit: "u2", Approval: "a2", Segment: 8, Base: "b", Tip: "t", Waiver: &core.Waiver{Reason: "r", By: "run", Report: 96}},
			[]string{"event 1", "report 96"},
		},
		"entry ended as landed not in the state": {
			core.Landed{Unit: "u8", Approval: "a8", Base: "b", AsLanded: true},
			[]string{"event 1", "u8"},
		},
		"unknown sandbox cause": {core.SandboxUnusable{Cause: core.BlockBackend}, []string{"event 1", `"backend"`}},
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
