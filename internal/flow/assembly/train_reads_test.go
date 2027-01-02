package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

// TestTrainReadEnumsTotal checks that every enumeration the train reads
// convert maps both ways with equal texts, every port and every train constant
// included.
func TestTrainReadEnumsTotal(t *testing.T) {
	t.Parallel()
	t.Run("event kind", func(t *testing.T) {
		checkTrainEnum(t, trainEventKinds, port.TrainEventKind("").Values(), []train.EventKind{
			train.EventBoarded, train.EventVoided, train.EventLanded, train.EventNeedsAuthor, train.EventNeedsJudgement,
			train.EventYielded, train.EventTargetBroken, train.EventTargetRecovered, train.EventLandedContentGone,
			train.EventSandboxUnusable,
		})
	})
	t.Run("void reason", func(t *testing.T) {
		checkTrainEnum(t, trainVoidReasons, port.VoidReason("").Values(), []train.VoidReason{
			train.VoidCascaded, train.VoidDisplacedByUrgent, train.VoidYieldedToPriority, train.VoidTargetChanged,
			train.VoidBranchChanged, train.VoidWaivedLandingRejected, train.VoidDependencyUnmet, train.VoidUrgentRebuild,
			train.VoidAnswered, train.VoidFailureDeadline, train.VoidCheckRequestClosed, train.VoidTargetMissing,
			train.VoidAlighted,
		})
	})
	t.Run("report reason", func(t *testing.T) {
		checkTrainEnum(t, trainReportReasons, port.ReportReason("").Values(), []train.ReportReason{
			train.ReasonReplayConflict, train.ReasonBasicCheckFailed, train.ReasonCheckFailedRelated,
			train.ReasonCheckFailedUnrelated, train.ReasonCheckNotRetryable, train.ReasonRetryLimit,
			train.ReasonLandingRejected, train.ReasonContentOnBase, train.ReasonLocalStepFailures,
			train.ReasonCheckRequestClosed, train.ReasonTargetMissing,
		})
	})
	t.Run("report kind", func(t *testing.T) {
		checkTrainEnum(t, trainReportKinds, port.ReportKind("").Values(),
			[]train.ReportKind{train.ReportNeedsAuthor, train.ReportNeedsJudgement})
		want := map[train.EventKind]train.ReportKind{
			train.EventNeedsAuthor: train.ReportNeedsAuthor, train.EventNeedsJudgement: train.ReportNeedsJudgement,
		}
		if !reflect.DeepEqual(trainReportEvents, want) {
			t.Errorf("report kinds of the events %v, want %v", trainReportEvents, want)
		}
	})
	t.Run("failure class", func(t *testing.T) {
		checkTrainEnum(t, trainFailureClasses, port.FailureClass("").Values(), []train.FailureClass{
			train.FailureTestOrCode, train.FailureCancelled, train.FailureTimeout, train.FailureNotStarted,
		})
	})
	t.Run("entry next", func(t *testing.T) {
		checkTrainEnum(t, trainEntryNexts, port.EntryNext("").Values(),
			[]train.EntryNext{train.NextQueued, train.NextAwaitingAnswer, train.NextEnded})
	})
	t.Run("yield cause", func(t *testing.T) {
		checkTrainEnum(t, trainYieldCauses, port.YieldCause("").Values(),
			[]train.YieldCause{train.YieldHold, train.YieldAlight})
	})
	t.Run("sandbox cause", func(t *testing.T) {
		checkTrainEnum(t, trainSandboxCauses, port.SandboxCause("").Values(),
			[]train.SandboxCause{train.SandboxMountRejected, train.SandboxCredentialsMissing})
	})
	t.Run("entry state", func(t *testing.T) {
		checkTrainEnum(t, trainEntryStates, port.EntryState("").Values(), []train.EntryState{
			train.EntryQueued, train.EntryBuilding, train.EntryOnTrain, train.EntryAwaitingAnswer, train.EntryLanded,
			train.EntryAlighted,
		})
	})
}

// TestTrainFailedCheckFields checks that every field of train's failed check
// has a port field of the same name, Link being the port's URL, so a report
// carries the failed check and test (design-train "给 flow 的事件").
func TestTrainFailedCheckFields(t *testing.T) {
	t.Parallel()
	from, to := reflect.TypeFor[train.FailedCheck](), reflect.TypeFor[port.FailedCheck]()
	for i := range from.NumField() {
		name := from.Field(i).Name
		if name == "Link" {
			name = "URL"
		}
		if _, ok := to.FieldByName(name); !ok {
			t.Errorf("train.FailedCheck.%s has no port field", from.Field(i).Name)
		}
	}
	if from.NumField() != to.NumField() {
		t.Errorf("train.FailedCheck has %d fields, port.FailedCheck %d", from.NumField(), to.NumField())
	}
}

type trainEventCase struct {
	from train.Event
	want port.TrainEvent
}

// trainEventCases returns one event of every kind with every field set.
func trainEventCases(project ids.ProjectID) []trainEventCase {
	at := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	unit, other := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	approval := ids.New[ids.ApprovalID]()
	by := ids.New[ids.RunID]()
	c := func(s string) string { return strings.Repeat(s, 40) }
	entry := &train.EntryRef{ID: "entry-1", Unit: unit, Approval: approval, Target: "main"}
	wantEntry := &port.EntryRef{Unit: unit, Approval: approval, Target: "main"}
	seg := &train.SegmentRef{ID: "seg-1", Base: train.Commit(c("a")), Tip: train.Commit(c("b"))}
	wantSeg := &port.SegmentRef{ID: "seg-1", Base: port.Commit(c("a")), Tip: port.Commit(c("b"))}
	failed := []train.FailedCheck{{
		Name: "unit", Test: "TestX", Link: "https://ci/1", Class: train.FailureTimeout, Retryable: true,
		Files: []string{"a.go"}, FilesKnown: true,
	}}
	wantFailed := []port.FailedCheck{{
		Name: "unit", URL: "https://ci/1", Test: "TestX", Class: port.FailureClassTimeout, Retryable: true,
		Files: []string{"a.go"}, FilesKnown: true,
	}}
	evidence := train.Evidence{
		Base: train.Commit(c("c")), ConflictCommit: train.Commit(c("d")), ConflictFiles: []string{"x.go", "y.go"},
		BasicCheckOutput: "make: failed", FailedChecks: failed, ChangedFiles: []string{"z.go"}, Basis: "base",
		UnlandedInBase: true, NotRestored: true,
	}
	wantEvidence := port.Evidence{
		Base: port.Commit(c("c")), ConflictCommit: port.Commit(c("d")), ConflictFiles: []string{"x.go", "y.go"},
		BasicCheckOutput: "make: failed", FailedChecks: wantFailed, ChangedFiles: []string{"z.go"}, Basis: "base",
		UnlandedInBase: true, NotRestored: true,
	}
	ev := func(seq int64, kind train.EventKind, e *train.EntryRef, s *train.SegmentRef, p train.Payload) train.Event {
		return train.Event{Project: project, Seq: seq, Kind: kind, At: at, Entry: e, Segment: s, Payload: p}
	}
	want := func(seq int64, kind port.TrainEventKind, e *port.EntryRef, s *port.SegmentRef, p port.TrainPayload) port.TrainEvent {
		return port.TrainEvent{Project: project, Seq: seq, Kind: kind, At: at, Entry: e, Segment: s, Payload: p}
	}
	return []trainEventCase{
		{
			ev(1, train.EventBoarded, entry, seg, train.BoardedPayload{Branch: "b", BranchLink: "https://git/b", BasicCheckFailure: "red"}),
			want(1, port.TrainEventBoarded, wantEntry, wantSeg, port.BoardedPayload{Branch: "b", BranchLink: "https://git/b", BasicCheckFailure: "red"}),
		},
		{
			ev(2, train.EventVoided, entry, seg, train.VoidedPayload{Reason: train.VoidAlighted, Next: train.NextAwaitingAnswer}),
			want(2, port.TrainEventVoided, wantEntry, wantSeg, port.VoidedPayload{Reason: port.VoidReasonAlighted, Next: port.EntryNextAwaitingAnswer}),
		},
		{
			ev(3, train.EventLanded, entry, seg, train.LandedPayload{
				CheckRequest: &train.CheckRequestRef{Ref: "cr-1", Link: "https://cr/1"},
				Checks:       []train.CheckRun{{Name: "unit", Link: "https://ci/2", StartedAt: at, EndedAt: at.Add(time.Minute)}},
				Waiver:       &train.Waiver{Reason: "flaky", By: by, Report: 9, Evidence: evidence},
				AsLanded:     true, Base: train.Commit(c("e")),
			}),
			want(3, port.TrainEventLanded, wantEntry, wantSeg, port.LandedPayload{
				CheckRequest: &port.CheckRequestRef{Ref: "cr-1", URL: "https://cr/1"},
				Checks:       []port.CheckRun{{Name: "unit", URL: "https://ci/2", StartedAt: at, EndedAt: at.Add(time.Minute)}},
				Waiver:       &port.Waiver{Reason: "flaky", By: by, Report: 9, Evidence: wantEvidence},
				AsLanded:     true, Base: port.Commit(c("e")),
			}),
		},
		{
			ev(4, train.EventNeedsAuthor, entry, seg, train.ReportPayload{
				Report: 5, Reason: train.ReasonReplayConflict, Evidence: evidence, CanRetry: true, CanWaive: true,
			}),
			want(4, port.TrainEventNeedsAuthor, wantEntry, wantSeg, port.ReportPayload{
				Report: 5, ReportKind: port.ReportKindNeedsAuthor, Reason: port.ReportReasonReplayConflict,
				Evidence: wantEvidence, CanRetry: true, CanWaive: true,
			}),
		},
		{
			ev(5, train.EventNeedsJudgement, entry, nil, train.ReportPayload{Report: 6, Reason: train.ReasonRetryLimit}),
			want(5, port.TrainEventNeedsJudgement, wantEntry, nil, port.ReportPayload{
				Report: 6, ReportKind: port.ReportKindNeedsJudgement, Reason: port.ReportReasonRetryLimit,
			}),
		},
		{
			ev(6, train.EventYielded, entry, nil, train.YieldedPayload{Cause: train.YieldHold, NotRestored: true}),
			want(6, port.TrainEventYielded, wantEntry, nil, port.YieldedPayload{Cause: port.YieldCauseHold, NotRestored: true}),
		},
		{
			ev(7, train.EventTargetBroken, nil, nil, train.TargetBrokenPayload{
				Target: "main", FailedChecks: failed, FailedCommit: train.Commit(c("f")), LastPassed: train.Commit(c("a")),
				LandedSince: []ids.ItemID{unit, other}, Continued: true,
			}),
			want(7, port.TrainEventTargetBroken, nil, nil, port.TargetBrokenPayload{
				Target: "main", FailedChecks: wantFailed, FailedCommit: port.Commit(c("f")), LastPassed: port.Commit(c("a")),
				LandedSince: []ids.ItemID{unit, other}, Continued: true,
			}),
		},
		{
			ev(8, train.EventTargetRecovered, nil, nil, train.TargetRecoveredPayload{
				Target: "main", PassedCommit: train.Commit(c("a")), LandedDuring: []ids.ItemID{other},
			}),
			want(8, port.TrainEventTargetRecovered, nil, nil, port.TargetRecoveredPayload{
				Target: "main", PassedCommit: port.Commit(c("a")), LandedDuring: []ids.ItemID{other},
			}),
		},
		{
			ev(9, train.EventLandedContentGone, nil, nil, train.LandedContentGonePayload{
				Target: "main", OldTip: train.Commit(c("a")), NewTip: train.Commit(c("b")),
				Units: []train.GoneUnit{{Unit: unit, Approval: approval, LandedTip: train.Commit(c("c")), AsLanded: true}},
			}),
			want(9, port.TrainEventLandedContentGone, nil, nil, port.LandedContentGonePayload{
				Target: "main", OldTip: port.Commit(c("a")), NewTip: port.Commit(c("b")),
				Units: []port.GoneUnit{{Unit: unit, Approval: approval, LandedTip: port.Commit(c("c")), AsLanded: true}},
			}),
		},
		{
			ev(10, train.EventSandboxUnusable, nil, nil, train.SandboxUnusablePayload{
				Cause: train.SandboxCredentialsMissing, Directory: "/srv/p", Credentials: []string{"NPM_TOKEN"},
			}),
			want(10, port.TrainEventSandboxUnusable, nil, nil, port.SandboxUnusablePayload{
				Cause: port.SandboxCauseCredentialsMissing, Directory: "/srv/p", Credentials: []string{"NPM_TOKEN"},
			}),
		},
	}
}

// TestTrainEvents checks that every kind of event reaches the port with every
// field and its payload of the same kind, and that the read position and the
// caller's transaction reach train.
func TestTrainEvents(t *testing.T) {
	t.Parallel()
	project := ids.New[ids.ProjectID]()
	cases := trainEventCases(project)
	var events []train.Event
	var want []port.TrainEvent
	for _, c := range cases {
		events = append(events, c.from)
		want = append(want, c.want)
	}
	tx := &gorm.DB{}
	var gotTx *gorm.DB
	fake := &traintest.Fake{ReadEventsFunc: func(_ context.Context, tx *gorm.DB, _ ids.ProjectID, _ int64, _ int) ([]train.Event, error) {
		gotTx = tx
		return events, nil
	}}
	tr := NewTrain(fake, fake)

	got, err := tr.Events(t.Context(), tx, project, 41, 100)
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Events:\n got %+v\nwant %+v", got, want)
	}
	if gotTx != tx {
		t.Errorf("train got tx %p, want the caller's %p", gotTx, tx)
	}
	checkTrainCalls(t, fake, traintest.Call{Method: "ReadEvents", Args: []any{project, int64(41), 100}})

	var evs []any
	var payloads [][]any
	for _, e := range want {
		evs = append(evs, e)
	}
	checkAgentFieldsSet(t, evs...)
	byType := map[reflect.Type][]any{}
	for _, e := range want {
		byType[reflect.TypeOf(e.Payload)] = append(byType[reflect.TypeOf(e.Payload)], e.Payload)
	}
	if len(byType) != 9 {
		t.Errorf("the cases hold %d payload types, want 9", len(byType))
	}
	for _, ps := range byType {
		payloads = append(payloads, ps)
	}
	for _, ps := range payloads {
		checkAgentFieldsSet(t, ps...)
	}
	for _, e := range want {
		if e.Payload.Kind() != e.Kind {
			t.Errorf("event %d: payload kind %q, event kind %q", e.Seq, e.Payload.Kind(), e.Kind)
		}
	}
	checkAgentFieldsSet(t, *want[0].Entry)
	checkAgentFieldsSet(t, *want[0].Segment)
	w := want[2].Payload.(port.LandedPayload)
	checkAgentFieldsSet(t, *w.CheckRequest)
	checkAgentFieldsSet(t, w.Checks[0])
	checkAgentFieldsSet(t, *w.Waiver)
	checkAgentFieldsSet(t, w.Waiver.Evidence)
	checkAgentFieldsSet(t, w.Waiver.Evidence.FailedChecks[0])
	checkAgentFieldsSet(t, want[8].Payload.(port.LandedContentGonePayload).Units[0])
}

// TestTrainEventsNoAliasAndEmpty checks that the lists of an event are copies
// and that a nil list stays nil and an empty one stays empty.
func TestTrainEventsNoAliasAndEmpty(t *testing.T) {
	t.Parallel()
	project := ids.New[ids.ProjectID]()
	files := []string{"a.go"}
	events := []train.Event{
		{Project: project, Seq: 1, Kind: train.EventNeedsAuthor, Payload: train.ReportPayload{
			Reason: train.ReasonReplayConflict, Evidence: train.Evidence{ConflictFiles: files},
		}},
		{Project: project, Seq: 2, Kind: train.EventTargetRecovered, Payload: train.TargetRecoveredPayload{
			LandedDuring: []ids.ItemID{},
		}},
		{Project: project, Seq: 3, Kind: train.EventTargetRecovered, Payload: train.TargetRecoveredPayload{}},
	}
	fake := &traintest.Fake{ReadEventsFunc: func(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) {
		return events, nil
	}}
	got, err := NewTrain(fake, fake).Events(t.Context(), nil, project, 0, 10)
	if err != nil || len(got) != 3 {
		t.Fatalf("Events = %d events, %v", len(got), err)
	}
	files[0] = "changed.go"
	if f := got[0].Payload.(port.ReportPayload).Evidence.ConflictFiles; len(f) != 1 || f[0] != "a.go" {
		t.Errorf("ConflictFiles = %v, want a copy of [a.go]", f)
	}
	if l := got[1].Payload.(port.TargetRecoveredPayload).LandedDuring; l == nil || len(l) != 0 {
		t.Errorf("empty LandedDuring = %#v, want empty and not nil", l)
	}
	if l := got[2].Payload.(port.TargetRecoveredPayload).LandedDuring; l != nil {
		t.Errorf("nil LandedDuring = %#v, want nil", l)
	}
}

// TestTrainEventsUnknownValues checks that an event the port cannot describe
// fails the read with no events, and that the error text names only the
// category, with no train text or value.
func TestTrainEventsUnknownValues(t *testing.T) {
	t.Parallel()
	project := ids.New[ids.ProjectID]()
	good := train.Event{Project: project, Seq: 1, Kind: train.EventYielded, Payload: train.YieldedPayload{Cause: train.YieldHold}}
	cases := map[string]train.Event{
		"event kind":         {Project: project, Seq: 2, Kind: "teleported", Payload: train.YieldedPayload{Cause: train.YieldHold}},
		"no payload":         {Project: project, Seq: 2, Kind: train.EventYielded},
		"payload of a kind":  {Project: project, Seq: 2, Kind: train.EventLanded, Payload: train.YieldedPayload{Cause: train.YieldHold}},
		"report event kind":  {Project: project, Seq: 2, Kind: train.EventYielded, Payload: train.ReportPayload{Reason: train.ReasonRetryLimit}},
		"yield cause":        {Project: project, Seq: 2, Kind: train.EventYielded, Payload: train.YieldedPayload{Cause: "swap"}},
		"void reason":        {Project: project, Seq: 2, Kind: train.EventVoided, Payload: train.VoidedPayload{Reason: "odd", Next: train.NextEnded}},
		"void next":          {Project: project, Seq: 2, Kind: train.EventVoided, Payload: train.VoidedPayload{Reason: train.VoidAnswered, Next: "odd"}},
		"report reason":      {Project: project, Seq: 2, Kind: train.EventNeedsAuthor, Payload: train.ReportPayload{Reason: "odd"}},
		"failure class":      {Project: project, Seq: 2, Kind: train.EventTargetBroken, Payload: train.TargetBrokenPayload{FailedChecks: []train.FailedCheck{{Class: "odd"}}}},
		"sandbox cause":      {Project: project, Seq: 2, Kind: train.EventSandboxUnusable, Payload: train.SandboxUnusablePayload{Cause: "odd"}},
		"evidence in waiver": {Project: project, Seq: 2, Kind: train.EventLanded, Payload: train.LandedPayload{Waiver: &train.Waiver{Evidence: train.Evidence{FailedChecks: []train.FailedCheck{{Class: "odd"}}}}}},
	}
	categories := map[string]string{
		"event kind": "train event kind", "no payload": "payload for the event kind",
		"payload of a kind": "payload for the event kind", "report event kind": "report kind",
		"yield cause": "yield cause", "void reason": "void reason", "void next": "entry next",
		"report reason": "report reason", "failure class": "failure class", "sandbox cause": "sandbox cause",
		"evidence in waiver": "failure class",
	}
	for name, bad := range cases {
		t.Run(name, func(t *testing.T) {
			fake := &traintest.Fake{ReadEventsFunc: func(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) {
				return []train.Event{good, bad}, nil
			}}
			got, err := NewTrain(fake, fake).Events(t.Context(), nil, project, 0, 10)
			if err == nil || got != nil {
				t.Fatalf("Events = %+v, %v; want no events and an error", got, err)
			}
			if want := "flow train adapter: train returned an unknown " + categories[name]; err.Error() != want {
				t.Errorf("error text %q, want %q naming only the category", err, want)
			}
		})
	}
}

// TestTrainTargetBranches checks that every target branch of train's view
// reaches the port with every field, the view's own fields dropped.
func TestTrainTargetBranches(t *testing.T) {
	t.Parallel()
	project := ids.New[ids.ProjectID]()
	since := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	c := func(s string) string { return strings.Repeat(s, 40) }
	tx := &gorm.DB{}
	var gotTx *gorm.DB
	fake := &traintest.Fake{TrainViewFunc: func(_ context.Context, tx *gorm.DB, _ ids.ProjectID) (train.TrainView, error) {
		gotTx = tx
		return train.TrainView{Project: project, Paused: true, Branches: []train.BranchView{
			{
				Target: "main", Tip: train.Commit(c("a")), Exists: true, Broken: true, FailedCommit: train.Commit(c("b")),
				LastPassed: train.Commit(c("c")), BrokenSince: since, NextBase: train.Commit(c("d")),
				Train: []train.SegmentView{{}}, Entries: []train.EntryView{{}},
			},
			{Target: "gone"},
		}}, nil
	}}
	want := []port.TargetBranchState{
		{
			Target: "main", Exists: true, Tip: port.Commit(c("a")), Broken: true, FailedCommit: port.Commit(c("b")),
			LastPassed: port.Commit(c("c")), BrokenSince: since,
		},
		{Target: "gone"},
	}
	checkAgentFieldsSet(t, want[0])
	got, err := NewTrain(fake, fake).TargetBranches(t.Context(), tx, project)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("TargetBranches = %+v, %v; want %+v", got, err, want)
	}
	if gotTx != tx {
		t.Errorf("train got tx %p, want the caller's %p", gotTx, tx)
	}
	checkTrainCalls(t, fake, traintest.Call{Method: "TrainView", Args: []any{project}})

	empty := &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
		return train.TrainView{}, nil
	}}
	if got, err := NewTrain(empty, empty).TargetBranches(t.Context(), nil, project); err != nil || len(got) != 0 {
		t.Errorf("TargetBranches of a project without branches = %+v, %v; want none", got, err)
	}
}

// TestTrainEntry checks that a unit's entry reaches the port with every field,
// its open report number or 0.
func TestTrainEntry(t *testing.T) {
	t.Parallel()
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	approval := ids.New[ids.ApprovalID]()
	since := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	detail := train.EntryDetail{
		EntryView: train.EntryView{
			ID: "entry-1", Unit: unit, Approval: approval, Target: "main", State: train.EntryAwaitingAnswer,
			StateSince: since, Held: true, OpenReport: &train.ReportView{Number: 12}, Segment: "seg-2",
		},
		Segments: []train.SegmentView{{}},
	}
	tx := &gorm.DB{}
	var gotTx *gorm.DB
	fake := &traintest.Fake{EntryFunc: func(_ context.Context, tx *gorm.DB, _ ids.ProjectID, _ ids.ItemID) (train.EntryDetail, error) {
		gotTx = tx
		return detail, nil
	}}
	tr := NewTrain(fake, fake)
	want := port.TrainEntry{
		Unit: unit, Approval: approval, Target: "main", State: port.EntryStateAwaitingAnswer, StateSince: since,
		Held: true, OpenReport: 12, Segment: "seg-2",
	}
	checkAgentFieldsSet(t, want)
	if got, err := tr.Entry(t.Context(), tx, project, unit); err != nil || got != want {
		t.Errorf("Entry = %+v, %v; want %+v", got, err, want)
	}
	if gotTx != tx {
		t.Errorf("train got tx %p, want the caller's %p", gotTx, tx)
	}
	detail.OpenReport, detail.State = nil, train.EntryLanded
	want.OpenReport, want.State = 0, port.EntryStateLanded
	if got, err := tr.Entry(t.Context(), nil, project, unit); err != nil || got != want {
		t.Errorf("Entry without an open report = %+v, %v; want %+v", got, err, want)
	}
	detail.State = "odd"
	if got, err := tr.Entry(t.Context(), nil, project, unit); err == nil || got != (port.TrainEntry{}) ||
		err.Error() != "flow train adapter: train returned an unknown entry state" {
		t.Errorf("Entry in an unknown state = %+v, %v; want an error naming only the category", got, err)
	}
	checkTrainCalls(t, fake,
		traintest.Call{Method: "Entry", Args: []any{project, unit}},
		traintest.Call{Method: "Entry", Args: []any{project, unit}},
		traintest.Call{Method: "Entry", Args: []any{project, unit}},
	)
}

// TestTrainParams checks that a project's parameters reach the port with every
// field, read in the caller's transaction with the credential names copied,
// and that train's error comes back as the port's with no parameters.
func TestTrainParams(t *testing.T) {
	t.Parallel()
	project := ids.New[ids.ProjectID]()
	params := train.Params{
		BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN"}, MaxSegments: 4,
		CheckPollInterval: 30 * time.Second, MaxCheckRetries: 1, MaxLocalFailures: 2, StepTimeout: 10 * time.Minute,
		FailureDeadline: 20 * time.Minute,
	}
	tx := &gorm.DB{}
	var gotTx *gorm.DB
	fake := &traintest.Fake{ParamsFunc: func(_ context.Context, tx *gorm.DB, _ ids.ProjectID) (train.Params, error) {
		gotTx = tx
		return params, nil
	}}
	want := port.TrainParams{
		BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN"}, MaxSegments: 4,
		CheckPollInterval: 30 * time.Second, MaxCheckRetries: 1, MaxLocalFailures: 2, StepTimeout: 10 * time.Minute,
		FailureDeadline: 20 * time.Minute,
	}
	checkAgentFieldsSet(t, want)
	got, err := NewTrain(fake, fake).Params(t.Context(), tx, project)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("Params = %+v, %v; want %+v", got, err, want)
	}
	if gotTx != tx {
		t.Errorf("train got tx %p, want the caller's %p", gotTx, tx)
	}
	params.BuildCredentials[0] = "OTHER"
	if len(got.BuildCredentials) == 1 && got.BuildCredentials[0] != "NPM_TOKEN" {
		t.Errorf("Params shares train's credential list: %v", got.BuildCredentials)
	}
	checkTrainCalls(t, fake, traintest.Call{Method: "Params", Args: []any{project}})

	failing := &traintest.Fake{ParamsFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.Params, error) {
		return train.DefaultParams(), train.ErrProjectUnknown
	}}
	got, err = NewTrain(failing, failing).Params(t.Context(), nil, project)
	checkTrainErr(t, "Params", err, port.ErrProjectUnknown)
	if !reflect.DeepEqual(got, port.TrainParams{}) {
		t.Errorf("Params with an error = %+v, want none", got)
	}
}

// TestTrainReadErrors checks that the errors of the three reads come back as
// the port's, with no event, branch or entry.
func TestTrainReadErrors(t *testing.T) {
	t.Parallel()
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	fake := &traintest.Fake{
		ReadEventsFunc: func(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]train.Event, error) {
			return []train.Event{{Seq: 1}}, fmt.Errorf("%w: limit 0 at /srv/train", train.ErrInvalidRequest)
		},
		TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
			return train.TrainView{Branches: []train.BranchView{{}}}, train.ErrProjectUnknown
		},
		EntryFunc: func(context.Context, *gorm.DB, ids.ProjectID, ids.ItemID) (train.EntryDetail, error) {
			return train.EntryDetail{}, train.ErrUnitNotSubmitted
		},
	}
	tr := NewTrain(fake, fake)
	events, err := tr.Events(t.Context(), nil, project, 0, 0)
	checkTrainErr(t, "Events", err, port.ErrInvalidRequest)
	if events != nil || (err != nil && strings.Contains(err.Error(), "/srv")) {
		t.Errorf("Events = %+v, %v; want no events and no host path", events, err)
	}
	branches, err := tr.TargetBranches(t.Context(), nil, project)
	checkTrainErr(t, "TargetBranches", err, port.ErrProjectUnknown)
	if branches != nil {
		t.Errorf("TargetBranches = %+v, want none", branches)
	}
	entry, err := tr.Entry(t.Context(), nil, project, unit)
	checkTrainErr(t, "Entry", err, port.ErrUnitNotSubmitted)
	if entry != (port.TrainEntry{}) {
		t.Errorf("Entry = %+v, want none", entry)
	}

	other := &traintest.Fake{EntryFunc: func(context.Context, *gorm.DB, ids.ProjectID, ids.ItemID) (train.EntryDetail, error) {
		return train.EntryDetail{}, context.Canceled
	}}
	if _, err := NewTrain(other, other).Entry(t.Context(), nil, project, unit); !errors.Is(err, context.Canceled) {
		t.Errorf("Entry error = %v, want context.Canceled kept", err)
	}
}
