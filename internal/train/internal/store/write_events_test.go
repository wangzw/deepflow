package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// appendEvents appends events to the project's log and keeps what
// AppendEvents returned in got.
func appendEvents(s *Store, project ids.ProjectID, events []train.Event, got *[]train.Event) writeFn {
	return func(ctx context.Context, tx *gorm.DB) error {
		var err error
		*got, err = s.AppendEvents(ctx, tx, project, events)
		return err
	}
}

func readEvents(t *testing.T, s *Store, ctx context.Context, project ids.ProjectID) []train.Event {
	t.Helper()
	got, err := s.Events(ctx, nil, project, 0, 100)
	if err != nil {
		t.Fatalf("Events(%s): %v", project, err)
	}
	return got
}

var (
	eventEntry   = &train.EntryRef{Unit: "unit-a", Approval: "approval-1", Target: "main"}
	eventSegment = &train.SegmentRef{ID: SegmentIDOf(4), Base: "base", Tip: "tip"}
)

func boardedEvent(at time.Time) train.Event {
	return train.Event{
		Kind: train.EventBoarded, At: at, Entry: eventEntry, Segment: eventSegment,
		Payload: train.BoardedPayload{Branch: "train/main/4", BranchLink: "https://git/train/main/4"},
	}
}

func yieldedEvent(at time.Time) train.Event {
	return train.Event{Kind: train.EventYielded, At: at, Entry: eventEntry, Payload: train.YieldedPayload{Cause: train.YieldHold}}
}

// numbered returns events with Project set to project and Seq numbered from
// first.
func numbered(project ids.ProjectID, first int64, events ...train.Event) []train.Event {
	out := make([]train.Event, len(events))
	for i, e := range events {
		e.Project, e.Seq = project, first+int64(i)
		out[i] = e
	}
	return out
}

// TestAppendEventsNumbering checks that AppendEvents numbers a project's
// events consecutively from its counter in the order given, ignoring the
// Project and Seq given, moves the counter past them, returns them numbered
// and leaves other projects and tenants alone; and that appending none
// changes nothing.
func TestAppendEventsNumbering(t *testing.T) {
	s, tn := openSeqStore(t)
	broken := train.Event{
		Kind: train.EventTargetBroken, At: minutes(3),
		Payload: train.TargetBrokenPayload{Target: "main", FailedCommit: "bad", LandedSince: []ids.ItemID{"unit-b"}},
	}
	first := []train.Event{boardedEvent(minutes(1)), yieldedEvent(minutes(2)), broken}
	first[0].Project, first[0].Seq, first[2].Seq = projB, 9, 1
	var got []train.Event
	mustCommit(t, s, tn.first, appendEvents(s, projA, first, &got))
	checkRecord(t, "first events", got, numbered(projA, 1, first...))

	sandbox := train.Event{
		Kind: train.EventSandboxUnusable, At: minutes(4),
		Payload: train.SandboxUnusablePayload{Cause: train.SandboxCredentialsMissing, Credentials: []string{"NPM_KEY"}},
	}
	mustCommit(t, s, tn.first, appendEvents(s, projB, []train.Event{sandbox}, &got))
	checkRecord(t, "other project's event", got, numbered(projB, 1, sandbox))

	mustCommit(t, s, tn.first, func(ctx context.Context, tx *gorm.DB) error {
		return s.AdvanceCounters(ctx, tx, projA, Counters{NextEntrySeq: 1, NextReportNumber: 1, NextSegmentNumber: 1, NextEventSeq: 10})
	})
	asLanded := train.Event{Kind: train.EventLanded, At: minutes(5), Entry: eventEntry, Payload: train.LandedPayload{AsLanded: true, Base: "base"}}
	later := []train.Event{asLanded, yieldedEvent(minutes(6))}
	mustCommit(t, s, tn.first, appendEvents(s, projA, later, &got))
	checkRecord(t, "events after the counter moved", got, numbered(projA, 10, later...))
	mustCommit(t, s, tn.first, appendEvents(s, projA, nil, &got))
	if got != nil {
		t.Errorf("appending no events returned %+v, want none", got)
	}

	want := append(numbered(projA, 1, first...), numbered(projA, 10, later...)...)
	checkRecord(t, "events of the project", readEvents(t, s, tn.first, projA), want)
	checkRecord(t, "events of the other project", readEvents(t, s, tn.first, projB), numbered(projB, 1, sandbox))
	if got := readEvents(t, s, tn.second, projA); len(got) != 0 {
		t.Errorf("events of the other tenant = %+v, want none", got)
	}
	for _, c := range []struct {
		ctx     context.Context
		project ids.ProjectID
		want    int64
	}{{tn.first, projA, 12}, {tn.first, projB, 2}, {tn.second, projA, 1}} {
		if got := readProject(t, s, c.ctx, c.project).Counters.NextEventSeq; got != c.want {
			t.Errorf("next event number of %s = %d, want %d", c.project, got, c.want)
		}
	}
}

// TestAppendEventsValidate checks that AppendEvents refuses a call with an
// invalid event with ErrInvalid naming the event's field and appends none of
// its events, and accepts the events that need no entry or segment reference
// without one.
func TestAppendEventsValidate(t *testing.T) {
	s, tn := openSeqStore(t)
	event := func(e train.Event, change func(*train.Event)) train.Event {
		if e.Entry != nil {
			ref := *e.Entry
			e.Entry = &ref
		}
		if e.Segment != nil {
			ref := *e.Segment
			e.Segment = &ref
		}
		change(&e)
		return e
	}
	yielded, boarded := yieldedEvent(minutes(1)), boardedEvent(minutes(1))
	for _, c := range []struct {
		field string
		event train.Event
	}{
		{"Kind", event(yielded, func(e *train.Event) { e.Kind = "" })},
		{"At", event(yielded, func(e *train.Event) { e.At = time.Time{} })},
		{"Payload", event(yielded, func(e *train.Event) { e.Payload = nil })},
		{"Payload", event(boarded, func(e *train.Event) { e.Kind = train.EventVoided })},
		{"Payload", event(yielded, func(e *train.Event) { e.Kind = "parked" })},
		{"Payload", event(yielded, func(e *train.Event) { e.Kind, e.Entry = train.EventSandboxUnusable, nil })},
		{"Payload", event(yielded, func(e *train.Event) { e.Payload = &train.YieldedPayload{Cause: train.YieldAlight} })},
		{"Entry", event(yielded, func(e *train.Event) { e.Entry = nil })},
		{"Entry.Unit", event(yielded, func(e *train.Event) { e.Entry.Unit = "" })},
		{"Entry.Approval", event(yielded, func(e *train.Event) { e.Entry.Approval = "" })},
		{"Entry.Target", event(yielded, func(e *train.Event) { e.Entry.Target = "" })},
		{"Entry.Unit", event(boarded, func(e *train.Event) {
			e.Kind, e.Entry, e.Segment = train.EventTargetRecovered, &train.EntryRef{Target: "main"}, nil
			e.Payload = train.TargetRecoveredPayload{Target: "main", PassedCommit: "good"}
		})},
		{"Segment", event(boarded, func(e *train.Event) { e.Segment = nil })},
		{"Segment", event(boarded, func(e *train.Event) { e.Kind, e.Segment, e.Payload = train.EventLanded, nil, train.LandedPayload{} })},
		{"Segment", event(boarded, func(e *train.Event) {
			e.Kind, e.Segment, e.Payload = train.EventVoided, nil, train.VoidedPayload{Reason: train.VoidCascaded, Next: train.NextQueued}
		})},
		{"Segment.ID", event(boarded, func(e *train.Event) { e.Segment.ID = "" })},
		{"Segment.Base", event(boarded, func(e *train.Event) { e.Segment.Base = "" })},
		{"Segment.Tip", event(yielded, func(e *train.Event) { e.Segment = &train.SegmentRef{ID: SegmentIDOf(4), Base: "base"} })},
	} {
		var got []train.Event
		err := commit(t, s, tn.first, appendEvents(s, projA, []train.Event{boarded, c.event}, &got))
		checkRefused(t, "an event without "+c.field, err, ErrInvalid, "events[1]."+c.field)
		if got != nil {
			t.Errorf("refused append of an event without %s returned %+v", c.field, got)
		}
	}
	var got []train.Event
	checkRefused(t, "events without a project", commit(t, s, tn.first, appendEvents(s, "", []train.Event{boarded}, &got)), ErrInvalid, "project")
	if p := readProject(t, s, tn.first, projA); p.Known || len(readEvents(t, s, tn.first, projA)) != 0 {
		t.Errorf("project after the refusals = %+v, with events; want no row and no events", p)
	}
	if got := s.ChangeSeq(); got != 0 {
		t.Errorf("sequence after the refusals = %d, want 0", got)
	}

	needsAuthor := train.Event{
		Kind: train.EventNeedsAuthor, At: minutes(2), Entry: eventEntry,
		Payload: train.ReportPayload{Report: 1, Reason: train.ReasonReplayConflict, Evidence: train.Evidence{ConflictCommit: "c1"}},
	}
	asLanded := train.Event{Kind: train.EventLanded, At: minutes(3), Entry: eventEntry, Payload: train.LandedPayload{AsLanded: true, Base: "base"}}
	gone := train.Event{
		Kind: train.EventLandedContentGone, At: minutes(4),
		Payload: train.LandedContentGonePayload{Target: "main", OldTip: "old", NewTip: "new", Units: []train.GoneUnit{{Unit: "unit-a"}}},
	}
	mustCommit(t, s, tn.first, appendEvents(s, projA, []train.Event{needsAuthor, asLanded, gone}, &got))
	checkRecord(t, "events without the references they need not have", readEvents(t, s, tn.first, projA),
		numbered(projA, 1, needsAuthor, asLanded, gone))
}

// TestAppendEventsAtomicWithRows checks that the events of a Transact commit
// together with its row writes: after a later write fails, neither the rows
// nor the events and their numbers remain, and the numbers are handed out
// again; after a commit all of them are there and the sequence grew by one.
func TestAppendEventsAtomicWithRows(t *testing.T) {
	s, tn := openSeqStore(t)
	entry := testEntry(projA, 1, "unit-a", "main", train.EntryOnTrain)
	segment := testSegment(projA, 4, 1, "main", train.SegmentAwaitingCheck)
	boarded := boardedEvent(minutes(1))
	round := func(last writeFn) writeFn {
		return func(ctx context.Context, tx *gorm.DB) error {
			if err := s.PutEntry(ctx, tx, entry); err != nil {
				return err
			}
			if err := s.PutSegment(ctx, tx, segment); err != nil {
				return err
			}
			got, err := s.AppendEvents(ctx, tx, projA, []train.Event{boarded})
			if err != nil {
				return err
			}
			checkRecord(t, "appended event", got, numbered(projA, 1, boarded))
			inTx, err := s.Events(ctx, tx, projA, 0, 10)
			if err != nil || len(inTx) != 1 {
				t.Errorf("events inside the transaction = %+v, %v; want one", inTx, err)
			}
			if p, err := s.Project(ctx, tx, projA); err != nil || p.Counters.NextEventSeq != 2 {
				t.Errorf("next event number inside the transaction = %d, %v; want 2", p.Counters.NextEventSeq, err)
			}
			return last(ctx, tx)
		}
	}
	second := testEntry(projA, 2, "unit-a", "release", train.EntryQueued)
	err := s.Transact(tn.first, round(putEntry(s, second)))
	if !errors.Is(err, ErrConflict) {
		t.Fatalf("Transact with a failing last write: %v, want ErrConflict", err)
	}
	if p := readProject(t, s, tn.first, projA); p.Known {
		t.Errorf("project after the rollback = %+v, want no row", p)
	}
	entries, err := s.Entries(tn.first, nil, EntryFilter{})
	checkNames(t, "entries after the rollback", entries, err, func(e EntryRecord) string { return short(e.Project, e.Seq) })
	if got := readSegments(t, s, tn.first, projA); len(got) != 0 || len(readEvents(t, s, tn.first, projA)) != 0 {
		t.Errorf("segments after the rollback = %+v, with events; want none", got)
	}
	if got := s.ChangeSeq(); got != 0 {
		t.Errorf("sequence after the rollback = %d, want 0", got)
	}

	if err := s.Transact(tn.first, round(func(context.Context, *gorm.DB) error { return nil })); err != nil {
		t.Fatalf("Transact: %v", err)
	}
	checkRecord(t, "committed events", readEvents(t, s, tn.first, projA), numbered(projA, 1, boarded))
	checkRecord(t, "committed segment", readSegment(t, s, tn.first, projA, 4), segment)
	checkRecord(t, "committed entry", readEntry(t, s, tn.first, projA, 1), entry)
	if got := s.ChangeSeq(); got != 1 {
		t.Errorf("sequence after the commit = %d, want 1", got)
	}
}

// TestEventEntryIDRoundTrip checks that AppendEvents stores the entry id of an
// event and Events reads it back, that an event without one reads back
// without one, and that an id that names no entry is refused with ErrInvalid
// and none of the events appended.
func TestEventEntryIDRoundTrip(t *testing.T) {
	s, tn := openSeqStore(t)
	withID := func(e train.Event, id train.EntryID) train.Event {
		ref := *e.Entry
		ref.ID, e.Entry = id, &ref
		return e
	}
	events := []train.Event{withID(boardedEvent(minutes(1)), EntryIDOf(12)), yieldedEvent(minutes(2))}
	var got []train.Event
	mustCommit(t, s, tn.first, appendEvents(s, projA, events, &got))
	checkRecord(t, "appended events", got, numbered(projA, 1, events...))
	checkRecord(t, "events read", readEvents(t, s, tn.first, projA), numbered(projA, 1, events...))

	for _, id := range []train.EntryID{"0", "012", "-3", " 4", "entry"} {
		refused := []train.Event{yieldedEvent(minutes(3)), withID(yieldedEvent(minutes(3)), id)}
		err := commit(t, s, tn.first, appendEvents(s, projA, refused, &got))
		checkRefused(t, fmt.Sprintf("an event of entry %q", id), err, ErrInvalid, "events[1].Entry.ID")
	}
	if got := readEvents(t, s, tn.first, projA); len(got) != len(events) {
		t.Errorf("%d events after the refusals, want %d", len(got), len(events))
	}
}
