package store

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestEventReads checks that Events returns a project's events after a
// position in number order, at most limit of them, decoded as they were
// written; that a limit that is not positive is refused; and that a payload
// that does not decode fails the read with an error naming the event.
func TestEventReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	entry := &train.EntryRef{Unit: "unit-a", Approval: "approval-1", Target: "main"}
	written := []train.Event{
		{
			Project: projA, Seq: 1, Kind: train.EventBoarded, At: minutes(1), Entry: entry,
			Segment: &train.SegmentRef{ID: SegmentIDOf(1), Base: "base", Tip: "tip"},
			Payload: train.BoardedPayload{Branch: "train/main/1", BranchLink: "https://git/train/main/1"},
		},
		{Project: projA, Seq: 2, Kind: train.EventYielded, At: minutes(2), Entry: entry, Payload: train.YieldedPayload{Cause: train.YieldHold}},
		{
			Project: projA, Seq: 3, Kind: train.EventTargetBroken, At: minutes(3),
			Payload: train.TargetBrokenPayload{Target: "main", FailedCommit: "bad", LastPassed: "good", LandedSince: []ids.ItemID{"unit-b"}},
		},
		{Project: projA, Seq: 4, Kind: train.EventTargetRecovered, At: minutes(4), Payload: train.TargetRecoveredPayload{Target: "main", PassedCommit: "fixed"}},
		{Project: projB, Seq: 1, Kind: train.EventSandboxUnusable, At: minutes(5), Payload: train.SandboxUnusablePayload{Cause: train.SandboxMountRejected, Directory: "/cache"}},
	}
	for _, i := range []int{2, 4, 0, 3, 1} {
		row, err := newEventRow(written[i])
		if err != nil {
			t.Fatalf("event row %d: %v", i, err)
		}
		insertRow(t, h, row)
	}

	for _, c := range []struct {
		name    string
		project ids.ProjectID
		after   int64
		limit   int
		want    []train.Event
	}{
		{"all", projA, 0, 10, written[:4]},
		{"after a position with a limit", projA, 1, 2, written[1:3]},
		{"after the last", projA, 4, 10, nil},
		{"another project", projB, 0, 10, written[4:]},
	} {
		got, err := s.Events(tn.first, nil, c.project, c.after, c.limit)
		if err != nil || len(got) != len(c.want) {
			t.Errorf("%s: %d events, error %v; want %d", c.name, len(got), err, len(c.want))
			continue
		}
		for i := range c.want {
			checkRecord(t, fmt.Sprintf("%s: event %d", c.name, i), got[i], c.want[i])
		}
	}
	for _, limit := range []int{0, -1} {
		if _, err := s.Events(tn.first, nil, projA, 0, limit); !errors.Is(err, ErrInvalid) {
			t.Errorf("Events with limit %d: error %v, want ErrInvalid", limit, err)
		}
	}

	insertRow(t, h, eventRow{ProjectID: projA, Seq: 5, Kind: train.EventYielded, At: minutes(6), Payload: `{"Cause": "hold", "Extra": 1}`})
	if got, err := s.Events(tn.first, nil, projA, 0, 10); got != nil || err == nil || !strings.Contains(err.Error(), "event 5 ") {
		t.Errorf("Events over an event whose payload does not decode = %v, %v; want an error naming event 5", got, err)
	}
}
