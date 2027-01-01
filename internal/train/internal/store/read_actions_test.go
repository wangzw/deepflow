package store

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// TestActionReads checks each field of ActionFilter, DueBy on actions with
// and without a next try time included, and the order of Actions.
func TestActionReads(t *testing.T) {
	s, tn := openStore(t)
	h := tn.db.WithContext(tn.first)
	a3 := ActionRecord{
		Project: projA, Key: "k-d", Seq: 3, Kind: train.ActionPush, Target: "main", Segment: 4, CommandID: "command-3",
		Step: "pushing", Payload: json.RawMessage(`{"branch": "train/main/4"}`), Attempts: 2, NextTryAt: minutes(60),
		FirstFailedAt: minutes(10), BlockedClass: train.BlockedCredential, BlockedCredentials: []string{"push-key"},
		LastError: "credential missing", CreatedAt: minutes(5),
	}
	for _, a := range []ActionRecord{
		a3,
		{Project: projB, Key: "k-a", Seq: 1, Kind: train.ActionFetch, CreatedAt: minutes(0)},
		{Project: projA, Key: "k-b", Seq: 4, Kind: train.ActionReplay, Entry: 2, NextTryAt: minutes(180), CreatedAt: minutes(6)},
		{Project: projA, Key: "k-c", Seq: 1, Kind: train.ActionFetch, Entry: 1, CreatedAt: minutes(1), FinishedAt: minutes(2)},
		{Project: projA, Key: "k-a", Seq: 2, Kind: train.ActionPush, Entry: 2, CreatedAt: minutes(3)},
	} {
		insertRow(t, h, newActionRow(a))
	}

	name := func(a ActionRecord) string { return short(a.Project, a.Seq) }
	for _, c := range []struct {
		name   string
		filter ActionFilter
		want   []string
	}{
		{"no filter", ActionFilter{}, []string{"a1", "b1", "a2", "a3", "a4"}},
		{"projects", ActionFilter{Projects: []ids.ProjectID{projA}}, []string{"a1", "a2", "a3", "a4"}},
		{"keys", ActionFilter{Keys: []ids.IdempotencyKey{"k-a"}}, []string{"b1", "a2"}},
		{"empty keys", ActionFilter{Keys: []ids.IdempotencyKey{}}, nil},
		{"kinds", ActionFilter{Kinds: []train.ActionKind{train.ActionPush}}, []string{"a2", "a3"}},
		{"entries", ActionFilter{Entries: []int64{2}}, []string{"a2", "a4"}},
		{"unfinished", ActionFilter{Unfinished: true}, []string{"b1", "a2", "a3", "a4"}},
		{"due by", ActionFilter{DueBy: minutes(120)}, []string{"b1", "a2", "a3"}},
		{"due at the next try", ActionFilter{DueBy: minutes(60)}, []string{"b1", "a2", "a3"}},
		{"due before it", ActionFilter{DueBy: minutes(59)}, []string{"b1", "a2"}},
		{"blocked", ActionFilter{Blocked: true}, []string{"a3"}},
		{"after", ActionFilter{After: 2}, []string{"a3", "a4"}},
		{"after with a limit", ActionFilter{Projects: []ids.ProjectID{projA}, After: 1, Limit: 2}, []string{"a2", "a3"}},
	} {
		got, err := s.Actions(tn.first, nil, c.filter)
		checkNames(t, c.name, got, err, name, c.want...)
	}
	got, err := s.Actions(tn.first, nil, ActionFilter{Blocked: true})
	if len(got) == 1 && err == nil {
		checkRecord(t, "action a3", got[0], a3)
	}
	if _, err := s.Actions(tn.first, nil, ActionFilter{Limit: -1}); !errors.Is(err, ErrInvalid) {
		t.Errorf("Actions with a negative limit: error %v, want ErrInvalid", err)
	}
}
