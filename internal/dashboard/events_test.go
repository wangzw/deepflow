package dashboard

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func encodedBlocks(t *testing.T, names ...BlockName) map[BlockName]json.RawMessage {
	t.Helper()
	blocks := map[BlockName]json.RawMessage{}
	for _, n := range names {
		v, _ := NewBlockValue(n)
		raw, err := json.MarshalIndent(v, "", "  ")
		if err != nil {
			t.Fatalf("encode block %q: %v", n, err)
		}
		blocks[n] = raw
	}
	return blocks
}

// TestEncodeEvents checks that every event encodes under its name as one JSON
// object with the members of its type on one line, reply text with line breaks
// included, and that a nil event, an update without blocks and a snapshot
// lacking a block or carrying a bad one are refused.
func TestEncodeEvents(t *testing.T) {
	now := time.Date(2027, 1, 1, 9, 30, 0, 0, time.UTC)
	entry := ConversationEntry{No: 9, Kind: EntryUser, Time: now, Text: "go on", User: &UserWords{Key: "k1", Delivery: DeliveryReceived}}
	snapshot := SnapshotEvent{
		Now: now, Today: "2027-01-01", PageVersion: "v1", Project: new(ids.ProjectID("p1")),
		Blocks:       encodedBlocks(t, BlockNames()...),
		Conversation: &OpenConversation{ID: "c1", Entries: []ConversationEntry{entry}, Live: &LiveReply{Run: "r1", Text: "hi"}},
	}
	update := UpdateEvent{Now: now, Today: "2027-01-01", Blocks: encodedBlocks(t, BlockUnits)}

	cases := []struct {
		event   Event
		name    string
		members []string
	}{
		{snapshot, "snapshot", []string{"blocks", "conversation", "now", "page_version", "project", "today"}},
		{&snapshot, "snapshot", []string{"blocks", "conversation", "now", "page_version", "project", "today"}},
		{SnapshotEvent{Now: now, Blocks: encodedBlocks(t, BlockNames()...)}, "snapshot", []string{"blocks", "conversation", "now", "page_version", "project", "today"}},
		{update, "update", []string{"blocks", "now", "today"}},
		{&update, "update", []string{"blocks", "now", "today"}},
		{MessageEvent{Conversation: "c1", Entry: entry}, "message", []string{"conversation", "entry"}},
		{ReplyEvent{Conversation: "c1", Run: "r1", From: 3, Text: "lo"}, "reply", []string{"conversation", "from", "run", "text"}},
		{PingEvent{}, "ping", nil},
		{&PingEvent{}, "ping", nil},
	}
	for _, c := range cases {
		name, data, err := Encode(c.event)
		if err != nil {
			t.Errorf("Encode(%T) = %v", c.event, err)
			continue
		}
		if name != c.name {
			t.Errorf("Encode(%T) name = %q, want %q", c.event, name, c.name)
		}
		if bytes.ContainsAny(data, "\r\n") {
			t.Errorf("Encode(%T) data has a line break: %s", c.event, data)
		}
		var members map[string]json.RawMessage
		if err := json.Unmarshal(data, &members); err != nil || members == nil {
			t.Errorf("Encode(%T) data %s is not a JSON object: %v", c.event, data, err)
			continue
		}
		if got := slices.Sorted(maps.Keys(members)); !slices.Equal(got, c.members) {
			t.Errorf("Encode(%T) members = %v, want %v", c.event, got, c.members)
		}
		if c.name == "snapshot" {
			var blocks map[BlockName]json.RawMessage
			if err := json.Unmarshal(members["blocks"], &blocks); err != nil || len(blocks) != len(BlockNames()) {
				t.Errorf("Encode(%T) blocks = %s, want all ten: %v", c.event, members["blocks"], err)
			}
		}
	}

	if _, data, _ := Encode(PingEvent{}); string(data) != "{}" {
		t.Errorf("Encode(ping) data = %s, want {}", data)
	}

	for _, text := range []string{"one\ntwo", "one\r\ntwo\r\n", "\r\n\n"} {
		_, data, err := Encode(ReplyEvent{Conversation: "c1", Run: "r1", From: 7, Text: text})
		if err != nil {
			t.Errorf("Encode(reply %q) = %v", text, err)
			continue
		}
		if bytes.ContainsAny(data, "\r\n") {
			t.Errorf("Encode(reply %q) data has a raw line break: %q", text, data)
		}
		var back ReplyEvent
		if err := json.Unmarshal(data, &back); err != nil || back.Text != text {
			t.Errorf("Encode(reply %q) data %s decodes to %q, %v", text, data, back.Text, err)
		}
	}

	missing := encodedBlocks(t, BlockNames()...)
	delete(missing, BlockUsage)
	unknown := encodedBlocks(t, BlockNames()...)
	unknown["elsewhere"] = json.RawMessage(`{}`)
	null := encodedBlocks(t, BlockNames()...)
	null[BlockTrain] = json.RawMessage(`null`)
	refused := []struct {
		name  string
		event Event
		names string
	}{
		{"nil event", nil, "nil event"},
		{"nil snapshot pointer", (*SnapshotEvent)(nil), "nil"},
		{"update without blocks", UpdateEvent{Now: now}, "no block"},
		{"update with empty blocks", UpdateEvent{Now: now, Blocks: map[BlockName]json.RawMessage{}}, "no block"},
		{"snapshot without blocks", SnapshotEvent{Now: now}, `"projects"`},
		{"snapshot missing a block", SnapshotEvent{Now: now, Blocks: missing}, `"usage"`},
		{"snapshot with an unknown block", SnapshotEvent{Now: now, Blocks: unknown}, `"elsewhere"`},
		{"snapshot with a null block", SnapshotEvent{Now: now, Blocks: null}, `"train"`},
		{"update with an unknown block", UpdateEvent{Now: now, Blocks: map[BlockName]json.RawMessage{"elsewhere": json.RawMessage(`{}`)}}, `"elsewhere"`},
	}
	for _, c := range refused {
		name, data, err := Encode(c.event)
		if err == nil {
			t.Errorf("%s: Encode = %q, %s, want an error", c.name, name, data)
			continue
		}
		if !strings.Contains(err.Error(), c.names) {
			t.Errorf("%s: Encode error %q does not name %s", c.name, err, c.names)
		}
	}
}
