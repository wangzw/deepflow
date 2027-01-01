package intake

import (
	"math"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestDispatchRunKeyAndMessageID(t *testing.T) {
	t.Run("run key round-trips and stays valid", func(t *testing.T) {
		longest := ids.ConversationID(strings.Repeat("c", 255-len(runKeyPrefix)-1-len("1")))
		for _, conv := range []ids.ConversationID{ids.New[ids.ConversationID](), longest} {
			key, err := runKey(conv, 1)
			if err != nil {
				t.Fatalf("runKey(%d bytes): %v", len(conv), err)
			}
			if _, perr := ids.ParseKey(string(key)); perr != nil || len(key) > 255 {
				t.Errorf("key %q: ParseKey error %v, length %d", key, perr, len(key))
			}
			gotConv, gotN, err := parseRunKey(key)
			if err != nil || gotConv != conv || gotN != 1 {
				t.Errorf("parseRunKey(%q) = %q, %d, %v", key, gotConv, gotN, err)
			}
		}
		conv := ids.New[ids.ConversationID]()
		key, err := runKey(conv, math.MaxInt32)
		if err != nil || string(key) != "intake:"+string(conv)+":2147483647" {
			t.Errorf("runKey(max) = %q, %v", key, err)
		}
	})

	t.Run("a key beyond 255 bytes is refused", func(t *testing.T) {
		if _, err := runKey(ids.ConversationID(strings.Repeat("c", 250)), 1); err == nil {
			t.Error("runKey with a 250-byte conversation identifier succeeded")
		}
		if _, err := runKey(ids.New[ids.ConversationID](), 0); err == nil {
			t.Error("runKey with attempt 0 succeeded")
		}
	})

	t.Run("malformed run keys are refused", func(t *testing.T) {
		conv := ids.New[ids.ConversationID]()
		for _, bad := range []string{
			"", "flow:x:1", "intake:", "intake::1", "intake:" + string(conv),
			"intake:" + string(conv) + ":", "intake:" + string(conv) + ":0",
			"intake:" + string(conv) + ":-1", "intake:" + string(conv) + ":01",
			"intake:" + string(conv) + ":x",
		} {
			if c, n, err := parseRunKey(ids.IdempotencyKey(bad)); err == nil {
				t.Errorf("parseRunKey(%q) = %q, %d, want an error", bad, c, n)
			}
		}
	})

	t.Run("message identifier round-trips", func(t *testing.T) {
		for _, no := range []EntryNo{1, 2, 4096, math.MaxInt64} {
			id := messageID(no)
			got, err := parseMessageID(id)
			if err != nil || got != no {
				t.Errorf("parseMessageID(%q) = %d, %v, want %d", id, got, err, no)
			}
		}
		if got := messageID(7); got != "user-7" {
			t.Errorf("messageID(7) = %q, want user-7", got)
		}
	})

	t.Run("malformed message identifiers are refused", func(t *testing.T) {
		for _, bad := range []string{
			"", "user-", "user-0", "user--1", "user-01", "user-1x", "user- 1",
			"reply-1", "1", "user-9223372036854775808",
		} {
			if no, err := parseMessageID(bad); err == nil {
				t.Errorf("parseMessageID(%q) = %d, want an error", bad, no)
			}
		}
	})
}
