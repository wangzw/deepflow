package intake

import (
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func userWords(no EntryNo, text string, from ids.ConversationID) Entry {
	return Entry{No: no, Kind: EntryUser, Text: text, User: &UserWords{FromConversation: from}}
}

func TestDispatchMessageCarriesWordsAndDigest(t *testing.T) {
	words := []Entry{
		userWords(3, "first words", ""),
		userWords(5, "relayed words", "conv-asker"),
		userWords(8, "last words with ``` fence", ""),
	}
	msg := composeRunMessage(runNote{Kind: noteNewWords}, words, digest{Text: "DIGEST BODY\n"})

	prev := -1
	for _, w := range words {
		id := "`" + messageID(w.No) + "`"
		if n := strings.Count(msg, id); n != 1 {
			t.Fatalf("identifier %s appears %d times, want 1", id, n)
		}
		i := strings.Index(msg, w.Text)
		if i < 0 {
			t.Fatalf("words %q missing", w.Text)
		}
		if i < prev {
			t.Fatalf("words %q out of order", w.Text)
		}
		prev = i
	}
	if strings.Count(msg, "conv-asker") != 1 {
		t.Fatalf("relayed words must name their conversation exactly once:\n%s", msg)
	}
	if !strings.Contains(msg, "DIGEST BODY") {
		t.Fatalf("digest missing:\n%s", msg)
	}
	if strings.Contains(msg, "cut short") {
		t.Fatalf("no truncation notice expected:\n%s", msg)
	}
	if !strings.Contains(msg, "````text\nlast words with ``` fence\n````") {
		t.Fatalf("fence must be longer than backticks in the words:\n%s", msg)
	}

	cut := composeRunMessage(runNote{Kind: noteNewWords}, words[:1], digest{Text: "x", Truncated: true})
	if !strings.Contains(cut, "cut short") {
		t.Fatalf("truncation notice missing:\n%s", cut)
	}

	sent := composeSentWords(words[1])
	for _, s := range []string{"`user-5`", "relayed words", "conv-asker"} {
		if !strings.Contains(sent, s) {
			t.Fatalf("sent text lacks %q:\n%s", s, sent)
		}
	}
}

func TestDispatchMessageStatesWhy(t *testing.T) {
	words := []Entry{userWords(1, "hello", "")}
	cases := []struct {
		name string
		note runNote
		want string
	}{
		{"first start", runNote{Kind: noteFirstStart}, "first run"},
		{"new words", runNote{Kind: noteNewWords}, "spoke again after your last run ended with a valid result"},
		{"after stop", runNote{Kind: noteAfterStop}, "stopped your last run"},
		{"after login or quota", runNote{Kind: noteAfterLoginOrQuota}, "login had expired or the quota"},
		{"after limit", runNote{Kind: noteAfterLimit}, "automatic retries stopped"},
		{"after no result", runNote{Kind: noteAfterNoResult}, "without writing a result"},
		{"after invalid result", runNote{Kind: noteAfterInvalidResult, Problems: []string{"replies[0].to unknown"}}, "replies[0].to unknown"},
		{"after lost", runNote{Kind: noteAfterLost}, "which controls took effect"},
		{"after server error", runNote{Kind: noteAfterServerError}, "server error"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			msg := composeRunMessage(c.note, words, digest{})
			if !strings.Contains(msg, c.want) {
				t.Fatalf("missing %q:\n%s", c.want, msg)
			}
			for _, bad := range []string{"as before", "previous message", "earlier message", "see above"} {
				if strings.Contains(msg, bad) {
					t.Fatalf("message refers to another message (%q):\n%s", bad, msg)
				}
			}
			if !strings.Contains(msg, "`user-1`") || !strings.Contains(msg, "hello") {
				t.Fatalf("words missing:\n%s", msg)
			}
		})
	}
}
