package intake

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

func TestRequestValidation(t *testing.T) {
	conv := string(ids.New[ids.ConversationID]())
	proj := string(ids.New[ids.ProjectID]())

	type tc struct {
		name string
		err  error
		ok   bool
		want string
	}
	cases := []tc{
		{name: "create valid global", err: CreateRequest{Key: "k"}.Validate(), ok: true},
		{name: "create valid project", err: CreateRequest{Key: "k", Project: ids.ProjectID(proj)}.Validate(), ok: true},
		{name: "create empty key", err: CreateRequest{}.Validate(), want: "key"},
		{name: "create blank key", err: CreateRequest{Key: "a b"}.Validate(), want: "key"},
		{name: "create bad project", err: CreateRequest{Key: "k", Project: "p"}.Validate(), want: "project"},

		{name: "say valid", err: SayRequest{Conversation: ids.ConversationID(conv), Key: "k", Text: "hi"}.Validate(), ok: true},
		{name: "say bad conversation", err: SayRequest{Conversation: "c", Key: "k", Text: "hi"}.Validate(), want: "conversation"},
		{name: "say empty conversation", err: SayRequest{Key: "k", Text: "hi"}.Validate(), want: "conversation"},
		{name: "say bad key", err: SayRequest{Conversation: ids.ConversationID(conv), Text: "hi"}.Validate(), want: "key"},
		{name: "say empty text", err: SayRequest{Conversation: ids.ConversationID(conv), Key: "k"}.Validate(), want: "text"},
		{name: "say blank text", err: SayRequest{Conversation: ids.ConversationID(conv), Key: "k", Text: " \t\n"}.Validate(), want: "text"},

		{name: "range tail", err: EntryRange{Tail: true, Limit: 1}.Validate(), ok: true},
		{name: "range before", err: EntryRange{Before: 5, Limit: MaxEntries}.Validate(), ok: true},
		{name: "range after zero", err: EntryRange{Limit: 10}.Validate(), ok: true},
		{name: "range after", err: EntryRange{After: 3, Limit: 10, Reread: make([]EntryNo, MaxEntries)}.Validate(), ok: true},
		{name: "range tail and before", err: EntryRange{Tail: true, Before: 2, Limit: 1}.Validate(), want: "one form"},
		{name: "range tail and after", err: EntryRange{Tail: true, After: 2, Limit: 1}.Validate(), want: "one form"},
		{name: "range before and after", err: EntryRange{Before: 3, After: 2, Limit: 1}.Validate(), want: "one form"},
		{name: "range limit zero", err: EntryRange{Tail: true}.Validate(), want: "limit"},
		{name: "range limit too big", err: EntryRange{Tail: true, Limit: MaxEntries + 1}.Validate(), want: "limit"},
		{name: "range negative before", err: EntryRange{Before: -1, Limit: 1}.Validate(), want: "before"},
		{name: "range negative after", err: EntryRange{After: -1, Limit: 1}.Validate(), want: "after"},
		{name: "range too many reread", err: EntryRange{Tail: true, Limit: 1, Reread: make([]EntryNo, MaxEntries+1)}.Validate(), want: "reread"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if c.ok {
				if c.err != nil {
					t.Fatalf("want valid, got %v", c.err)
				}
				return
			}
			if !errors.Is(c.err, ErrInvalidRequest) {
				t.Fatalf("want ErrInvalidRequest, got %v", c.err)
			}
			if !strings.Contains(c.err.Error(), c.want) {
				t.Fatalf("error %q does not name %q", c.err, c.want)
			}
		})
	}
}
