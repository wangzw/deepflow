package dashboard

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"unicode/utf16"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// feedReadLimit is intake's MaxEntries, its bound on Limit and on the length
// of Reread.
const feedReadLimit = 200

// newConversationFeeds returns the ConversationFeeds over c's ports, or an
// error naming every nil member of c.
func newConversationFeeds(c conversationConfig) (ConversationFeeds, error) {
	if err := c.check(); err != nil {
		return nil, err
	}
	return conversationFeeds{cfg: c}, nil
}

type conversationFeeds struct{ cfg conversationConfig }

// Open leaves out the live reply of a run whose reply entry is among the
// entries.
func (f conversationFeeds) Open(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (*OpenConversation, ConversationFeed, error) {
	page, err := f.cfg.Conversations.ReadEntries(ctx, tx, conv, EntryRange{Tail: true, Limit: OpenEntriesLimit})
	if errors.Is(err, ErrConversationNotFound) {
		return &OpenConversation{ID: conv, Gone: true, Entries: []ConversationEntry{}}, goneFeed{}, nil
	}
	if err != nil {
		return nil, nil, portFailure("conversation entries", err)
	}
	entries, forms, err := f.cfg.convertAndEncode(ctx, tx, page.Entries)
	if err != nil {
		return nil, nil, err
	}
	live, err := f.cfg.Conversations.ReadLive(ctx, conv, LivePosition{})
	if err != nil {
		return nil, nil, portFailure("live reply", err)
	}
	feed := &conversationFeed{cfg: f.cfg, conv: conv, unsettled: map[EntryNo][]byte{}}
	feed.take(entries, forms)
	o := &OpenConversation{ID: conv, Entries: entries, Earlier: page.Earlier}
	if feed.follow(live) {
		o.Live = &live
	}
	return o, feed, nil
}

// goneFeed is the feed of a conversation the tenant does not have.
type goneFeed struct{}

func (goneFeed) Next(context.Context) ([]Event, error) { return nil, nil }

// conversationFeed follows one open conversation for one connection.
type conversationFeed struct {
	cfg  conversationConfig
	conv ids.ConversationID
	// last is the highest entry number sent.
	last EntryNo
	// unsettled holds the encoded form last sent of the unsettled entries sent
	// that are still reread.
	unsettled map[EntryNo][]byte
	// live is the end of the live reply sent.
	live LivePosition
	// replied is the run of the newest reply entry sent, the only run with a
	// reply entry that can still be live.
	replied ids.RunID
}

// Next reads without a transaction and rereads at most the newest
// feedReadLimit unsettled entries. It passes live text on exactly as intake
// returns it, a restart from 0 included, and never for a run whose reply
// entry was sent.
func (f *conversationFeed) Next(ctx context.Context) ([]Event, error) {
	read, err := f.readForward(ctx)
	if err != nil {
		return nil, err
	}
	entries, forms, err := f.cfg.convertAndEncode(ctx, nil, read)
	if err != nil {
		return nil, err
	}
	live, err := f.cfg.Conversations.ReadLive(ctx, f.conv, f.live)
	if err != nil {
		return nil, portFailure("live reply", err)
	}
	events := f.take(entries, forms)
	if live.Text != "" && f.follow(live) {
		events = append(events, ReplyEvent{Conversation: f.conv, Run: live.Run, From: live.From, Text: live.Text})
	}
	return events, nil
}

// readForward returns the entries above f.last, reading further pages while a
// page is full, and with the first page the newest feedReadLimit unsettled
// entries sent, ascending by number. It forgets the older unsettled entries.
func (f *conversationFeed) readForward(ctx context.Context) ([]Entry, error) {
	nos := slices.Sorted(maps.Keys(f.unsettled))
	old := nos[:max(0, len(nos)-feedReadLimit)]
	for _, no := range old {
		delete(f.unsettled, no)
	}
	r := EntryRange{After: f.last, Limit: feedReadLimit, Reread: nos[len(old):]}
	var out []Entry
	for {
		page, err := f.cfg.Conversations.ReadEntries(ctx, nil, f.conv, r)
		if err != nil {
			return nil, portFailure("conversation entries", err)
		}
		out = append(out, page.Entries...)
		above, next := 0, r.After
		for _, e := range page.Entries {
			if e.No > r.After {
				above++
				next = max(next, e.No)
			}
		}
		if above < r.Limit {
			slices.SortStableFunc(out, func(a, b Entry) int { return cmp.Compare(a.No, b.No) })
			return out, nil
		}
		r = EntryRange{After: next, Limit: feedReadLimit}
	}
}

// take records entries, which ascend by number, as sent and returns a
// MessageEvent for each one that is new or whose encoded form changed.
func (f *conversationFeed) take(entries []ConversationEntry, forms [][]byte) []Event {
	var events []Event
	for i, e := range entries {
		prev, reread := f.unsettled[e.No]
		if e.No <= f.last && (!reread || bytes.Equal(prev, forms[i])) {
			continue
		}
		events = append(events, MessageEvent{Conversation: f.conv, Entry: e})
		if e.Reply != nil && e.No > f.last {
			f.replied = e.Reply.Run
		}
		f.last = max(f.last, e.No)
		if e.Settled {
			delete(f.unsettled, e.No)
		} else {
			f.unsettled[e.No] = forms[i]
		}
	}
	return events
}

// follow reports whether live belongs to a run whose reply entry was not
// sent, and then moves the position sent to its end.
func (f *conversationFeed) follow(live LiveReply) bool {
	if live.Run == "" || live.Run == f.replied {
		return false
	}
	n := 0
	for _, r := range live.Text {
		n += utf16.RuneLen(r)
	}
	f.live = LivePosition{Run: live.Run, From: live.From + n}
	return true
}

// convertAndEncode returns the converted entries and the JSON encoding of
// each.
func (c conversationConfig) convertAndEncode(ctx context.Context, tx *gorm.DB, entries []Entry) ([]ConversationEntry, [][]byte, error) {
	converted, err := c.convertEntries(ctx, tx, entries)
	if err != nil {
		return nil, nil, err
	}
	forms := make([][]byte, len(converted))
	for i, e := range converted {
		if forms[i], err = json.Marshal(e); err != nil {
			return nil, nil, fmt.Errorf("dashboard: encode entry %d: %w", e.No, err)
		}
	}
	return converted, forms, nil
}
