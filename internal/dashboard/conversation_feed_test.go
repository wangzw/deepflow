package dashboard

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// recordingConversations is a fakeConversations that also records the range
// and the transaction of every ReadEntries call and the position of every
// ReadLive call. When scripted is set, the next successful ReadLive returns it
// instead of the fake's answer.
type recordingConversations struct {
	*fakeConversations
	ranges   []EntryRange
	txs      []*gorm.DB
	froms    []LivePosition
	scripted *LiveReply
}

func (r *recordingConversations) ReadEntries(ctx context.Context, tx *gorm.DB, conv ids.ConversationID, er EntryRange) (EntryPage, error) {
	rec := er
	rec.Reread = slices.Clone(er.Reread)
	r.ranges = append(r.ranges, rec)
	r.txs = append(r.txs, tx)
	return r.fakeConversations.ReadEntries(ctx, tx, conv, er)
}

func (r *recordingConversations) ReadLive(ctx context.Context, conv ids.ConversationID, from LivePosition) (LiveReply, error) {
	r.froms = append(r.froms, from)
	live, err := r.fakeConversations.ReadLive(ctx, conv, from)
	if s := r.scripted; s != nil && err == nil {
		r.scripted = nil
		return *s, nil
	}
	return live, err
}

type feedRig struct {
	convs  *recordingConversations
	labels *fakeSessionLabels
	feeds  ConversationFeeds
	conv   ids.ConversationID
	setup  int
}

func newFeedRig(t *testing.T, ctx context.Context) *feedRig {
	t.Helper()
	convs := &recordingConversations{fakeConversations: newFakeConversations()}
	labels := &fakeSessionLabels{labels: map[ids.SessionID]SessionLabel{
		"s-known": {ID: "s-known", Kind: SessionOther},
	}}
	feeds, err := newConversationFeeds(conversationConfig{Conversations: convs, Labels: labels, Markdown: &fakeMarkdown{}})
	if err != nil {
		t.Fatalf("newConversationFeeds: %v", err)
	}
	conv := mustCreate(t, ctx, convs.fakeConversations, "feed-conv", "p1")
	return &feedRig{convs: convs, labels: labels, feeds: feeds, conv: conv, setup: len(convs.calls())}
}

func (r *feedRig) add(e Entry) { r.convs.addEntry(r.conv, e) }

func (r *feedRig) open(t *testing.T, ctx context.Context, tx *gorm.DB) (*OpenConversation, ConversationFeed) {
	t.Helper()
	o, feed, err := r.feeds.Open(ctx, tx, r.conv)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return o, feed
}

// lastRange returns the range of the latest ReadEntries call, the zero range
// before any.
func (r *feedRig) lastRange() EntryRange {
	if len(r.convs.ranges) == 0 {
		return EntryRange{}
	}
	return r.convs.ranges[len(r.convs.ranges)-1]
}

// portCalls returns the methods of Conversations called after the rig was set
// up.
func (r *feedRig) portCalls() []string {
	out := []string{}
	for _, c := range r.convs.calls()[r.setup:] {
		out = append(out, c.Method)
	}
	return out
}

// mustNext calls Next and checks that every event it returns encodes.
func mustNext(t *testing.T, ctx context.Context, feed ConversationFeed) []Event {
	t.Helper()
	evs, err := feed.Next(ctx)
	if err != nil {
		t.Fatalf("Next: %v", err)
	}
	for _, e := range evs {
		if _, _, err := Encode(e); err != nil {
			t.Fatalf("Encode(%T): %v", e, err)
		}
	}
	return evs
}

// describeEvents writes each event as "message <no>" or
// "reply <run> <from> <text>", marking one of another conversation.
func describeEvents(conv ids.ConversationID, evs []Event) []string {
	out := []string{}
	for _, e := range evs {
		var s string
		var of ids.ConversationID
		switch e := e.(type) {
		case MessageEvent:
			s, of = fmt.Sprintf("message %d", e.Entry.No), e.Conversation
		case ReplyEvent:
			s, of = fmt.Sprintf("reply %s %d %q", e.Run, e.From, e.Text), e.Conversation
		default:
			s, of = fmt.Sprintf("%T", e), conv
		}
		if of != conv {
			s += " of " + string(of)
		}
		out = append(out, s)
	}
	return out
}

func messageNos(t *testing.T, evs []Event) []EntryNo {
	t.Helper()
	nos := []EntryNo{}
	for _, e := range evs {
		m, ok := e.(MessageEvent)
		if !ok {
			t.Fatalf("event %T, want MessageEvent", e)
		}
		nos = append(nos, m.Entry.No)
	}
	return nos
}

func nosFrom(lo, hi EntryNo) []EntryNo {
	var nos []EntryNo
	for n := lo; n <= hi; n++ {
		nos = append(nos, n)
	}
	return nos
}

func sameRange(a, b EntryRange) bool {
	return a.Tail == b.Tail && a.Before == b.Before && a.After == b.After && a.Limit == b.Limit && slices.Equal(a.Reread, b.Reread)
}

func userEntry(text string, settled bool) Entry {
	return Entry{Kind: EntryUser, Text: text, Settled: settled, User: &UserWords{Delivery: DeliveryReceived}}
}

func replyEntry(run ids.RunID) Entry {
	return Entry{Kind: EntryReply, Text: "**done**", Settled: true, Reply: &ReplyRun{Run: run}}
}

func tellEntry(session ids.SessionID, settled bool) Entry {
	return Entry{Kind: EntryTell, Text: "go on", Settled: settled, Tell: &Tell{Key: "t", Session: session, Outcome: TellDelivered}}
}

// TestFeedOpenSnapshot checks the snapshot part: the newest 50 entries read in
// the caller's transaction and the live reply read after them.
func TestFeedOpenSnapshot(t *testing.T) {
	ctx := inTenant(t)
	r := newFeedRig(t, ctx)
	for i := 1; i <= 60; i++ {
		switch i {
		case 55:
			r.add(tellEntry("s-known", true))
		case 58:
			r.add(replyEntry("r-old"))
		default:
			r.add(userEntry(fmt.Sprintf("w%d", i), true))
		}
	}
	tx := &gorm.DB{}
	o, _ := r.open(t, ctx, tx)
	if o.ID != r.conv || o.Gone || !o.Earlier || o.Live != nil {
		t.Errorf("Open = id %s gone %v earlier %v live %+v; want the conversation, earlier, no live reply", o.ID, o.Gone, o.Earlier, o.Live)
	}
	nos := []EntryNo{}
	for _, e := range o.Entries {
		nos = append(nos, e.No)
	}
	if !slices.Equal(nos, nosFrom(11, 60)) {
		t.Fatalf("entries %v, want 11 to 60 ascending", nos)
	}
	if e := o.Entries[58-11]; e.Reply == nil || e.HTML != "<p>**done**</p>" || e.Text != "" {
		t.Errorf("reply entry = %+v, want its text rendered", e)
	}
	if e := o.Entries[55-11]; e.Tell == nil || e.Tell.SessionLabel == nil || e.Tell.SessionLabel.ID != "s-known" {
		t.Errorf("tell entry = %+v, want the session labelled", e.Tell)
	}

	// Entries and labels are read in the caller's transaction, the live reply
	// after them and outside it.
	if len(r.convs.ranges) != 1 || !sameRange(r.convs.ranges[0], EntryRange{Tail: true, Limit: OpenEntriesLimit}) || r.convs.txs[0] != tx {
		t.Errorf("ReadEntries calls %+v with %v, want one tail read of %d in the caller's tx", r.convs.ranges, r.convs.txs, OpenEntriesLimit)
	}
	if cs := r.labels.calls(); len(cs) != 1 || cs[0].NilTx {
		t.Errorf("Labels calls %+v, want one in the caller's tx", cs)
	}
	if got := r.portCalls(); !slices.Equal(got, []string{"ReadEntries", "ReadLive"}) {
		t.Errorf("calls %v, want ReadEntries then ReadLive", got)
	}
	if !reflect.DeepEqual(r.convs.froms, []LivePosition{{}}) {
		t.Errorf("ReadLive positions %+v, want the start", r.convs.froms)
	}

	// A live reply appears from 0.
	r.convs.setLive(r.conv, "r1", "thinking")
	o, _ = r.open(t, ctx, tx)
	if want := (LiveReply{Run: "r1", From: 0, Text: "thinking"}); o.Live == nil || *o.Live != want {
		t.Errorf("live %+v, want %+v", o.Live, want)
	}
}

// TestFeedOpenGone checks that an unknown conversation opens as gone with a
// feed that never calls a port.
func TestFeedOpenGone(t *testing.T) {
	ctx := inTenant(t)
	r := newFeedRig(t, ctx)
	unknown := ids.New[ids.ConversationID]()
	o, feed, err := r.feeds.Open(ctx, &gorm.DB{}, unknown)
	if err != nil || feed == nil {
		t.Fatalf("Open of an unknown conversation = %v, %v, %v", o, feed, err)
	}
	if want := (&OpenConversation{ID: unknown, Gone: true, Entries: []ConversationEntry{}}); !reflect.DeepEqual(o, want) {
		t.Errorf("Open = %+v, want %+v", o, want)
	}
	if got := r.portCalls(); !slices.Equal(got, []string{"ReadEntries"}) {
		t.Errorf("Open made calls %v, want ReadEntries only", got)
	}
	if evs, err := feed.Next(ctx); err != nil || len(evs) != 0 {
		t.Errorf("Next of a gone conversation = %v, %v; want nothing", evs, err)
	}
	if got := r.portCalls(); len(got) != 1 || len(r.labels.calls()) != 0 {
		t.Errorf("calls after Open and Next of a gone conversation: %v and %d Labels calls; want ReadEntries only", got, len(r.labels.calls()))
	}
}

// TestFeedNextNewAndChanged checks that new and changed entries each give one
// message and that settled entries are no longer reread.
func TestFeedNextNewAndChanged(t *testing.T) {
	ctx := inTenant(t)
	r := newFeedRig(t, ctx)
	r.add(userEntry("first", true))
	r.add(userEntry("second", false))
	_, feed := r.open(t, ctx, &gorm.DB{})

	if evs := mustNext(t, ctx, feed); len(evs) != 0 {
		t.Errorf("Next without a change = %v", describeEvents(r.conv, evs))
	}
	if got, want := r.lastRange(), (EntryRange{After: 2, Limit: 200, Reread: []EntryNo{2}}); !sameRange(got, want) {
		t.Errorf("range %+v, want %+v", got, want)
	}

	// New entries come once each, in order.
	r.add(replyEntry("r1"))
	r.add(tellEntry("s-known", false))
	r.add(userEntry("third", false))
	evs := mustNext(t, ctx, feed)
	if got, want := describeEvents(r.conv, evs), []string{"message 3", "message 4", "message 5"}; !slices.Equal(got, want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	if e := evs[0].(MessageEvent).Entry; e.Reply == nil || e.HTML != "<p>**done**</p>" {
		t.Errorf("reply entry = %+v, want its text rendered", e)
	}
	if e := evs[1].(MessageEvent).Entry; e.Tell == nil || e.Tell.SessionLabel == nil {
		t.Errorf("tell entry = %+v, want the session labelled", e.Tell)
	}
	if quiet := mustNext(t, ctx, feed); len(quiet) != 0 {
		t.Errorf("second Next = %v, want nothing", describeEvents(r.conv, quiet))
	}

	// A change of delivery of an unsettled entry gives one message.
	r.convs.updateEntry(r.conv, 2, func(e *Entry) { e.User.Delivery = DeliveryDelivered })
	evs = mustNext(t, ctx, feed)
	if got := messageNos(t, evs); !slices.Equal(got, []EntryNo{2}) || evs[0].(MessageEvent).Entry.User.Delivery != DeliveryDelivered {
		t.Errorf("after the delivery changed: %v", describeEvents(r.conv, evs))
	}
	if quiet := mustNext(t, ctx, feed); len(quiet) != 0 {
		t.Errorf("Next without a change = %v", describeEvents(r.conv, quiet))
	}

	// Entry 2 settles: one message, and it is no longer reread.
	r.convs.updateEntry(r.conv, 2, func(e *Entry) { e.Settled = true })
	evs = mustNext(t, ctx, feed)
	if got := messageNos(t, evs); !slices.Equal(got, []EntryNo{2}) || !evs[0].(MessageEvent).Entry.Settled {
		t.Errorf("after entry 2 settled: %v", describeEvents(r.conv, evs))
	}
	if got, want := r.lastRange(), (EntryRange{After: 5, Limit: 200, Reread: []EntryNo{2, 4, 5}}); !sameRange(got, want) {
		t.Errorf("range %+v, want %+v", got, want)
	}
	if quiet := mustNext(t, ctx, feed); len(quiet) != 0 {
		t.Errorf("Next without a change = %v", describeEvents(r.conv, quiet))
	}
	if got, want := r.lastRange(), (EntryRange{After: 5, Limit: 200, Reread: []EntryNo{4, 5}}); !sameRange(got, want) {
		t.Errorf("range after entry 2 settled %+v, want %+v", got, want)
	}

	// Every read after Open runs without the caller's transaction.
	for i, tx := range r.convs.txs[1:] {
		if tx != nil {
			t.Errorf("ReadEntries call %d of Next had a tx", i+1)
		}
	}
	cs := r.labels.calls()
	if len(cs) == 0 {
		t.Errorf("no Labels call for the tell entry")
	}
	for i, c := range cs {
		if !c.NilTx {
			t.Errorf("Labels call %d of Next had a tx", i)
		}
	}
}

// TestFeedNextPagesPastLimit checks that more new entries than one read returns
// all arrive once, in order, and that rereads stay within intake's bound.
func TestFeedNextPagesPastLimit(t *testing.T) {
	ctx := inTenant(t)
	r := newFeedRig(t, ctx)
	r.add(userEntry("first", true))
	_, feed := r.open(t, ctx, nil)
	for i := range 450 {
		r.add(userEntry(fmt.Sprintf("w%d", i), false))
	}
	if got := messageNos(t, mustNext(t, ctx, feed)); !slices.Equal(got, nosFrom(2, 451)) {
		t.Errorf("got %d messages %v, want 2 to 451 once each in order", len(got), got)
	}
	want := []EntryRange{{Tail: true, Limit: OpenEntriesLimit}, {After: 1, Limit: 200}, {After: 201, Limit: 200}, {After: 401, Limit: 200}}
	if !slices.EqualFunc(r.convs.ranges, want, sameRange) {
		t.Errorf("ranges %+v, want %+v", r.convs.ranges, want)
	}

	// Of more than 200 unsettled entries the newest 200 are reread.
	if evs := mustNext(t, ctx, feed); len(evs) != 0 {
		t.Errorf("Next without a change gave %d events", len(evs))
	}
	if got, want := r.lastRange(), (EntryRange{After: 451, Limit: 200, Reread: nosFrom(252, 451)}); !sameRange(got, want) {
		t.Errorf("range %+v, want %+v", got, want)
	}
}

// rememberedRuns returns how many runs f keeps as replied, whatever the type
// of the member holding them.
func rememberedRuns(f *conversationFeed) int {
	v := reflect.ValueOf(f).Elem().FieldByName("replied")
	switch {
	case v.Kind() == reflect.Map:
		return v.Len()
	case v.IsZero():
		return 0
	}
	return 1
}

// TestFeedStateBounded checks that a feed keeps only the run of the newest
// reply entry sent, the only run that can still be live, and no unsettled
// entry it no longer rereads.
func TestFeedStateBounded(t *testing.T) {
	ctx := inTenant(t)
	r := newFeedRig(t, ctx)
	_, feed := r.open(t, ctx, nil)
	for i := range 5 {
		r.add(replyEntry(ids.RunID(fmt.Sprintf("r%d", i))))
	}
	for range 250 {
		r.add(userEntry("w", false))
	}
	mustNext(t, ctx, feed)
	mustNext(t, ctx, feed)
	f := feed.(*conversationFeed)
	if n := rememberedRuns(f); n != 1 {
		t.Errorf("%d runs kept as replied, want 1", n)
	}
	if n := len(f.unsettled); n > feedReadLimit {
		t.Errorf("%d unsettled entries kept, want at most %d", n, feedReadLimit)
	}
	r.convs.setLive(r.conv, "r4", "late")
	if evs := mustNext(t, ctx, feed); len(evs) != 0 {
		t.Errorf("live text of the newest replied run gave %v", describeEvents(r.conv, evs))
	}
}

// TestFeedLiveReply checks the reply events: UTF-16 positions, new runs and
// restarts, and no live text of a run whose reply entry was sent.
func TestFeedLiveReply(t *testing.T) {
	ctx := inTenant(t)
	r := newFeedRig(t, ctx)
	o, feed := r.open(t, ctx, nil)
	if o.Live != nil {
		t.Fatalf("live %+v before any run", o.Live)
	}
	steps := []struct {
		name   string
		change func()
		want   []string
	}{
		{"first text", func() { r.convs.setLive(r.conv, "r1", "ab") }, []string{`reply r1 0 "ab"`}},
		{"outside the BMP", func() { r.convs.setLive(r.conv, "r1", "ab\U0001F600") }, []string{"reply r1 2 \"\U0001F600\""}},
		{"after it", func() { r.convs.setLive(r.conv, "r1", "ab\U0001F600cd") }, []string{`reply r1 4 "cd"`}},
		{"no change", func() {}, []string{}},
		{"a new run", func() { r.convs.setLive(r.conv, "r2", "x") }, []string{`reply r2 0 "x"`}},
		{"an entry and text", func() {
			r.add(userEntry("more", true))
			r.convs.setLive(r.conv, "r2", "xy")
		}, []string{"message 1", `reply r2 1 "y"`}},
		{"the run's reply entry and text", func() {
			r.add(replyEntry("r2"))
			r.convs.setLive(r.conv, "r2", "xyz")
		}, []string{"message 2"}},
		{"text of a replied run", func() { r.convs.setLive(r.conv, "r2", "xyzw") }, []string{}},
		{"a third run", func() { r.convs.setLive(r.conv, "r3", "abc") }, []string{`reply r3 0 "abc"`}},
		{"a restart at 0", func() { r.convs.scripted = &LiveReply{Run: "r3", From: 0, Text: "ab"} }, []string{`reply r3 0 "ab"`}},
		{"after the restart", func() { r.convs.setLive(r.conv, "r3", "abcd") }, []string{`reply r3 2 "cd"`}},
	}
	for _, s := range steps {
		s.change()
		if got := describeEvents(r.conv, mustNext(t, ctx, feed)); !slices.Equal(got, s.want) {
			t.Errorf("%s: events %v, want %v", s.name, got, s.want)
		}
	}
	if n, want := len(r.convs.froms), (LivePosition{Run: "r3", From: 2}); n == 0 || r.convs.froms[n-1] != want {
		t.Errorf("ReadLive positions %+v, want the last %+v", r.convs.froms, want)
	}

	// A snapshot holding the run's reply entry shows no live reply of it.
	r.convs.setLive(r.conv, "r2", "xyzw")
	o, feed = r.open(t, ctx, nil)
	if o.Live != nil {
		t.Errorf("live %+v although the run's reply entry is in the snapshot", o.Live)
	}
	r.convs.setLive(r.conv, "r2", "xyzwv")
	if evs := mustNext(t, ctx, feed); len(evs) != 0 {
		t.Errorf("Next after the snapshot = %v, want nothing", describeEvents(r.conv, evs))
	}
}

// TestFeedErrorsReturned checks that every port failure and a missing tenant
// fail Open and Next.
func TestFeedErrorsReturned(t *testing.T) {
	ctx := inTenant(t)
	if _, err := newConversationFeeds(conversationConfig{}); err == nil {
		t.Errorf("newConversationFeeds accepted an empty configuration")
	}
	r := newFeedRig(t, ctx)
	r.add(tellEntry("s-known", false))
	boom := errors.New("boom")
	failures := []struct {
		port string
		fail func()
	}{
		{"ReadEntries", func() { r.convs.failNext("ReadEntries", boom) }},
		{"ReadLive", func() { r.convs.failNext("ReadLive", boom) }},
		{"Labels", func() { r.labels.setFail(boom) }},
	}
	for _, f := range failures {
		f.fail()
		o, feed, err := r.feeds.Open(ctx, nil, r.conv)
		if !errors.Is(err, boom) || strings.Contains(err.Error(), "boom") || o != nil || feed != nil {
			t.Errorf("Open with %s failing = %+v, %v, %v; want the error", f.port, o, feed, err)
		}
		r.labels.setFail(nil)
	}
	_, feed := r.open(t, ctx, nil)
	for _, f := range failures {
		f.fail()
		if evs, err := feed.Next(ctx); !errors.Is(err, boom) || strings.Contains(err.Error(), "boom") || len(evs) != 0 {
			t.Errorf("Next with %s failing = %v, %v; want the error", f.port, describeEvents(r.conv, evs), err)
		}
		r.labels.setFail(nil)
	}

	bare := context.Background()
	if _, _, err := r.feeds.Open(bare, nil, r.conv); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Open without a tenant: %v", err)
	}
	if _, err := feed.Next(bare); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("Next without a tenant: %v", err)
	}
}
