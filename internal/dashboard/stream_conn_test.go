package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/http"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ eventSink = (*http.SSEWriter)(nil)
	_ eventSink = (*fakeSink)(nil)
)

// rigMidnight is the first midnight after rigStart in a streamRig's location.
var rigMidnight = time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)

// testConn is a connection serveConn runs in its own goroutine; err is set
// before done closes.
type testConn struct {
	sink   *fakeSink
	cancel context.CancelCauseFunc
	done   chan struct{}
	err    error
}

// start runs a connection of project showing conv on hr's registry, writing
// to sink. At the end of the test it is cancelled, its sink released, and the
// test fails unless it ends.
func (hr *hubRig) start(t *testing.T, ctx context.Context, sink *fakeSink, project ids.ProjectID, conv ids.ConversationID) *testConn {
	t.Helper()
	ctx, cancel := context.WithCancelCause(ctx)
	c := &testConn{sink: sink, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(c.done)
		c.err = serveConn(ctx, hr.reg, sink, project, conv)
	}()
	t.Cleanup(func() {
		cancel(context.Canceled)
		sink.release()
		select {
		case <-c.done:
		case <-time.After(testGuard):
			t.Error("a connection did not end")
		}
	})
	return c
}

// connect starts a connection with a new sink and returns it with its first
// event decoded as a snapshot. The hub it joined must stop by the end of the
// test.
func (hr *hubRig) connect(t *testing.T, ctx context.Context, project ids.ProjectID, conv ids.ConversationID) (*testConn, SnapshotEvent) {
	t.Helper()
	c := hr.start(t, ctx, newFakeSink(), project, conv)
	snap := decodeEvent[SnapshotEvent](t, c.sink.awaitEvents(t, 1)[0], "snapshot")
	hr.trackHub(ctx, project)
	return c, snap
}

// trackHub makes the test fail unless the hub now registered for ctx's
// tenant and project stops by its end.
func (hr *hubRig) trackHub(ctx context.Context, project ids.ProjectID) {
	id, _ := tenant.FromContext(ctx)
	if h := hr.registered()[hubKey{tenant: id, project: project}]; h != nil {
		hr.track(h)
	}
}

// end waits for the connection to end and returns what serveConn returned.
func (c *testConn) end(t *testing.T) error {
	t.Helper()
	select {
	case <-c.done:
		return c.err
	case <-time.After(testGuard):
		t.Fatal("the connection did not end")
		return nil
	}
}

func decodeEvent[E any](t *testing.T, ev sentEvent, name string) E {
	t.Helper()
	var e E
	if ev.Name != name {
		t.Fatalf("event %s %s, want %s", ev.Name, ev.Data, name)
	}
	if err := json.Unmarshal(ev.Data, &e); err != nil {
		t.Fatalf("decode %s %s: %v", name, ev.Data, err)
	}
	return e
}

// requireEvent fails t unless ev is e as Encode writes it.
func requireEvent(t *testing.T, ev sentEvent, e Event) {
	t.Helper()
	name, data, err := Encode(e)
	if err != nil {
		t.Fatalf("encode %T: %v", e, err)
	}
	if ev.Name != name || !bytes.Equal(ev.Data, data) {
		t.Fatalf("event %s %s, want %s %s", ev.Name, ev.Data, name, data)
	}
}

func blockJSON(t *testing.T, v BlockValue) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("encode block %s: %v", v.Block(), err)
	}
	return data
}

func requireBlocks(t *testing.T, got, want map[BlockName]json.RawMessage) {
	t.Helper()
	if !maps.EqualFunc(got, want, func(a, b json.RawMessage) bool { return bytes.Equal(a, b) }) {
		t.Fatalf("blocks %s, want %s", got, want)
	}
}

func unitsValue(title string) BlockValue {
	return UnitsBlock{Units: []Unit{{ID: "ITEM-1", Title: title}}}
}

func nextCalls(f *fakeFeed) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nexts
}

func latestSerial(t *testing.T, sub *hubSub) uint64 {
	t.Helper()
	res, _, err := sub.latest()
	if err != nil || res == nil {
		t.Fatalf("latest result %v, error %v", res, err)
	}
	return res.serial
}

// awaitDeadlines waits until the deadlines armed on clk are exactly want, in
// firing order. clk offers no notification, so the wait checks every
// millisecond.
func awaitDeadlines(t *testing.T, clk *clocktest.Manual, want ...time.Time) {
	t.Helper()
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		got := clk.Deadlines()
		if slices.EqualFunc(got, want, time.Time.Equal) {
			return
		}
		select {
		case <-tick.C:
		case <-guard.C:
			t.Fatalf("armed deadlines %v, want %v", got, want)
		}
	}
}

func requireDeadlines(t *testing.T, clk *clocktest.Manual, want ...time.Time) {
	t.Helper()
	if got := clk.Deadlines(); !slices.EqualFunc(got, want, time.Time.Equal) {
		t.Fatalf("armed deadlines %v, want %v", got, want)
	}
}

var (
	testMessage = MessageEvent{Conversation: "conv-7", Entry: ConversationEntry{No: 4, Kind: EntryUser, Text: "hello"}}
	testReply   = ReplyEvent{Conversation: "conv-7", Run: "run-1", From: 0, Text: "Hi"}
)

// TestConnSnapshotFirst checks that the first event is a snapshot of every
// block read at the clock's reading, with the host-local date, the page
// version, the project or null, and a null conversation when none is named.
func TestConnSnapshotFirst(t *testing.T) {
	hr := newHubRig(t, func(c *streamConfig) { c.Location = time.FixedZone("UTC+14", 14*60*60) })
	hr.clock.Advance(1234 * time.Millisecond)
	hr.readers[BlockUnits].script(unitsValue("one"), nil)
	want := map[BlockName]json.RawMessage{}
	for _, n := range BlockNames() {
		v, _ := NewBlockValue(n)
		want[n] = blockJSON(t, v)
	}
	want[BlockUnits] = blockJSON(t, unitsValue("one"))

	for _, project := range []ids.ProjectID{"", "project-a"} {
		c, snap := hr.connect(t, inTenant(t), project, "")
		raw := string(c.sink.sent()[0].Data)
		if !snap.Now.Equal(rigStart.Add(1234*time.Millisecond)) || snap.Today != "2027-01-02" || snap.PageVersion != "page-test" {
			t.Errorf("project %q: now %s, today %s, page version %q; want the clock's reading, 2027-01-02, page-test",
				project, snap.Now, snap.Today, snap.PageVersion)
		}
		switch {
		case project == "" && (snap.Project != nil || !strings.Contains(raw, `"project":null`)):
			t.Errorf("without a project: %s; want project null", raw)
		case project != "" && (snap.Project == nil || *snap.Project != project):
			t.Errorf("with project %q: %s", project, raw)
		}
		if snap.Conversation != nil || !strings.Contains(raw, `"conversation":null`) {
			t.Errorf("project %q without a conversation: %s; want conversation null", project, raw)
		}
		requireBlocks(t, snap.Blocks, want)
	}
}

// TestConnSnapshotConversation checks that a named conversation is opened
// once, in the snapshot's transaction, and sent in the snapshot; that a gone
// one is sent as gone; and that a failing Open ends the connection with its
// error before any event.
func TestConnSnapshotConversation(t *testing.T) {
	t.Run("open", func(t *testing.T) {
		hr := newHubRig(t)
		open := OpenConversation{
			ID: "conv-7", Earlier: true,
			Entries: []ConversationEntry{{No: 51, Kind: EntryUser, Text: "hello", Time: rigStart}},
		}
		hr.feeds.add(open)
		_, snap := hr.connect(t, inTenant(t), "", "conv-7")
		got, _ := json.Marshal(snap.Conversation)
		want, _ := json.Marshal(open)
		if !bytes.Equal(got, want) {
			t.Errorf("conversation %s, want %s", got, want)
		}
		opens, reads := hr.reads.openCalls(), hr.reads.since(0)
		if len(opens) != 1 || opens[0].conv != "conv-7" || opens[0].tx == nil {
			t.Fatalf("Open calls %+v, want one of conv-7 with a transaction", opens)
		}
		if len(reads) != len(BlockNames()) {
			t.Fatalf("%d reads, want one per block", len(reads))
		}
		for _, r := range reads {
			if r.tx != opens[0].tx {
				t.Errorf("block %s read in another transaction than Open", r.block)
			}
		}
		hr.waits.awaitActive(t, len(Sources())+1)
	})

	t.Run("gone", func(t *testing.T) {
		hr := newHubRig(t)
		c, snap := hr.connect(t, inTenant(t), "", "conv-9")
		if snap.Conversation == nil || snap.Conversation.ID != "conv-9" || !snap.Conversation.Gone {
			t.Errorf("snapshot %s; want conversation conv-9 gone", c.sink.sent()[0].Data)
		}
	})

	t.Run("open fails", func(t *testing.T) {
		hr := newHubRig(t)
		boom := errors.New("boom")
		hr.feeds.failOpen(boom)
		c := hr.start(t, inTenant(t), newFakeSink(), "", "conv-7")
		if err := c.end(t); !errors.Is(err, boom) {
			t.Fatalf("connection ended with %v, want %v", err, boom)
		}
		if ev := c.sink.sent(); len(ev) != 0 {
			t.Errorf("sent %d events, want none", len(ev))
		}
		hr.waits.awaitActive(t, 0)
	})
}

// TestConnUpdatesOnlyChangedBlocks checks that a reread with the values last
// sent sends nothing and one with a changed block sends an update of that
// block alone, compared with what this connection last sent.
func TestConnUpdatesOnlyChangedBlocks(t *testing.T) {
	hr := newHubRig(t)
	c, snap := hr.connect(t, inTenant(t), "", "")
	keeper := hr.subscribe(t, inTenant(t), "")
	res := hr.bumpAndReread(t, keeper, latestSerial(t, keeper), 3, SourceLedger)

	hr.readers[BlockUnits].script(unitsValue("one"), nil)
	res = hr.bumpAndReread(t, keeper, res.serial, 3, SourceLedger)
	events := c.sink.awaitEvents(t, 2)
	up := decodeEvent[UpdateEvent](t, events[1], "update")
	if !up.Now.Equal(rigStart.Add(2*coalesceWindow)) || up.Today != "2027-01-01" {
		t.Errorf("update now %s, today %s; want the second reread's", up.Now, up.Today)
	}
	requireBlocks(t, up.Blocks, map[BlockName]json.RawMessage{BlockUnits: blockJSON(t, unitsValue("one"))})

	v, _ := NewBlockValue(BlockUnits)
	hr.readers[BlockUnits].script(v, nil)
	hr.bumpAndReread(t, keeper, res.serial, 3, SourceLedger)
	events = c.sink.awaitEvents(t, 3)
	up = decodeEvent[UpdateEvent](t, events[2], "update")
	requireBlocks(t, up.Blocks, map[BlockName]json.RawMessage{BlockUnits: snap.Blocks[BlockUnits]})
	if n := len(c.sink.sent()); n != 3 {
		t.Errorf("%d events, want the snapshot and two updates", n)
	}
}

// TestConnNewDaySendsAllBlocks checks that a result of another host-local day
// sends every block although none changed.
func TestConnNewDaySendsAllBlocks(t *testing.T) {
	hr := newHubRig(t)
	hr.clock.Set(rigMidnight.Add(-10 * time.Second))
	c, snap := hr.connect(t, inTenant(t), "", "")
	if snap.Today != "2027-01-01" {
		t.Fatalf("snapshot today %s", snap.Today)
	}
	awaitDeadlines(t, hr.clock, rigMidnight, rigMidnight.Add(-10*time.Second+pingInterval))
	hr.clock.Advance(10 * time.Second)
	up := decodeEvent[UpdateEvent](t, c.sink.awaitEvents(t, 2)[1], "update")
	if !up.Now.Equal(rigMidnight) || up.Today != "2027-01-02" {
		t.Errorf("update now %s, today %s; want midnight and 2027-01-02", up.Now, up.Today)
	}
	requireBlocks(t, up.Blocks, snap.Blocks)
}

// TestConnConversationEventsInOrder checks that an intake change leads, after
// the window, to one Next whose events are sent in order and once, that no
// other change calls Next, and that a change after the snapshot's read but
// before the connection waits, or during Next, is not lost.
func TestConnConversationEventsInOrder(t *testing.T) {
	t.Run("in order", func(t *testing.T) {
		hr := newHubRig(t)
		feed := hr.feeds.add(OpenConversation{ID: "conv-7", Entries: []ConversationEntry{}})
		feed.queue(testMessage, testReply)
		c, _ := hr.connect(t, inTenant(t), "", "conv-7")
		keeper := hr.subscribe(t, inTenant(t), "")
		hr.waits.awaitActive(t, len(Sources())+1)
		hr.bumpAndReread(t, keeper, latestSerial(t, keeper), 3, SourceLedger)

		// The rearm after the reply keeps the deadline the message's rearm set
		// unless the clock moves during the reply's write, so the clock moves
		// while that write is held.
		c.sink.holdAfter(2)
		hr.seqs[SourceIntake].Bump()
		advanceWhenArmed(t, hr.clock, 4, coalesceWindow-time.Millisecond)
		if n := nextCalls(feed); n != 0 {
			t.Fatalf("Next called %d times before the window ended", n)
		}
		hr.clock.Advance(time.Millisecond)
		c.sink.awaitBlocked(t)
		hr.clock.Advance(time.Second)
		c.sink.release()
		events := c.sink.awaitEvents(t, 3)
		requireEvent(t, events[1], testMessage)
		requireEvent(t, events[2], testReply)
		if n := nextCalls(feed); n != 1 {
			t.Errorf("Next called %d times, want once", n)
		}

		awaitDeadlines(t, hr.clock, hr.clock.Now().Add(pingInterval), rigMidnight)
		hr.clock.Advance(pingInterval)
		events = c.sink.awaitEvents(t, 4)
		if len(events) != 4 || events[3].Name != "ping" {
			t.Errorf("events %+v, want snapshot, message, reply and ping", events)
		}
	})

	t.Run("change before the wait", func(t *testing.T) {
		hr := newHubRig(t)
		feed := hr.feeds.add(OpenConversation{ID: "conv-7", Entries: []ConversationEntry{}})
		feed.queue(testMessage)
		sink := newFakeSink()
		sink.hold()
		hr.start(t, inTenant(t), sink, "", "conv-7")
		sink.awaitBlocked(t)
		hr.trackHub(inTenant(t), "")
		hr.waits.awaitActive(t, len(Sources()))
		hr.seqs[SourceIntake].Bump()
		sink.release()
		advanceWhenArmed(t, hr.clock, 4, coalesceWindow)
		events := sink.awaitEvents(t, 2)
		decodeEvent[SnapshotEvent](t, events[0], "snapshot")
		requireEvent(t, events[1], testMessage)
	})

	t.Run("change during Next", func(t *testing.T) {
		var hr *hubRig
		// The change waits until the hub's reread has read conversations, so
		// that reread recorded the sequences before it and the hub wakes again.
		bump := func() {
			guard := time.After(testGuard)
			for {
				woken := hr.reads.changed.wait()
				if readsOf(hr.reads.since(0), "")[BlockConversations] >= 2 {
					hr.seqs[SourceIntake].Bump()
					return
				}
				select {
				case <-woken:
				case <-guard:
					return
				}
			}
		}
		hr = newHubRig(t, func(c *streamConfig) { c.Feeds = bumpingFeeds{ConversationFeeds: c.Feeds, bump: bump} })
		feed := hr.feeds.add(OpenConversation{ID: "conv-7", Entries: []ConversationEntry{}})
		feed.queue(testMessage)
		feed.queue(testReply)
		c, _ := hr.connect(t, inTenant(t), "", "conv-7")
		hr.waits.awaitActive(t, len(Sources())+1)
		hr.seqs[SourceIntake].Bump()
		advanceWhenArmed(t, hr.clock, 4, coalesceWindow)
		requireEvent(t, c.sink.awaitEvents(t, 2)[1], testMessage)
		advanceWhenArmed(t, hr.clock, 4, coalesceWindow)
		requireEvent(t, c.sink.awaitEvents(t, 3)[2], testReply)
	})
}

// bumpingFeeds opens feeds whose first Next calls bump before it returns.
type bumpingFeeds struct {
	ConversationFeeds
	bump func()
}

func (f bumpingFeeds) Open(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (*OpenConversation, ConversationFeed, error) {
	o, feed, err := f.ConversationFeeds.Open(ctx, tx, conv)
	if feed != nil {
		feed = &bumpingFeed{ConversationFeed: feed, bump: f.bump}
	}
	return o, feed, err
}

type bumpingFeed struct {
	ConversationFeed
	bump func()
	once sync.Once
}

func (f *bumpingFeed) Next(ctx context.Context) ([]Event, error) {
	events, err := f.ConversationFeed.Next(ctx)
	f.once.Do(f.bump)
	return events, err
}

// TestConnPingAfterQuiet checks that ping follows 20 s without an event and
// that an event sent in between restarts the 20 s.
func TestConnPingAfterQuiet(t *testing.T) {
	start := rigStart.Add(time.Second)
	// connect returns a connection whose snapshot write ended at start. The
	// rearm after the write keeps the deadline the ping timer had unless the
	// clock moved during the write, so the clock moves while it is held.
	connect := func(t *testing.T, hr *hubRig) *testConn {
		t.Helper()
		sink := newFakeSink()
		sink.hold()
		c := hr.start(t, inTenant(t), sink, "", "")
		sink.awaitBlocked(t)
		hr.trackHub(inTenant(t), "")
		hr.clock.Set(start)
		sink.release()
		awaitDeadlines(t, hr.clock, start.Add(pingInterval), rigMidnight)
		decodeEvent[SnapshotEvent](t, sink.sent()[0], "snapshot")
		return c
	}

	t.Run("quiet", func(t *testing.T) {
		hr := newHubRig(t)
		c := connect(t, hr)
		hr.clock.Advance(pingInterval - time.Millisecond)
		requireDeadlines(t, hr.clock, start.Add(pingInterval), rigMidnight)
		hr.clock.Advance(time.Millisecond)
		if ev := c.sink.awaitEvents(t, 2)[1]; ev.Name != "ping" || string(ev.Data) != "{}" {
			t.Fatalf("event %s %s, want ping {}", ev.Name, ev.Data)
		}
		awaitDeadlines(t, hr.clock, start.Add(2*pingInterval), rigMidnight)
	})

	t.Run("update at 15 s", func(t *testing.T) {
		hr := newHubRig(t)
		c := connect(t, hr)
		hr.clock.Advance(15*time.Second - coalesceWindow)
		hr.readers[BlockUnits].script(unitsValue("one"), nil)
		hr.seqs[SourceLedger].Bump()
		awaitDeadlines(t, hr.clock, start.Add(15*time.Second), start.Add(pingInterval), rigMidnight)
		hr.clock.Advance(coalesceWindow)
		decodeEvent[UpdateEvent](t, c.sink.awaitEvents(t, 2)[1], "update")
		ping := start.Add(35 * time.Second)
		awaitDeadlines(t, hr.clock, ping, rigMidnight)
		hr.clock.Advance(pingInterval - time.Millisecond)
		requireDeadlines(t, hr.clock, ping, rigMidnight)
		hr.clock.Advance(time.Millisecond)
		if ev := c.sink.awaitEvents(t, 3)[2]; ev.Name != "ping" {
			t.Fatalf("event %s %s at 35 s, want ping", ev.Name, ev.Data)
		}
	})
}

// TestConnSlowDoesNotBlockOthers checks that while one connection's write is
// blocked another connection of the project receives every update, and that
// the blocked one then sends a single update with the newest values.
func TestConnSlowDoesNotBlockOthers(t *testing.T) {
	hr := newHubRig(t)
	var conns [2]*testConn
	for i := range conns {
		sink := newFakeSink()
		sink.hold()
		conns[i] = hr.start(t, inTenant(t), sink, "project-a", "")
		sink.awaitBlocked(t)
	}
	hr.trackHub(inTenant(t), "project-a")
	slow, fast := conns[0], conns[1]
	// A connection rearms its ping timer after the snapshot write, at the same
	// deadline unless the clock moved during the write, so it moves here to
	// make the rearms visible before the ping is due.
	hr.clock.Advance(time.Second)
	slow.sink.release()
	fast.sink.release()
	ping := rigStart.Add(time.Second + pingInterval)
	awaitDeadlines(t, hr.clock, ping, ping, rigMidnight)
	for _, c := range conns {
		decodeEvent[SnapshotEvent](t, c.sink.sent()[0], "snapshot")
	}
	slow.sink.hold()
	hr.clock.Advance(pingInterval)
	slow.sink.awaitBlocked(t)
	fast.sink.awaitEvents(t, 2)

	titles := []string{"one", "two", "three"}
	for i, title := range titles {
		hr.readers[BlockUnits].script(unitsValue(title), nil)
		hr.seqs[SourceLedger].Bump()
		// The slow connection's ping timer fired and is not rearmed while its write is blocked.
		advanceWhenArmed(t, hr.clock, 3, coalesceWindow)
		up := decodeEvent[UpdateEvent](t, fast.sink.awaitEvents(t, 3+i)[2+i], "update")
		requireBlocks(t, up.Blocks, map[BlockName]json.RawMessage{BlockUnits: blockJSON(t, unitsValue(title))})
	}
	if n := len(slow.sink.sent()); n != 1 {
		t.Fatalf("the blocked connection recorded %d events, want its snapshot", n)
	}

	slow.sink.release()
	events := slow.sink.awaitEvents(t, 3)
	if events[1].Name != "ping" {
		t.Fatalf("the blocked write completed as %s", events[1].Name)
	}
	up := decodeEvent[UpdateEvent](t, events[2], "update")
	requireBlocks(t, up.Blocks, map[BlockName]json.RawMessage{BlockUnits: blockJSON(t, unitsValue(titles[2]))})
	if n := len(slow.sink.sent()); n != 3 {
		t.Errorf("the released connection recorded %d events, want snapshot, ping and one update", n)
	}
}

// TestConnWriteDeadlineEachWrite checks that every write is preceded by a
// deadline of the write timeout from the wall clock, and that a failing write
// ends only its connection, with an Info record and no error.
func TestConnWriteDeadlineEachWrite(t *testing.T) {
	hr := newHubRig(t)
	var logs syncBuffer
	ctx := log.WithLogger(inTenant(t), slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	feed := hr.feeds.add(OpenConversation{ID: "conv-7", Entries: []ConversationEntry{}})
	feed.queue(testMessage)
	type span struct{ from, to time.Time }
	var spans []span
	wrote := func(from time.Time) { spans = append(spans, span{from: from, to: time.Now()}) }

	from := time.Now()
	a, _ := hr.connect(t, ctx, "", "conv-7")
	wrote(from)
	b, _ := hr.connect(t, inTenant(t), "", "")
	hr.waits.awaitActive(t, len(Sources())+1)

	from = time.Now()
	hr.readers[BlockUnits].script(unitsValue("one"), nil)
	hr.seqs[SourceLedger].Bump()
	advanceWhenArmed(t, hr.clock, 4, coalesceWindow)
	a.sink.awaitEvents(t, 2)
	wrote(from)
	b.sink.awaitEvents(t, 2)

	from = time.Now()
	hr.seqs[SourceIntake].Bump()
	// Both connections rearm their ping only after the update is recorded.
	awaitDeadlines(t, hr.clock, rigStart.Add(2*coalesceWindow), rigStart.Add(2*coalesceWindow),
		rigStart.Add(coalesceWindow+pingInterval), rigStart.Add(coalesceWindow+pingInterval), rigMidnight)
	hr.clock.Advance(coalesceWindow)
	a.sink.awaitEvents(t, 3)
	wrote(from)
	// The hub's read for intake, after the two snapshots' reads, must record
	// the sequences before the ledger moves below, or it reads that change too.
	hr.awaitReads(t, BlockConversations, "", 3)

	from = time.Now()
	awaitDeadlines(t, hr.clock, rigStart.Add(coalesceWindow+pingInterval), rigStart.Add(2*coalesceWindow+pingInterval), rigMidnight)
	hr.clock.Advance(pingInterval)
	a.sink.awaitEvents(t, 4)
	wrote(from)
	b.sink.awaitEvents(t, 3)

	events := a.sink.sent()
	if len(events) != len(spans) {
		t.Fatalf("%d events, want %d", len(events), len(spans))
	}
	for i, ev := range events {
		lo, hi := spans[i].from.Add(defaultWriteTimeout), spans[i].to.Add(defaultWriteTimeout)
		if ev.Deadline.Before(lo) || ev.Deadline.After(hi) {
			t.Errorf("%s written with deadline %s, want between %s and %s", ev.Name, ev.Deadline, lo, hi)
		}
	}

	a.sink.failSends(errors.New("connection reset"))
	hr.readers[BlockUnits].script(unitsValue("two"), nil)
	hr.seqs[SourceLedger].Bump()
	awaitDeadlines(t, hr.clock, rigStart.Add(3*coalesceWindow+pingInterval),
		rigStart.Add(2*coalesceWindow+2*pingInterval), rigStart.Add(2*coalesceWindow+2*pingInterval), rigMidnight)
	hr.clock.Advance(coalesceWindow)
	if err := a.end(t); err != nil {
		t.Fatalf("a connection whose write failed ended with %v, want no error", err)
	}
	for i, title := range []string{"two", "three"} {
		if i > 0 {
			hr.readers[BlockUnits].script(unitsValue(title), nil)
			hr.seqs[SourceLedger].Bump()
			advanceWhenArmed(t, hr.clock, 3, coalesceWindow)
		}
		up := decodeEvent[UpdateEvent](t, b.sink.awaitEvents(t, 4+i)[3+i], "update")
		requireBlocks(t, up.Blocks, map[BlockName]json.RawMessage{BlockUnits: blockJSON(t, unitsValue(title))})
	}
	out := logs.String()
	if !strings.Contains(out, `"level":"INFO","msg":"dashboard: a stream connection ended on a failed write"`) ||
		strings.Contains(out, `"level":"WARN"`) || strings.Contains(out, `"level":"ERROR"`) {
		t.Errorf("records %s; want the failed write at Info and nothing above", out)
	}
}

// TestConnEnds checks that a connection ends without error when its context
// ends or drains, and with the error when its hub fails or Next fails, and
// that in each case it leaves the hub and its wait for intake ends.
func TestConnEnds(t *testing.T) {
	boom := errors.New("boom")
	hubWaits := len(Sources())
	for _, tc := range []struct {
		name  string
		end   func(t *testing.T, hr *hubRig, c *testConn, feed *fakeFeed)
		want  error
		waits int
	}{
		{"context", func(_ *testing.T, _ *hubRig, c *testConn, _ *fakeFeed) { c.cancel(context.Canceled) }, nil, hubWaits},
		{"draining", func(_ *testing.T, _ *hubRig, c *testConn, _ *fakeFeed) { c.cancel(http.ErrDraining) }, nil, hubWaits},
		{"hub failure", func(t *testing.T, hr *hubRig, _ *testConn, _ *fakeFeed) {
			hr.reads.failFor("", boom)
			hr.seqs[SourceLedger].Bump()
			advanceWhenArmed(t, hr.clock, 3, coalesceWindow)
		}, boom, 0},
		{"next failure", func(t *testing.T, hr *hubRig, _ *testConn, feed *fakeFeed) {
			feed.failNext(boom)
			hr.seqs[SourceIntake].Bump()
			advanceWhenArmed(t, hr.clock, 4, coalesceWindow)
		}, boom, hubWaits},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hr := newHubRig(t)
			feed := hr.feeds.add(OpenConversation{ID: "conv-7", Entries: []ConversationEntry{}})
			c, _ := hr.connect(t, inTenant(t), "", "conv-7")
			keeper := hr.subscribe(t, inTenant(t), "")
			hr.waits.awaitActive(t, hubWaits+1)
			tc.end(t, hr, c, feed)
			err := c.end(t)
			if (tc.want == nil && err != nil) || (tc.want != nil && !errors.Is(err, tc.want)) {
				t.Fatalf("connection ended with %v, want %v", err, tc.want)
			}
			hr.waits.awaitActive(t, tc.waits)
			hr.reg.mu.Lock()
			subs := keeper.h.subs
			hr.reg.mu.Unlock()
			if subs != 1 {
				t.Errorf("the hub has %d subscribers, want only the one that stayed", subs)
			}
		})
	}
}

// TestConnFailedWriteLogsClassOfError checks that the record of a failed
// write carries the class of the error and no trace of its text.
func TestConnFailedWriteLogsClassOfError(t *testing.T) {
	const leak = "/var/lib/deepflow/leak.sock"
	hr := newHubRig(t)
	var logs syncBuffer
	ctx := log.WithLogger(inTenant(t), slog.New(slog.NewJSONHandler(&logs, nil)))
	hr.subscribe(t, ctx, "")
	sink := newFakeSink()
	sink.failSends(errors.New("write unix " + leak + ": broken pipe"))
	c := hr.start(t, ctx, sink, "", "")
	if err := c.end(t); err != nil {
		t.Fatalf("a connection whose write failed ended with %v, want no error", err)
	}
	out := logs.String()
	if !strings.Contains(out, `"msg":"dashboard: a stream connection ended on a failed write"`) ||
		!strings.Contains(out, `"error_class":"failed"`) || strings.Contains(out, leak) {
		t.Errorf("records %s; want the failed write with its class and no trace of %s", out, leak)
	}
}
