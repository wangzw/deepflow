package dashboard

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

// testGuard bounds every wait of the stream tests in real time; reaching it
// only fails the test.
const testGuard = 5 * time.Second

// rigStart is the first reading of a streamRig's clock.
var rigStart = time.Date(2027, 1, 1, 10, 30, 0, 0, time.UTC)

// streamRig is a validated streamConfig over #132's doubles, with the doubles
// at hand: one fakeReader per block holding its zero value, one fakeSeq per
// source behind a waitCounter, fakeFeeds, a manual clock at rigStart, the
// location UTC and an empty SQLite database.
type streamRig struct {
	cfg     streamConfig
	readers map[BlockName]*fakeReader
	seqs    map[Source]*fakeSeq
	feeds   *fakeFeeds
	clock   *clocktest.Manual
	waits   *waitCounter
}

func newStreamRig(t *testing.T) *streamRig {
	t.Helper()
	rig := &streamRig{
		readers: map[BlockName]*fakeReader{},
		seqs:    map[Source]*fakeSeq{},
		feeds:   newFakeFeeds(),
		clock:   clocktest.New(rigStart),
		waits:   &waitCounter{},
	}
	var readers []BlockReader
	for _, n := range BlockNames() {
		v, _ := NewBlockValue(n)
		rig.readers[n] = newFakeReader(n, v)
		readers = append(readers, rig.readers[n])
	}
	waiters := fakeWaiters()
	for s, w := range waiters {
		rig.seqs[s] = w.(*fakeSeq)
	}
	cfg, err := streamConfig{
		DB: sqlitetest.Open(t).DB(), Readers: readers, Waiters: rig.waits.wrap(waiters),
		Feeds: rig.feeds, Clock: rig.clock, Location: time.UTC, PageVersion: "page-test",
	}.validate()
	if err != nil {
		t.Fatalf("validate the rig's configuration: %v", err)
	}
	rig.cfg = cfg
	return rig
}

// signal wakes every goroutine waiting on it at its next fire.
type signal struct {
	mu sync.Mutex
	ch chan struct{}
}

func (s *signal) wait() <-chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch == nil {
		s.ch = make(chan struct{})
	}
	return s.ch
}

func (s *signal) fire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ch != nil {
		close(s.ch)
		s.ch = nil
	}
}

// awaitSignal fails t unless cond holds within testGuard, checking it again at
// every fire of s. Call it from the test's goroutine.
func awaitSignal(t *testing.T, s *signal, what string, cond func() bool) {
	t.Helper()
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	for {
		woken := s.wait()
		if cond() {
			return
		}
		select {
		case <-woken:
		case <-guard.C:
			t.Fatalf("timed out waiting for %s", what)
		}
	}
}

// sentEvent is one event a fakeSink accepted. Deadline is the write deadline
// set since the previous Send, zero when none was.
type sentEvent struct {
	Name     string
	Data     []byte
	Deadline time.Time
}

// fakeSink records the events written to it through the two methods of
// *http.SSEWriter the stream uses. hold makes every Send block until release,
// holdAfter every Send once a number of events were accepted; failSends makes
// every later Send fail. As on a real connection, a deadline not after the
// current wall time fails the blocked Send and every later one with
// os.ErrDeadlineExceeded.
type fakeSink struct {
	mu       sync.Mutex
	events   []sentEvent
	deadline time.Time
	expired  chan struct{}
	gate     chan struct{}
	holdFrom int
	err      error
	blocked  int
	changed  signal
}

func newFakeSink() *fakeSink { return &fakeSink{expired: make(chan struct{})} }

func (s *fakeSink) SetWriteDeadline(d time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deadline = d
	if !d.IsZero() && !d.After(time.Now()) {
		select {
		case <-s.expired:
		default:
			close(s.expired)
		}
	}
	return nil
}

func (s *fakeSink) Send(event string, data []byte) error {
	s.mu.Lock()
	gate, expired := s.gate, s.expired
	if len(s.events) < s.holdFrom {
		gate = nil
	}
	if gate != nil {
		s.blocked++
	}
	s.mu.Unlock()
	if gate != nil {
		s.changed.fire()
		select {
		case <-gate:
		case <-expired:
		}
	}
	defer s.changed.fire()
	s.mu.Lock()
	defer s.mu.Unlock()
	if gate != nil {
		s.blocked--
	}
	select {
	case <-s.expired:
		return os.ErrDeadlineExceeded
	default:
	}
	if s.err != nil {
		return s.err
	}
	s.events = append(s.events, sentEvent{Name: event, Data: append([]byte(nil), data...), Deadline: s.deadline})
	s.deadline = time.Time{}
	return nil
}

func (s *fakeSink) hold() { s.holdAfter(0) }

func (s *fakeSink) holdAfter(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate == nil {
		s.gate = make(chan struct{})
	}
	s.holdFrom = n
}

func (s *fakeSink) release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate != nil {
		close(s.gate)
		s.gate = nil
	}
}

func (s *fakeSink) failSends(err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.err = err
}

// sent returns a copy of the events accepted so far.
func (s *fakeSink) sent() []sentEvent {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]sentEvent(nil), s.events...)
}

// awaitEvents waits until at least n events were accepted and returns them.
func (s *fakeSink) awaitEvents(t *testing.T, n int) []sentEvent {
	t.Helper()
	awaitSignal(t, &s.changed, "sent events", func() bool { return len(s.sent()) >= n })
	return s.sent()
}

// awaitBlocked waits until a Send is blocked by hold.
func (s *fakeSink) awaitBlocked(t *testing.T) {
	t.Helper()
	awaitSignal(t, &s.changed, "a blocked send", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.blocked > 0
	})
}

// waitCounter counts the WaitChange calls in progress on the waiters it wraps.
type waitCounter struct {
	mu      sync.Mutex
	active  int
	changed signal
}

type countedWaiter struct {
	changeseq.Waiter
	c *waitCounter
}

func (w countedWaiter) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	w.c.add(1)
	defer w.c.add(-1)
	return w.Waiter.WaitChange(ctx, seen)
}

// wrap returns Waiters with the same sources whose WaitChange calls c counts.
func (c *waitCounter) wrap(w Waiters) Waiters {
	out := Waiters{}
	for s, waiter := range w {
		out[s] = countedWaiter{Waiter: waiter, c: c}
	}
	return out
}

func (c *waitCounter) add(d int) {
	c.mu.Lock()
	c.active += d
	c.mu.Unlock()
	c.changed.fire()
}

func (c *waitCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.active
}

// awaitActive waits until exactly n WaitChange calls are in progress.
func (c *waitCounter) awaitActive(t *testing.T, n int) {
	t.Helper()
	awaitSignal(t, &c.changed, "active waits", func() bool { return c.count() == n })
}

// advanceWhenArmed waits until exactly n timers are armed on clk, then
// advances it by d. clk offers no notification, so the wait checks it every
// millisecond.
func advanceWhenArmed(t *testing.T, clk *clocktest.Manual, n int, d time.Duration) {
	t.Helper()
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for clk.Waiters() != n {
		select {
		case <-tick.C:
		case <-guard.C:
			t.Fatalf("timed out waiting for %d armed timers; %d are armed", n, clk.Waiters())
		}
	}
	clk.Advance(d)
}

// TestStreamFakes checks the stream test support: the sink records events with
// their deadlines and blocks, from the start or after a number of events,
// fails and expires like a connection; the counter follows the waits in
// progress; the clock helper advances once the timers are armed.
func TestStreamFakes(t *testing.T) {
	t.Run("sink", func(t *testing.T) {
		s := newFakeSink()
		deadline := time.Now().Add(time.Minute)
		s.SetWriteDeadline(deadline)
		if err := errors.Join(s.Send("snapshot", []byte(`{}`)), s.Send("ping", []byte(`{}`))); err != nil {
			t.Fatalf("Send: %v", err)
		}
		if ev := s.sent(); len(ev) != 2 || ev[0].Name != "snapshot" || !ev[0].Deadline.Equal(deadline) || !ev[1].Deadline.IsZero() {
			t.Fatalf("sent %+v, want snapshot with the deadline, then ping without one", ev)
		}

		done := make(chan error, 1)
		s.hold()
		go func() { done <- s.Send("update", []byte(`{}`)) }()
		s.awaitBlocked(t)
		if n := len(s.sent()); n != 2 {
			t.Fatalf("a blocked send was recorded: %d events", n)
		}
		s.release()
		if ev := s.awaitEvents(t, 3); ev[2].Name != "update" || <-done != nil {
			t.Fatalf("after release: %+v", ev)
		}

		boom := errors.New("boom")
		s.failSends(boom)
		if err := s.Send("ping", nil); !errors.Is(err, boom) {
			t.Fatalf("failing Send = %v, want %v", err, boom)
		}
		s.failSends(nil)

		s.hold()
		go func() { done <- s.Send("update", nil) }()
		s.awaitBlocked(t)
		s.SetWriteDeadline(time.Now().Add(-time.Second))
		select {
		case err := <-done:
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("blocked Send after a past deadline = %v", err)
			}
		case <-time.After(testGuard):
			t.Fatal("a past deadline did not end the blocked Send")
		}
		s.release()
		if err := s.Send("ping", nil); !errors.Is(err, os.ErrDeadlineExceeded) || len(s.sent()) != 3 {
			t.Fatalf("Send after a past deadline = %v with %d events", err, len(s.sent()))
		}
	})

	t.Run("sink hold after", func(t *testing.T) {
		s := newFakeSink()
		s.holdAfter(1)
		done := make(chan error, 1)
		go func() { done <- errors.Join(s.Send("snapshot", nil), s.Send("ping", nil)) }()
		s.awaitBlocked(t)
		if ev := s.sent(); len(ev) != 1 || ev[0].Name != "snapshot" {
			t.Fatalf("sent %+v while held after one event, want the snapshot", ev)
		}
		s.release()
		if err := <-done; err != nil || len(s.sent()) != 2 {
			t.Fatalf("after release: error %v, %d events", err, len(s.sent()))
		}
	})

	t.Run("wait counter", func(t *testing.T) {
		seq := newFakeSeq()
		c := &waitCounter{}
		w := c.wrap(Waiters{SourceIntake: seq})[SourceIntake]
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		done := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := w.WaitChange(ctx, 0)
				done <- err
			}()
		}
		c.awaitActive(t, 2)
		seq.Bump()
		if err := errors.Join(<-done, <-done); err != nil {
			t.Fatalf("WaitChange after a bump: %v", err)
		}
		c.awaitActive(t, 0)
		go func() {
			_, err := w.WaitChange(ctx, 1)
			done <- err
		}()
		c.awaitActive(t, 1)
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("WaitChange after cancel = %v", err)
		}
		c.awaitActive(t, 0)
	})

	t.Run("clock", func(t *testing.T) {
		clk := clocktest.New(rigStart)
		fired := make(chan time.Time, 1)
		go func() { fired <- <-clk.NewTimer(time.Second).C() }()
		advanceWhenArmed(t, clk, 1, time.Second)
		select {
		case at := <-fired:
			if !at.Equal(rigStart.Add(time.Second)) {
				t.Fatalf("timer fired at %s, want %s", at, rigStart.Add(time.Second))
			}
		case <-time.After(testGuard):
			t.Fatal("the timer did not fire")
		}
	})
}
