package dashboard

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	nethttp "net/http"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// pingInterval is how long a connection stays quiet before it sends ping.
const pingInterval = 20 * time.Second

// eventSink receives the events of one connection; *http.SSEWriter satisfies
// it.
type eventSink interface {
	SetWriteDeadline(deadline time.Time) error
	Send(event string, data []byte) error
}

// writeFailure is the error of a write of an event that did not complete.
type writeFailure struct{ err error }

func (f writeFailure) Error() string { return "dashboard: write an event: " + f.err.Error() }

func (f writeFailure) Unwrap() error { return f.err }

// serveConn runs one connection of the stream on the hub of ctx's tenant and
// project, writing to sink (design-dashboard "一个连接的处理"): the snapshot,
// carrying conv when it is not empty, then updates, the events of the open
// conversation and pings. Each event goes through Encode and is written after
// setting a write deadline WriteTimeout from the wall clock. The hub and its
// other connections go on while a write is blocked. It returns nil when ctx
// ends and when a write fails, logging the class of the failure at Info (at
// Debug once ctx has ended); otherwise it returns the error that ended the
// hub, Open's or Next's error, or the error of a sink that supports no write
// deadline. When it returns, the connection has left the hub and no wait of
// its own is in progress.
func serveConn(ctx context.Context, hubs *hubRegistry, sink eventSink, project ids.ProjectID, conv ids.ConversationID) error {
	err := runConn(ctx, hubs, sink, project, conv)
	var failed writeFailure
	switch {
	case errors.As(err, &failed):
		level := slog.LevelInfo
		if ctx.Err() != nil {
			level = slog.LevelDebug
		}
		log.FromContext(ctx).Log(ctx, level, "dashboard: a stream connection ended on a failed write",
			"project", string(project), "error_class", errclass.Of(failed.err))
		return nil
	case ctx.Err() != nil:
		return nil
	}
	return err
}

func runConn(ctx context.Context, hubs *hubRegistry, sink eventSink, project ids.ProjectID, conv ids.ConversationID) error {
	ctx, cancel := context.WithCancel(ctx)
	var watching sync.WaitGroup
	defer watching.Wait()
	defer cancel()
	sub, err := hubs.subscribe(ctx, project)
	if err != nil {
		return err
	}
	defer sub.leave()
	snap, err := sub.snapshot(ctx, conv)
	if err != nil {
		return err
	}
	c := &streamConn{cfg: hubs.cfg, sink: sink, sub: sub, ping: hubs.cfg.Clock.NewTimer(pingInterval)}
	defer c.stopTimers()
	if err = c.sendSnapshot(project, snap); err != nil {
		return err
	}
	if snap.feed != nil && !snap.conversation.Gone {
		c.conv = convWatch{
			id: conv, feed: snap.feed, waiter: c.cfg.Waiters[SourceIntake],
			seen: snap.result.seqs[SourceIntake], wake: make(chan struct{}, 1),
		}
		waiter, seen, wake := c.conv.waiter, c.conv.seen, c.conv.wake
		watching.Go(func() { watchIntake(ctx, waiter, seen, wake) })
	}
	for {
		if err = c.step(ctx); err != nil {
			return err
		}
	}
}

// streamConn is the state of one connection, owned by its goroutine. serial
// and today are those of the last hub result sent from, and sent is that
// result's blocks: a block an update left out had the same bytes, so sent
// holds what the connection last sent of every block.
type streamConn struct {
	cfg    streamConfig
	sink   eventSink
	sub    *hubSub
	serial uint64
	today  Date
	sent   map[BlockName]json.RawMessage
	ping   clock.Timer
	conv   convWatch
}

// convWatch follows the open conversation; its zero value, whose channel and
// timer are nil, follows none. seen is the intake sequence recorded before
// the latest Next, or by the snapshot's read before the first.
type convWatch struct {
	id     ids.ConversationID
	feed   ConversationFeed
	waiter changeseq.Waiter
	seen   uint64
	wake   chan struct{}
	window clock.Timer
}

// step sends an update when the hub has a newer result, then handles one of:
// the end of ctx, a newer result, the ping timer, an intake wake, the end of
// the conversation's window.
func (c *streamConn) step(ctx context.Context) error {
	res, changed, err := c.sub.latest()
	if err != nil {
		return err
	}
	if res != nil && res.serial > c.serial {
		if err = c.sendUpdate(res); err != nil {
			return err
		}
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-changed:
	case <-c.ping.C():
		return c.send(PingEvent{})
	case <-c.conv.wake:
		if c.conv.window == nil && c.conv.waiter.ChangeSeq() != c.conv.seen {
			c.conv.window = c.cfg.Clock.NewTimer(coalesceWindow)
		}
	case <-timerC(c.conv.window):
		return c.pull(ctx)
	}
	return nil
}

func (c *streamConn) sendSnapshot(project ids.ProjectID, snap hubSnapshot) error {
	res := snap.result
	e := SnapshotEvent{
		Now: res.now, Today: res.today, PageVersion: c.cfg.PageVersion,
		Blocks: res.blocks, Conversation: snap.conversation,
	}
	if project != "" {
		e.Project = &project
	}
	if err := c.send(e); err != nil {
		return err
	}
	c.serial, c.today, c.sent = res.serial, res.today, res.blocks
	return nil
}

// sendUpdate sends the blocks of res whose bytes differ from those last sent,
// every block when res is of another day, and nothing when none differs.
func (c *streamConn) sendUpdate(res *hubResult) error {
	blocks := map[BlockName]json.RawMessage{}
	for _, n := range BlockNames() {
		if res.today != c.today || !bytes.Equal(res.blocks[n], c.sent[n]) {
			blocks[n] = res.blocks[n]
		}
	}
	if len(blocks) > 0 {
		if err := c.send(UpdateEvent{Now: res.now, Today: res.today, Blocks: blocks}); err != nil {
			return err
		}
	}
	c.serial, c.today, c.sent = res.serial, res.today, res.blocks
	return nil
}

// pull sends, in order, the events Next returns.
func (c *streamConn) pull(ctx context.Context) error {
	c.conv.window = nil
	// Record before Next, so a change during Next wakes the connection again.
	c.conv.seen = c.conv.waiter.ChangeSeq()
	events, err := c.conv.feed.Next(ctx)
	if err != nil {
		return fmt.Errorf("dashboard: next events of conversation %s: %w", c.conv.id, err)
	}
	for _, e := range events {
		if err = c.send(e); err != nil {
			return err
		}
	}
	return nil
}

// send encodes e and writes it after setting the write deadline, then rearms
// the ping timer. A failed write returns a writeFailure; a sink that supports
// no write deadline returns an error matching net/http.ErrNotSupported.
func (c *streamConn) send(e Event) error {
	name, data, err := Encode(e)
	if err != nil {
		return err
	}
	if err = c.sink.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout)); err != nil {
		if errors.Is(err, nethttp.ErrNotSupported) {
			return fmt.Errorf("dashboard: set the write deadline of an event: %w", err)
		}
		return writeFailure{err: err}
	}
	if err = c.sink.Send(name, data); err != nil {
		return writeFailure{err: err}
	}
	c.ping.Reset(pingInterval)
	return nil
}

func (c *streamConn) stopTimers() {
	c.ping.Stop()
	if c.conv.window != nil {
		c.conv.window.Stop()
	}
}

// watchIntake signals wake each time the intake sequence grows past seen; a
// signal already pending absorbs the next.
func watchIntake(ctx context.Context, w changeseq.Waiter, seen uint64, wake chan<- struct{}) {
	for {
		seq, err := w.WaitChange(ctx, seen)
		if err != nil {
			// WaitChange fails only when ctx ends; the hub waits on the same
			// waiter and ends this connection should it break.
			return
		}
		seen = seq
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}
