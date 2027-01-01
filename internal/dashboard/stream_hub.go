package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	// coalesceWindow is how long a hub waits after the first wake before it
	// records the sequences and rereads.
	coalesceWindow = 200 * time.Millisecond
	// usageInterval is the shortest time between two reads of the usage block
	// caused by changes.
	usageInterval = 5 * time.Second
)

// requestLogKeys are the logger attributes that identify one request on a
// public route. They are speed's observability.TraceIDKey and SpanIDKey,
// written out because that package brings the OpenTelemetry SDK into the
// module.
var requestLogKeys = []string{"trace_id", "span_id"}

// errHubStopped is returned to a subscriber whose hub stopped because every
// subscriber left.
var errHubStopped = errors.New("dashboard: the shared reader stopped")

// hubRegistry holds the running hubs, one per tenant and project, the empty
// project being a key of its own (design-dashboard "一个连接的处理"). Safe for
// concurrent use.
type hubRegistry struct {
	cfg streamConfig

	mu   sync.Mutex
	hubs map[hubKey]*hub
}

type hubKey struct {
	tenant  tenant.ID
	project ids.ProjectID
}

// newHubRegistry returns an empty registry whose hubs read with cfg, which
// must have passed validate.
func newHubRegistry(cfg streamConfig) *hubRegistry {
	return &hubRegistry{cfg: cfg, hubs: map[hubKey]*hub{}}
}

// hubResult is one state a hub published: the JSON of all ten blocks, the
// sequence vector recorded before the read that produced it, that read's Now
// and its host-local date. A hub numbers its results 1, 2, 3 and so on. A
// published result is never changed.
type hubResult struct {
	serial uint64
	seqs   seqVector
	now    time.Time
	today  Date
	blocks map[BlockName]json.RawMessage
}

// hubSnapshot is what a snapshot request receives: the result of the read
// that served it and, when the request named a conversation, what Open
// returned in that read's transaction.
type hubSnapshot struct {
	result       *hubResult
	conversation *OpenConversation
	feed         ConversationFeed
}

type snapshotRequest struct {
	conv  ids.ConversationID
	reply chan snapshotReply
}

type snapshotReply struct {
	snap hubSnapshot
	err  error
}

// hub is the shared reader of one key. Its goroutines, one wait per source
// and the loop, end when ctx ends; done is closed after the last of them.
type hub struct {
	reg    *hubRegistry
	key    hubKey
	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	kick   chan struct{}
	done   chan struct{}
	subs   int // guarded by reg.mu

	mu      sync.Mutex
	latest  *hubResult
	changed chan struct{}
	ended   bool
	err     error
	queue   []*snapshotRequest
}

// hubSub is one subscriber of a hub.
type hubSub struct {
	h    *hub
	once sync.Once
}

// subscribe adds a subscriber to the hub of ctx's tenant and project, and
// starts that hub when there is none or the one there failed. A new hub runs
// on ctx's values, without its cancellation and without the request's
// identity in its logger; readers and ConversationFeeds.Open receive that
// context. It returns tenant.ErrNoTenantInContext when ctx has no tenant. The
// caller calls leave when done.
func (r *hubRegistry) subscribe(ctx context.Context, project ids.ProjectID) (*hubSub, error) {
	id, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, tenant.ErrNoTenantInContext
	}
	key := hubKey{tenant: id, project: project}
	r.mu.Lock()
	defer r.mu.Unlock()
	h := r.hubs[key]
	if h == nil || h.failed() {
		h = r.start(ctx, key)
		r.hubs[key] = h
	}
	h.subs++
	return &hubSub{h: h}, nil
}

func (r *hubRegistry) start(ctx context.Context, key hubKey) *hub {
	h := &hub{
		reg: r, key: key, changed: make(chan struct{}),
		wake: make(chan struct{}, 1), kick: make(chan struct{}, 1), done: make(chan struct{}),
	}
	h.ctx, h.cancel = context.WithCancel(log.WithoutAttrs(context.WithoutCancel(ctx), requestLogKeys...))
	go h.run(recordSeqs(r.cfg.Waiters))
	return h
}

// leave removes the subscriber. The last one to leave removes the hub from
// the registry and stops it without waiting for its goroutines. Calling leave
// again does nothing.
func (s *hubSub) leave() {
	s.once.Do(func() {
		h, r := s.h, s.h.reg
		r.mu.Lock()
		h.subs--
		last := h.subs == 0
		if last && r.hubs[h.key] == h {
			delete(r.hubs, h.key)
		}
		r.mu.Unlock()
		if last {
			h.cancel()
		}
	})
}

// latest returns the hub's newest result, nil before the first, and a
// channel closed when a newer one is published or the hub fails. After a
// failure it returns the error that ended the hub, with the last result.
func (s *hubSub) latest() (*hubResult, <-chan struct{}, error) {
	h := s.h
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.latest, h.changed, h.err
}

// snapshot asks the hub for a read of every block. The hub serves it between
// its other reads, together with every request waiting at that moment, and
// publishes the result as its latest. A non-empty conv is opened with
// ConversationFeeds.Open in that read's transaction. It returns Open's error
// for this request alone, the error that ended the hub, ctx's error, or
// errHubStopped.
func (s *hubSub) snapshot(ctx context.Context, conv ids.ConversationID) (hubSnapshot, error) {
	h := s.h
	req := &snapshotRequest{conv: conv, reply: make(chan snapshotReply, 1)}
	h.mu.Lock()
	if h.ended {
		err := h.err
		h.mu.Unlock()
		return hubSnapshot{}, err
	}
	h.queue = append(h.queue, req)
	h.mu.Unlock()
	select {
	case h.kick <- struct{}{}:
	default:
	}
	select {
	case rep := <-req.reply:
		return rep.snap, rep.err
	case <-ctx.Done():
		return hubSnapshot{}, ctx.Err()
	case <-h.done:
		select {
		case rep := <-req.reply:
			return rep.snap, rep.err
		default:
			return hubSnapshot{}, h.failure()
		}
	}
}

func (h *hub) failed() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.ended
}

func (h *hub) failure() error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.err != nil {
		return h.err
	}
	return errHubStopped
}

// end fails the hub with err: subscribers see it, waiting snapshot requests
// receive it, and the hub leaves the registry and stops. Only the first call
// counts.
func (h *hub) end(err error) {
	h.mu.Lock()
	if h.ended {
		h.mu.Unlock()
		return
	}
	h.ended, h.err = true, err
	queued := h.queue
	h.queue = nil
	close(h.changed)
	h.mu.Unlock()
	for _, req := range queued {
		req.reply <- snapshotReply{err: err}
	}
	h.reg.mu.Lock()
	if h.reg.hubs[h.key] == h {
		delete(h.reg.hubs, h.key)
	}
	h.reg.mu.Unlock()
	h.cancel()
}

func (h *hub) publish(res *hubResult) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.ended {
		return
	}
	h.latest = res
	close(h.changed)
	h.changed = make(chan struct{})
}

func (h *hub) takeQueue() []*snapshotRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	q := h.queue
	h.queue = nil
	return q
}

// watch wakes the loop each time the sequence of s grows past seen; a wake
// already pending absorbs the next.
func (h *hub) watch(s Source, w changeseq.Waiter, seen uint64) {
	for {
		seq, err := w.WaitChange(h.ctx, seen)
		if err != nil {
			if h.ctx.Err() == nil {
				h.end(fmt.Errorf("dashboard: wait for changes of %s: %w", s, err))
			}
			return
		}
		seen = seq
		select {
		case h.wake <- struct{}{}:
		default:
		}
	}
}

func (h *hub) run(start seqVector) {
	defer close(h.done)
	var waits sync.WaitGroup
	defer waits.Wait()
	defer h.cancel()
	for s, w := range h.reg.cfg.Waiters {
		waits.Go(func() { h.watch(s, w, start[s]) })
	}
	l := &hubLoop{h: h, cfg: h.reg.cfg, last: start}
	l.midnight = l.cfg.Clock.NewTimer(l.untilMidnight())
	defer l.stopTimers()
	for l.step() {
	}
}

// hubLoop is the state the loop of a hub owns. last is the vector recorded
// before the latest read after which every changed source had its blocks
// read or, for usage, a pending usage timer.
type hubLoop struct {
	h         *hub
	cfg       streamConfig
	last      seqVector
	serial    uint64
	current   *hubResult
	lastUsage time.Time
	window    clock.Timer
	usage     clock.Timer
	midnight  clock.Timer
}

func (l *hubLoop) step() bool {
	select {
	case <-l.h.ctx.Done():
		return false
	case <-l.h.wake:
		if l.window == nil && !maps.Equal(recordSeqs(l.cfg.Waiters), l.last) {
			l.window = l.cfg.Clock.NewTimer(coalesceWindow)
		}
		return true
	case <-timerC(l.window):
		l.window = nil
		return l.reread()
	case <-timerC(l.usage):
		l.usage = nil
		read, err := l.cfg.readBlocks(l.h.ctx, l.h.key.project, onlyUsage, nil)
		return l.finish(read, err, false)
	case <-l.midnight.C():
		l.midnight.Reset(l.untilMidnight())
		read, err := l.cfg.readBlocks(l.h.ctx, l.h.key.project, everyBlock, nil)
		return l.finish(read, err, true)
	case <-l.h.kick:
		return l.serveSnapshots()
	}
}

// reread reads the blocks whose sources changed since last, or every block
// before the first result. A usage block read less than usageInterval ago is
// left to the usage timer, which waits at most usageInterval even when the
// clock was moved back.
func (l *hubLoop) reread() bool {
	var deferUsage time.Duration
	read, err := l.cfg.readBlocks(l.h.ctx, l.h.key.project, func(v seqVector) []BlockName {
		if l.current == nil {
			return BlockNames()
		}
		names := affectedBlocks(changedSources(l.last, v))
		if i := slices.Index(names, BlockUsage); i >= 0 {
			if wait := min(l.lastUsage.Add(usageInterval).Sub(l.cfg.Clock.Now()), usageInterval); wait > 0 {
				names, deferUsage = slices.Delete(names, i, i+1), wait
			}
		}
		return names
	}, nil)
	if !l.finish(read, err, true) {
		return false
	}
	if deferUsage > 0 && l.usage == nil {
		l.usage = l.cfg.Clock.NewTimer(deferUsage)
	}
	return true
}

func (l *hubLoop) serveSnapshots() bool {
	reqs := l.h.takeQueue()
	if len(reqs) == 0 {
		return true
	}
	snaps := make([]hubSnapshot, len(reqs))
	errs := make([]error, len(reqs))
	read, err := l.cfg.readBlocks(l.h.ctx, l.h.key.project, everyBlock, func(tx *gorm.DB) error {
		for i, req := range reqs {
			if req.conv != "" {
				snaps[i].conversation, snaps[i].feed, errs[i] = l.open(tx, req.conv)
			}
		}
		return nil
	})
	if !l.finish(read, err, true) {
		for _, req := range reqs {
			req.reply <- snapshotReply{err: l.h.failure()}
		}
		return false
	}
	for i, req := range reqs {
		if errs[i] != nil {
			req.reply <- snapshotReply{err: errs[i]}
			continue
		}
		snaps[i].result = l.current
		req.reply <- snapshotReply{snap: snaps[i]}
	}
	return true
}

func (l *hubLoop) open(tx *gorm.DB, conv ids.ConversationID) (*OpenConversation, ConversationFeed, error) {
	o, feed, err := l.cfg.Feeds.Open(l.h.ctx, tx, conv)
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("dashboard: open conversation %s: %w", conv, err)
	case o == nil || feed == nil:
		return nil, nil, fmt.Errorf("dashboard: open conversation %s: no conversation or feed returned", conv)
	}
	return o, feed, nil
}

// finish applies a read: on an error it ends the hub unless the hub is
// stopping, and reports false. covers says whether every source changed
// before the read had its blocks read, making the read's vector last. A read
// with any block is published.
func (l *hubLoop) finish(read blockRead, err error, covers bool) bool {
	if err != nil {
		if l.h.ctx.Err() == nil {
			l.h.end(err)
		}
		return false
	}
	if covers {
		l.last = read.seqs
	}
	if _, ok := read.blocks[BlockUsage]; ok {
		l.lastUsage = read.now
		if l.usage != nil {
			l.usage.Stop()
			l.usage = nil
		}
	}
	if len(read.blocks) == 0 {
		return true
	}
	blocks := make(map[BlockName]json.RawMessage, len(BlockNames()))
	if l.current != nil {
		maps.Copy(blocks, l.current.blocks)
	}
	maps.Copy(blocks, read.blocks)
	l.serial++
	l.current = &hubResult{serial: l.serial, seqs: read.seqs, now: read.now, today: l.cfg.today(read.now), blocks: blocks}
	l.h.publish(l.current)
	return true
}

// untilMidnight returns the time from now to the first instant of the next
// day in the configured location, so a day of 23 or 25 hours is counted as it
// is. That instant is the next midnight or, when a change of zone skips that
// midnight, the change.
func (l *hubLoop) untilMidnight() time.Duration {
	now := l.cfg.Clock.Now().In(l.cfg.Location)
	y, m, d := now.Date()
	next := time.Date(y, m, d+1, 0, 0, 0, 0, l.cfg.Location)
	if l.cfg.today(next) == l.cfg.today(now) {
		// time.Date gives a skipped midnight today's offset, which puts it
		// before the change; the next day begins where today's zone ends.
		_, next = next.ZoneBounds()
	}
	return next.Sub(now)
}

func (l *hubLoop) stopTimers() {
	for _, t := range []clock.Timer{l.window, l.usage, l.midnight} {
		if t != nil {
			t.Stop()
		}
	}
}

// changedSources returns, in the order of Sources, the sources whose sequence
// differs between from and to.
func changedSources(from, to seqVector) []Source {
	var out []Source
	for _, s := range Sources() {
		if from[s] != to[s] {
			out = append(out, s)
		}
	}
	return out
}

func everyBlock(seqVector) []BlockName { return BlockNames() }

func onlyUsage(seqVector) []BlockName { return []BlockName{BlockUsage} }

// timerC returns t's channel, or nil, which blocks for ever, when t is nil.
func timerC(t clock.Timer) <-chan time.Time {
	if t == nil {
		return nil
	}
	return t.C()
}
