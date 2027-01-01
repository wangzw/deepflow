package dashboard

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	_ "time/tzdata"

	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
)

type readCall struct {
	block BlockName
	tx    *gorm.DB
	req   ReadRequest
	ctx   context.Context
}

type openCall struct {
	conv ids.ConversationID
	tx   *gorm.DB
}

// readLog records the reads and opens of a hubRig and fails the reads of one
// project on request.
type readLog struct {
	mu          sync.Mutex
	calls       []readCall
	opens       []openCall
	failProject ids.ProjectID
	failErr     error
	changed     signal
}

func (l *readLog) add(c readCall) {
	l.mu.Lock()
	l.calls = append(l.calls, c)
	l.mu.Unlock()
	l.changed.fire()
}

func (l *readLog) len() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.calls)
}

func (l *readLog) since(mark int) []readCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls[mark:])
}

func (l *readLog) openCalls() []openCall {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.opens)
}

func (l *readLog) failFor(p ids.ProjectID, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.failProject, l.failErr = p, err
}

func (l *readLog) failure(p ids.ProjectID) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if p == l.failProject {
		return l.failErr
	}
	return nil
}

// loggedReader records each read before its fakeReader serves it, so a
// recorded read may still be held by the fakeReader's gate.
type loggedReader struct {
	*fakeReader
	log *readLog
}

func (r loggedReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	r.log.add(readCall{block: r.name, tx: tx, req: req, ctx: ctx})
	if err := r.log.failure(req.Project); err != nil {
		return nil, err
	}
	return r.fakeReader.Read(ctx, tx, req)
}

type loggedFeeds struct {
	*fakeFeeds
	log *readLog
}

func (f loggedFeeds) Open(ctx context.Context, tx *gorm.DB, conv ids.ConversationID) (*OpenConversation, ConversationFeed, error) {
	f.log.mu.Lock()
	f.log.opens = append(f.log.opens, openCall{conv: conv, tx: tx})
	f.log.mu.Unlock()
	return f.fakeFeeds.Open(ctx, tx, conv)
}

// hubRig is a streamRig whose reads and opens are logged, with a registry
// over it. Every subscriber it makes leaves at the end of the test, and the
// test fails unless every hub it saw has stopped by then.
type hubRig struct {
	*streamRig
	reads *readLog
	reg   *hubRegistry

	mu   sync.Mutex
	seen []*hub
}

func newHubRig(t *testing.T, adjust ...func(*streamConfig)) *hubRig {
	t.Helper()
	hr := &hubRig{streamRig: newStreamRig(t), reads: &readLog{}}
	for i, r := range hr.cfg.Readers {
		hr.cfg.Readers[i] = loggedReader{fakeReader: r.(*fakeReader), log: hr.reads}
	}
	hr.cfg.Feeds = loggedFeeds{fakeFeeds: hr.feeds, log: hr.reads}
	for _, f := range adjust {
		f(&hr.cfg)
	}
	hr.reg = newHubRegistry(hr.cfg)
	t.Cleanup(func() {
		hr.mu.Lock()
		seen := slices.Clone(hr.seen)
		hr.mu.Unlock()
		for _, h := range seen {
			awaitStopped(t, h)
		}
	})
	return hr
}

func (hr *hubRig) track(h *hub) {
	hr.mu.Lock()
	defer hr.mu.Unlock()
	hr.seen = append(hr.seen, h)
}

func (hr *hubRig) subscribe(t *testing.T, ctx context.Context, project ids.ProjectID) *hubSub {
	t.Helper()
	sub, err := hr.reg.subscribe(ctx, project)
	if err != nil {
		t.Fatalf("subscribe to %q: %v", project, err)
	}
	hr.track(sub.h)
	t.Cleanup(sub.leave)
	return sub
}

func (hr *hubRig) snapshot(t *testing.T, sub *hubSub, conv ids.ConversationID) hubSnapshot {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testGuard)
	defer cancel()
	snap, err := sub.snapshot(ctx, conv)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	return snap
}

func (hr *hubRig) registered() map[hubKey]*hub {
	hr.reg.mu.Lock()
	defer hr.reg.mu.Unlock()
	return maps.Clone(hr.reg.hubs)
}

// awaitReads waits until block has been read n times for project.
func (hr *hubRig) awaitReads(t *testing.T, block BlockName, project ids.ProjectID, n int) {
	t.Helper()
	awaitSignal(t, &hr.reads.changed, fmt.Sprintf("%d reads of %s", n, block), func() bool {
		return readsOf(hr.reads.since(0), project)[block] >= n
	})
}

// readsOf counts the reads of each block for project among calls.
func readsOf(calls []readCall, project ids.ProjectID) map[BlockName]int {
	out := map[BlockName]int{}
	for _, c := range calls {
		if c.req.Project == project {
			out[c.block]++
		}
	}
	return out
}

func once(names []BlockName) map[BlockName]int {
	out := map[BlockName]int{}
	for _, n := range names {
		out[n] = 1
	}
	return out
}

// awaitResult waits until sub's hub has published a result after serial and
// returns the newest; a failure of the hub fails t.
func awaitResult(t *testing.T, sub *hubSub, after uint64) *hubResult {
	t.Helper()
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	for {
		res, changed, err := sub.latest()
		if err != nil {
			t.Fatalf("the hub failed: %v", err)
		}
		if res != nil && res.serial > after {
			return res
		}
		select {
		case <-changed:
		case <-guard.C:
			t.Fatalf("no result after serial %d", after)
		}
	}
}

func awaitFailure(t *testing.T, sub *hubSub) error {
	t.Helper()
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	for {
		_, changed, err := sub.latest()
		if err != nil {
			return err
		}
		select {
		case <-changed:
		case <-guard.C:
			t.Fatal("the hub did not fail")
		}
	}
}

func awaitStopped(t *testing.T, h *hub) {
	t.Helper()
	select {
	case <-h.done:
	case <-time.After(testGuard):
		t.Errorf("the hub of %q did not stop", h.key.project)
	}
}

// awaitArmed waits until exactly n timers are armed on clk.
func awaitArmed(t *testing.T, clk *clocktest.Manual, n int) {
	t.Helper()
	advanceWhenArmed(t, clk, n, 0)
}

// awaitQueued waits until n snapshot requests wait in h's queue. The hub
// offers no notification, so the wait checks every millisecond.
func awaitQueued(t *testing.T, h *hub, n int) {
	t.Helper()
	guard := time.NewTimer(testGuard)
	defer guard.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	for {
		h.mu.Lock()
		queued := len(h.queue)
		h.mu.Unlock()
		if queued == n {
			return
		}
		select {
		case <-tick.C:
		case <-guard.C:
			t.Fatalf("timed out waiting for %d queued snapshot requests; %d are queued", n, queued)
		}
	}
}

type snapshotOutcome struct {
	snap hubSnapshot
	err  error
}

// snapshotAsync requests a snapshot from another goroutine.
func snapshotAsync(sub *hubSub, conv ids.ConversationID) <-chan snapshotOutcome {
	out := make(chan snapshotOutcome, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), testGuard)
		defer cancel()
		snap, err := sub.snapshot(ctx, conv)
		out <- snapshotOutcome{snap: snap, err: err}
	}()
	return out
}

func receive(t *testing.T, ch <-chan snapshotOutcome) snapshotOutcome {
	t.Helper()
	select {
	case o := <-ch:
		return o
	case <-time.After(testGuard):
		t.Fatal("a snapshot request was not answered")
		return snapshotOutcome{}
	}
}

// bumpAndReread bumps the sources, lets the window of every hub pass once the
// armed timers number armed, and returns sub's next result after serial.
func (hr *hubRig) bumpAndReread(t *testing.T, sub *hubSub, serial uint64, armed int, sources ...Source) *hubResult {
	t.Helper()
	for _, s := range sources {
		hr.seqs[s].Bump()
	}
	advanceWhenArmed(t, hr.clock, armed, coalesceWindow)
	return awaitResult(t, sub, serial)
}

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// TestHubOneReadPerProject checks that the subscribers of one tenant and
// project share a hub that rereads a change once with its project and shows
// them the same result, and that the hub's context keeps the tenant, drops
// the first request's identity and outlives that request.
func TestHubOneReadPerProject(t *testing.T) {
	hr := newHubRig(t)
	if _, err := hr.reg.subscribe(context.Background(), "project-a"); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Fatalf("subscribe without a tenant = %v, want %v", err, tenant.ErrNoTenantInContext)
	}
	var logs syncBuffer
	first := log.WithLogger(context.Background(), slog.New(slog.NewJSONHandler(&logs, nil)))
	first = log.WithAttrs(tenanttest.Enter(t, first, "t_acme"), "trace_id", "trace-1", "span_id", "span-1")
	first, endFirst := context.WithCancel(first)
	a1 := hr.subscribe(t, first, "project-a")
	a2 := hr.subscribe(t, inTenant(t), "project-a")
	all := hr.subscribe(t, inTenant(t), "")
	if a1.h != a2.h || a1.h == all.h || len(hr.registered()) != 2 {
		t.Fatalf("hubs: a1 %p, a2 %p, all %p, %d registered; want a1 and a2 sharing one of two", a1.h, a2.h, all.h, len(hr.registered()))
	}
	serialA := hr.snapshot(t, a1, "").result.serial
	serialAll := hr.snapshot(t, all, "").result.serial
	endFirst()

	mark := hr.reads.len()
	gotA1 := hr.bumpAndReread(t, a1, serialA, 4, SourceLedger)
	gotA2 := awaitResult(t, a2, serialA)
	awaitResult(t, all, serialAll)
	if gotA1 != gotA2 {
		t.Errorf("the subscribers of project-a see serials %d and %d, want one result", gotA1.serial, gotA2.serial)
	}
	calls := hr.reads.since(mark)
	want := once(affectedBlocks([]Source{SourceLedger}))
	for _, p := range []ids.ProjectID{"project-a", ""} {
		if got := readsOf(calls, p); !maps.Equal(got, want) {
			t.Errorf("project %q: reread %v, want %v", p, got, want)
		}
	}
	for _, c := range calls {
		if id, _ := tenant.FromContext(c.ctx); id != "t_acme" || c.ctx.Err() != nil {
			t.Fatalf("read of %s in a context of tenant %q, error %v; want t_acme, live", c.block, id, c.ctx.Err())
		}
	}
	i := slices.IndexFunc(calls, func(c readCall) bool { return c.req.Project == "project-a" })
	if i < 0 {
		t.Fatal("no read of project-a")
	}
	log.FromContext(calls[i].ctx).Info("probe")
	if out := logs.String(); !strings.Contains(out, `"tenant_id":"t_acme"`) || strings.Contains(out, "trace-1") || strings.Contains(out, "span-1") {
		t.Errorf("a record of the hub's context: %s; want the tenant and neither trace-1 nor span-1", out)
	}

	other := hr.subscribe(t, tenanttest.Enter(t, context.Background(), "t_other"), "project-a")
	if other.h == a1.h {
		t.Error("another tenant's subscriber joined the hub of t_acme")
	}
}

// TestHubCoalescesWithinWindow checks that changes of several sources within
// the window after the first wake give one reread of the union of their
// blocks, begun when the window ends.
func TestHubCoalescesWithinWindow(t *testing.T) {
	hr := newHubRig(t)
	sub := hr.subscribe(t, inTenant(t), "")
	serial := hr.snapshot(t, sub, "").result.serial

	mark := hr.reads.len()
	hr.seqs[SourceLedger].Bump()
	awaitArmed(t, hr.clock, 2)
	if d, _ := hr.clock.NextDeadline(); !d.Equal(rigStart.Add(coalesceWindow)) {
		t.Fatalf("window ends at %s, want %s", d, rigStart.Add(coalesceWindow))
	}
	hr.clock.Advance(100 * time.Millisecond)
	hr.seqs[SourceTrain].Bump()
	hr.seqs[SourceExternal].Bump()
	hr.clock.Advance(99 * time.Millisecond)
	if n := hr.reads.len() - mark; n != 0 {
		t.Fatalf("%d reads before the window ended", n)
	}
	hr.clock.Advance(time.Millisecond)
	res := awaitResult(t, sub, serial)
	want := once(affectedBlocks([]Source{SourceExternal, SourceTrain, SourceLedger}))
	if got := readsOf(hr.reads.since(mark), ""); !maps.Equal(got, want) {
		t.Errorf("reread %v, want %v", got, want)
	}
	if res.serial != serial+1 || res.seqs[SourceTrain] != 1 || res.seqs[SourceExternal] != 1 {
		t.Errorf("result serial %d, sequences %v; want serial %d recording all three changes", res.serial, res.seqs, serial+1)
	}
}

// TestHubRecordsBeforeReread checks that a change made while a reread is in
// progress is read by a second reread.
func TestHubRecordsBeforeReread(t *testing.T) {
	hr := newHubRig(t)
	sub := hr.subscribe(t, inTenant(t), "")
	serial := hr.snapshot(t, sub, "").result.serial
	pending := hr.readers[BlockPending]
	pending.hold()
	t.Cleanup(pending.release)

	hr.seqs[SourceLedger].Bump()
	advanceWhenArmed(t, hr.clock, 2, coalesceWindow)
	hr.awaitReads(t, BlockPending, "", 2)
	hr.seqs[SourceLedger].Bump()
	pending.release()
	first := awaitResult(t, sub, serial)
	if first.seqs[SourceLedger] != 1 {
		t.Errorf("first reread recorded ledger %d, want 1", first.seqs[SourceLedger])
	}
	second := hr.bumpAndReread(t, sub, first.serial, 2)
	if second.seqs[SourceLedger] != 2 || readsOf(hr.reads.since(0), "")[BlockPending] != 3 {
		t.Errorf("second reread recorded ledger %d after %d reads of pending; want 2 after 3",
			second.seqs[SourceLedger], readsOf(hr.reads.since(0), "")[BlockPending])
	}
}

// TestHubEverySourceReachesItsBlocks checks that a change of each source alone
// rereads exactly the blocks that watch it.
func TestHubEverySourceReachesItsBlocks(t *testing.T) {
	hr := newHubRig(t)
	sub := hr.subscribe(t, inTenant(t), "")
	serial := hr.snapshot(t, sub, "").result.serial
	for _, s := range Sources() {
		hr.clock.Advance(usageInterval)
		mark := hr.reads.len()
		serial = hr.bumpAndReread(t, sub, serial, 2, s).serial
		if got, want := readsOf(hr.reads.since(mark), ""), once(affectedBlocks([]Source{s})); !maps.Equal(got, want) {
			t.Errorf("%s: reread %v, want %v", s, got, want)
		}
	}
}

// TestHubThrottlesUsage checks that changes reread the usage block at most
// once per usageInterval, later changes waiting for the interval's end while
// the other blocks of the same change are reread at once.
func TestHubThrottlesUsage(t *testing.T) {
	hr := newHubRig(t)
	sub := hr.subscribe(t, inTenant(t), "")
	serial := hr.snapshot(t, sub, "").result.serial
	hr.clock.Advance(usageInterval)

	mark := hr.reads.len()
	serial = hr.bumpAndReread(t, sub, serial, 2, SourceTelemetry).serial
	usageAt := hr.clock.Now()
	if got := readsOf(hr.reads.since(mark), ""); !maps.Equal(got, once([]BlockName{BlockUsage})) {
		t.Fatalf("telemetry reread %v, want usage", got)
	}

	mark = hr.reads.len()
	hr.seqs[SourceTelemetry].Bump()
	advanceWhenArmed(t, hr.clock, 2, coalesceWindow)
	awaitArmed(t, hr.clock, 2)
	if d, _ := hr.clock.NextDeadline(); !d.Equal(usageAt.Add(usageInterval)) {
		t.Fatalf("usage deferred to %s, want %s", d, usageAt.Add(usageInterval))
	}
	if n := hr.reads.len() - mark; n != 0 {
		t.Fatalf("%d reads for a telemetry change within the interval", n)
	}

	serial = hr.bumpAndReread(t, sub, serial, 3, SourceAgent).serial
	if got := readsOf(hr.reads.since(mark), ""); !maps.Equal(got, once([]BlockName{BlockUnits})) {
		t.Fatalf("agent change within the interval reread %v, want units", got)
	}

	mark = hr.reads.len()
	hr.clock.Set(usageAt.Add(usageInterval))
	res := awaitResult(t, sub, serial)
	if got := readsOf(hr.reads.since(mark), ""); !maps.Equal(got, once([]BlockName{BlockUsage})) || !res.now.Equal(usageAt.Add(usageInterval)) {
		t.Errorf("at the interval's end: reread %v at %s; want usage at %s", got, res.now, usageAt.Add(usageInterval))
	}
	awaitArmed(t, hr.clock, 1)
}

// TestHubUsageWaitBounded checks that a usage read deferred by the throttle
// waits at most usageInterval, even when the clock was moved back after the
// last usage read.
func TestHubUsageWaitBounded(t *testing.T) {
	hr := newHubRig(t)
	sub := hr.subscribe(t, inTenant(t), "")
	serial := hr.snapshot(t, sub, "").result.serial
	hr.clock.Set(rigStart.Add(-time.Hour))

	mark := hr.reads.len()
	hr.seqs[SourceTelemetry].Bump()
	advanceWhenArmed(t, hr.clock, 2, coalesceWindow)
	awaitArmed(t, hr.clock, 2)
	want := hr.clock.Now().Add(usageInterval)
	if d, _ := hr.clock.NextDeadline(); !d.Equal(want) {
		t.Fatalf("usage deferred to %s, want %s", d, want)
	}
	if n := hr.reads.len() - mark; n != 0 {
		t.Fatalf("%d reads for a telemetry change within the interval", n)
	}
	hr.clock.Set(want)
	awaitResult(t, sub, serial)
	if got := readsOf(hr.reads.since(mark), ""); !maps.Equal(got, once([]BlockName{BlockUsage})) {
		t.Errorf("at the deferred read: reread %v, want usage", got)
	}
}

// TestHubSnapshotSerialized checks that snapshot requests wait for a reread in
// progress, that the requests waiting then share one read in whose
// transaction the conversations are opened, and that serials follow the
// order of the reads.
func TestHubSnapshotSerialized(t *testing.T) {
	hr := newHubRig(t)
	first := hr.subscribe(t, inTenant(t), "")
	serial := hr.snapshot(t, first, "").result.serial
	hr.feeds.add(OpenConversation{ID: "conv-1", Entries: []ConversationEntry{}})
	units := hr.readers[BlockUnits]
	units.hold()
	t.Cleanup(units.release)

	hr.seqs[SourceLedger].Bump()
	advanceWhenArmed(t, hr.clock, 2, coalesceWindow)
	hr.awaitReads(t, BlockUnits, "", 2)
	second := hr.subscribe(t, inTenant(t), "")
	third := hr.subscribe(t, inTenant(t), "")
	withConv := snapshotAsync(second, "conv-1")
	without := snapshotAsync(third, "")
	awaitQueued(t, first.h, 2)
	mark := hr.reads.len()
	units.release()
	a, b := receive(t, withConv), receive(t, without)
	if a.err != nil || b.err != nil {
		t.Fatalf("snapshots: %v, %v", a.err, b.err)
	}

	if a.snap.result != b.snap.result || a.snap.result.serial != serial+2 {
		t.Errorf("snapshot serials %d and %d, want one result with serial %d after the reread's", a.snap.result.serial, b.snap.result.serial, serial+2)
	}
	if latest, _, _ := first.latest(); latest != a.snap.result {
		t.Error("the snapshot is not the hub's latest result")
	}
	calls := hr.reads.since(mark)
	if len(calls) != 1+len(BlockNames()) || calls[0].block != BlockRecent {
		t.Fatalf("%d reads after the release; want the reread's recent, then one snapshot read", len(calls))
	}
	tx := calls[1].tx
	for _, c := range calls[1:] {
		if c.tx != tx || c.tx == calls[0].tx {
			t.Fatalf("read of %s in tx %p; want the snapshot's %p, not the reread's %p", c.block, c.tx, tx, calls[0].tx)
		}
	}
	if got := readsOf(calls[1:], ""); !maps.Equal(got, once(BlockNames())) {
		t.Errorf("snapshot read %v, want every block once", got)
	}
	if opens := hr.reads.openCalls(); len(opens) != 1 || opens[0].conv != "conv-1" || opens[0].tx != tx {
		t.Errorf("opens %+v, want conv-1 in the snapshot's tx %p", opens, tx)
	}
	if a.snap.conversation == nil || a.snap.conversation.ID != "conv-1" || a.snap.feed == nil || b.snap.conversation != nil || b.snap.feed != nil {
		t.Errorf("conversations: %+v and %+v; want conv-1 with a feed, then none", a.snap.conversation, b.snap.conversation)
	}

	if later := hr.bumpAndReread(t, first, a.snap.result.serial, 2, SourceTrain); later.serial != serial+3 {
		t.Errorf("later reread serial %d, want %d", later.serial, serial+3)
	}
}

// TestHubMidnightRereadsAll checks that every block is reread at host-local
// midnight and not before, and that the next midnight is armed, also across
// a day of 23 hours and on a day whose midnight a change of zone skips, where
// the new day begins at the change.
func TestHubMidnightRereadsAll(t *testing.T) {
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	santiago, err := time.LoadLocation("America/Santiago")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name            string
		loc             *time.Location
		start           time.Time
		midnight, after time.Time
		today           Date
	}{
		{
			name: "utc", loc: time.UTC, start: rigStart,
			midnight: time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC), after: time.Date(2027, 1, 3, 0, 0, 0, 0, time.UTC),
			today: "2027-01-02",
		},
		{
			name: "daylight saving starts", loc: newYork, start: time.Date(2027, 3, 13, 17, 0, 0, 0, time.UTC),
			midnight: time.Date(2027, 3, 14, 5, 0, 0, 0, time.UTC), after: time.Date(2027, 3, 15, 4, 0, 0, 0, time.UTC),
			today: "2027-03-14",
		},
		{
			name: "daylight saving skips midnight", loc: santiago, start: time.Date(2027, 9, 4, 12, 0, 0, 0, time.UTC),
			midnight: time.Date(2027, 9, 5, 4, 0, 0, 0, time.UTC), after: time.Date(2027, 9, 6, 3, 0, 0, 0, time.UTC),
			today: "2027-09-05",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hr := newHubRig(t, func(c *streamConfig) { c.Location = tc.loc })
			hr.clock.Set(tc.start)
			sub := hr.subscribe(t, inTenant(t), "")
			serial := hr.snapshot(t, sub, "").result.serial
			awaitArmed(t, hr.clock, 1)
			if d, _ := hr.clock.NextDeadline(); !d.Equal(tc.midnight) {
				t.Fatalf("midnight armed at %s, want %s", d, tc.midnight)
			}
			mark := hr.reads.len()
			hr.clock.Set(tc.midnight.Add(-100 * time.Millisecond))
			if n := hr.reads.len() - mark; n != 0 {
				t.Fatalf("%d reads before midnight", n)
			}
			hr.clock.Set(tc.midnight)
			res := awaitResult(t, sub, serial)
			if got := readsOf(hr.reads.since(mark), ""); !maps.Equal(got, once(BlockNames())) || res.today != tc.today {
				t.Errorf("at midnight: reread %v, today %s; want every block, %s", got, res.today, tc.today)
			}
			awaitArmed(t, hr.clock, 1)
			if d, _ := hr.clock.NextDeadline(); !d.Equal(tc.after) {
				t.Errorf("next midnight armed at %s, want %s", d, tc.after)
			}
		})
	}
}

// TestHubReadFailureEndsSubscribers checks that a failing block read, or a
// failing wait, ends every subscriber of that hub with the error and removes
// the hub while other hubs go on, and that a failing Open ends only its
// requester.
func TestHubReadFailureEndsSubscribers(t *testing.T) {
	hr := newHubRig(t)
	a1 := hr.subscribe(t, inTenant(t), "project-a")
	a2 := hr.subscribe(t, inTenant(t), "project-a")
	b := hr.subscribe(t, inTenant(t), "project-b")
	hr.snapshot(t, a1, "")
	serialB := hr.snapshot(t, b, "").result.serial

	boom := errors.New("boom")
	hr.reads.failFor("project-a", boom)
	serialB = hr.bumpAndReread(t, b, serialB, 4, SourceLedger).serial
	for _, sub := range []*hubSub{a1, a2} {
		if err := awaitFailure(t, sub); !errors.Is(err, boom) {
			t.Errorf("subscriber of project-a ended with %v, want %v", err, boom)
		}
		if _, err := sub.snapshot(context.Background(), ""); !errors.Is(err, boom) {
			t.Errorf("snapshot on the failed hub = %v, want %v", err, boom)
		}
	}
	awaitStopped(t, a1.h)
	if hubs := hr.registered(); len(hubs) != 1 || hubs[hubKey{tenant: "t_acme", project: "project-b"}] != b.h {
		t.Fatalf("registered hubs %v, want only project-b's", hubs)
	}

	closed := errors.New("closed")
	hr.feeds.failOpen(closed)
	units := hr.readers[BlockUnits]
	units.hold()
	t.Cleanup(units.release)
	hr.seqs[SourceLedger].Bump()
	advanceWhenArmed(t, hr.clock, 2, coalesceWindow)
	hr.awaitReads(t, BlockUnits, "project-b", 3)
	withConv := snapshotAsync(hr.subscribe(t, inTenant(t), "project-b"), "conv-1")
	without := snapshotAsync(hr.subscribe(t, inTenant(t), "project-b"), "")
	awaitQueued(t, b.h, 2)
	units.release()
	if o := receive(t, withConv); !errors.Is(o.err, closed) {
		t.Errorf("snapshot with a failing Open = %v, want %v", o.err, closed)
	}
	switch o := receive(t, without); {
	case o.err != nil:
		t.Errorf("snapshot in the same read failed with %v", o.err)
	case o.snap.result.serial != serialB+2:
		t.Errorf("snapshot in the same read has serial %d, want %d", o.snap.result.serial, serialB+2)
	}
	if _, _, err := b.latest(); err != nil {
		t.Errorf("project-b's hub failed with %v", err)
	}

	hr.reads.failFor("", nil)
	a3 := hr.subscribe(t, inTenant(t), "project-a")
	if a3.h == a1.h {
		t.Fatal("a new subscriber joined the failed hub")
	}
	if res := hr.snapshot(t, a3, "").result; res.serial != 1 {
		t.Errorf("new hub's snapshot serial %d, want 1", res.serial)
	}

	lost := errors.New("lost")
	wr := newHubRig(t, func(c *streamConfig) { c.Waiters[SourceFlow] = failingWaiter{Waiter: c.Waiters[SourceFlow], err: lost} })
	sub := wr.subscribe(t, inTenant(t), "")
	if err := awaitFailure(t, sub); !errors.Is(err, lost) {
		t.Errorf("a failing wait ended the subscriber with %v, want %v", err, lost)
	}
	awaitStopped(t, sub.h)
	if len(wr.registered()) != 0 {
		t.Error("the hub whose wait failed is still registered")
	}
}

type failingWaiter struct {
	changeseq.Waiter
	err error
}

func (w failingWaiter) WaitChange(context.Context, uint64) (uint64, error) { return 0, w.err }

// panickingReader panics on every read of project and reads other projects
// as its BlockReader does.
type panickingReader struct {
	BlockReader
	project ids.ProjectID
}

func (r panickingReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if req.Project == r.project {
		panic("the reader broke")
	}
	return r.BlockReader.Read(ctx, tx, req)
}

type panickingFeeds struct{ ConversationFeeds }

func (panickingFeeds) Open(context.Context, *gorm.DB, ids.ConversationID) (*OpenConversation, ConversationFeed, error) {
	panic("the feed broke")
}

// TestHubRecoversReadPanic checks that a panic in a reader or in
// ConversationFeeds.Open ends that hub like a failed read, with one Error
// record carrying the panic and its stack, while other hubs go on.
func TestHubRecoversReadPanic(t *testing.T) {
	hr := newHubRig(t, func(c *streamConfig) {
		i := slices.IndexFunc(c.Readers, func(r BlockReader) bool { return r.Name() == BlockUnits })
		c.Readers[i] = panickingReader{BlockReader: c.Readers[i], project: "project-a"}
	})
	b := hr.subscribe(t, inTenant(t), "project-b")
	serialB := hr.snapshot(t, b, "").result.serial
	var logs syncBuffer
	a1 := hr.subscribe(t, log.WithLogger(inTenant(t), slog.New(slog.NewJSONHandler(&logs, nil))), "project-a")
	a2 := hr.subscribe(t, inTenant(t), "project-a")

	if o := receive(t, snapshotAsync(a1, "")); o.err == nil || !strings.Contains(o.err.Error(), "the reader broke") {
		t.Fatalf("snapshot with a panicking reader = %v, want an error naming the panic", o.err)
	}
	if err := awaitFailure(t, a2); !strings.Contains(err.Error(), "the reader broke") {
		t.Errorf("the other subscriber ended with %v, want the panic", err)
	}
	awaitStopped(t, a1.h)
	if hubs := hr.registered(); len(hubs) != 1 || hubs[hubKey{tenant: "t_acme", project: "project-b"}] != b.h {
		t.Errorf("registered hubs %v, want only project-b's", hubs)
	}
	requirePanicRecord(t, &logs, "the reader broke", "panickingReader.Read")
	hr.bumpAndReread(t, b, serialB, 2, SourceLedger)

	fr := newHubRig(t, func(c *streamConfig) { c.Feeds = panickingFeeds{ConversationFeeds: c.Feeds} })
	var feedLogs syncBuffer
	sub := fr.subscribe(t, log.WithLogger(inTenant(t), slog.New(slog.NewJSONHandler(&feedLogs, nil))), "")
	if o := receive(t, snapshotAsync(sub, "conv-1")); o.err == nil || !strings.Contains(o.err.Error(), "the feed broke") {
		t.Errorf("snapshot with a panicking Open = %v, want an error naming the panic", o.err)
	}
	awaitStopped(t, sub.h)
	requirePanicRecord(t, &feedLogs, "the feed broke", "panickingFeeds.Open")
}

// requirePanicRecord fails t unless logs holds exactly one record, at Error,
// with the panic value and a stack naming frame.
func requirePanicRecord(t *testing.T, logs *syncBuffer, value, frame string) {
	t.Helper()
	records := logRecords(t, logs)
	if len(records) != 1 || records[0]["level"] != "ERROR" || records[0]["panic"] != value ||
		!strings.Contains(fmt.Sprint(records[0]["stack"]), frame) {
		t.Errorf("records %v, want one Error record with the panic %q and a stack naming %s", records, value, frame)
	}
}

// TestHubStopsWithLastSubscriber checks that a hub outlives the request of a
// subscriber that left, that the last leave ends its waits and timers and
// empties the registry, that a later subscriber gets a new hub that reads
// afresh, and that concurrent subscribes and leaves leave nothing running.
func TestHubStopsWithLastSubscriber(t *testing.T) {
	hr := newHubRig(t)
	ctx1, end1 := context.WithCancel(inTenant(t))
	s1 := hr.subscribe(t, ctx1, "project-a")
	s2 := hr.subscribe(t, inTenant(t), "project-a")
	serial := hr.snapshot(t, s1, "").result.serial
	hr.waits.awaitActive(t, len(Sources()))
	end1()
	s1.leave()
	hr.bumpAndReread(t, s2, serial, 2, SourceLedger)

	old := s2.h
	s2.leave()
	hr.waits.awaitActive(t, 0)
	awaitStopped(t, old)
	if n, armed := len(hr.registered()), hr.clock.Waiters(); n != 0 || armed != 0 {
		t.Fatalf("after the last leave: %d hubs registered, %d timers armed; want none", n, armed)
	}

	mark := hr.reads.len()
	s3 := hr.subscribe(t, inTenant(t), "project-a")
	if s3.h == old {
		t.Fatal("a new subscriber joined the stopped hub")
	}
	res := hr.snapshot(t, s3, "").result
	if got := readsOf(hr.reads.since(mark), "project-a"); res.serial != 1 || !maps.Equal(got, once(BlockNames())) {
		t.Errorf("new hub: serial %d, read %v; want serial 1 reading every block", res.serial, got)
	}

	ctx := inTenant(t)
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			sub, err := hr.reg.subscribe(ctx, ids.ProjectID(fmt.Sprintf("project-%d", i%3)))
			if err != nil {
				t.Errorf("subscribe: %v", err)
				return
			}
			hr.track(sub.h)
			sub.leave()
		})
	}
	wg.Wait()
	s3.leave()
	hr.waits.awaitActive(t, 0)
	if n := len(hr.registered()); n != 0 {
		t.Errorf("%d hubs registered after every subscriber left", n)
	}
}
