package intake_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
	"unicode/utf16"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
)

const liveRetry = 3 * time.Second

type liveRig struct {
	db    *gorm.DB
	fake  *liveFake
	bumps *liveBumps
	clock *clocktest.Manual
	logs  *guardLogStore
	svc   *intake.LiveService
}

func newLiveRig(t *testing.T) *liveRig {
	t.Helper()
	rig := &liveRig{
		db: openIntakeDB(t), fake: newLiveFake(), bumps: &liveBumps{}, clock: clocktest.New(born), logs: &guardLogStore{},
	}
	rig.svc = rig.start(t)
	return rig
}

// start returns a new service over the rig's database, fake and clock,
// stopped when the test ends.
func (rig *liveRig) start(t *testing.T) *intake.LiveService {
	t.Helper()
	svc, err := intake.LiveNew(intake.LiveConfig{
		DB: rig.db, Agent: rig.fake, Seq: rig.bumps, Clock: rig.clock, RetryAfter: liveRetry,
		Log: slog.New(guardRecorder{store: rig.logs}),
	})
	if err != nil {
		t.Fatalf("new live replies: %v", err)
	}
	t.Cleanup(func() { liveStop(t, svc) })
	return svc
}

func liveStop(t *testing.T, svc *intake.LiveService) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := intake.LiveStop(ctx, svc); err != nil {
		t.Errorf("stop: %v", err)
	}
}

func (rig *liveRig) read(t *testing.T, ctx context.Context, conv ids.ConversationID, from intake.LivePosition) intake.LiveReply {
	t.Helper()
	got, err := intake.LiveRead(ctx, rig.svc, conv, from)
	if err != nil {
		t.Fatalf("read %v: %v", from, err)
	}
	return got
}

func (rig *liveRig) waitBumps(t *testing.T, n int64) {
	t.Helper()
	liveWait(t, fmt.Sprintf("%d bumps", n), func() bool { return rig.bumps.count() >= n })
}

func (rig *liveRig) waitCalls(t *testing.T, run ids.RunID, n int) {
	t.Helper()
	liveWait(t, fmt.Sprintf("call %d for run %s", n, run), func() bool { return len(rig.fake.callsOf(run)) >= n })
}

func (rig *liveRig) waitFollowerDone(t *testing.T, id tenant.ID, conv ids.ConversationID) {
	t.Helper()
	_, done, ok := intake.LiveFollower(rig.svc, id, conv)
	if !ok {
		t.Fatalf("no run kept for %s", conv)
	}
	liveWaitDone(t, "the follower to return", done)
}

// liveOpenRun commits an intake_runs row of conv without outcome; run is empty
// for a run whose identifier is not known yet.
func liveOpenRun(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, key string, run ids.RunID) {
	t.Helper()
	commit(t, ctx, h, func(tx *gorm.DB) error {
		return tx.Create(&intake.RunRow{
			Key: key, ConversationID: string(conv), RunID: string(run), Entries: "[1]", PlannedAt: born,
		}).Error
	})
}

func liveEndRun(t *testing.T, ctx context.Context, h *gorm.DB, key string) {
	t.Helper()
	commit(t, ctx, h, func(tx *gorm.DB) error {
		return tx.Model(&intake.RunRow{}).Where("key = ?", key).Update("outcome", "replied").Error
	})
}

func liveTextItem(s string) intake.LiveItem {
	return intake.LiveItem{Kind: intake.LiveItemText, Text: s}
}

func liveToolItem(tool string) intake.LiveItem {
	return intake.LiveItem{Kind: intake.LiveItemToolCall, Tool: tool, Input: json.RawMessage(`{"command":"make test"}`)}
}

// TestLiveReplyEndsWithRun checks that the text of the conversation's open run
// is served while it grows and after the output ended, and that nothing is
// served before the run's row is visible, once the run has an outcome, or
// while the open run has no identifier.
func TestLiveReplyEndsWithRun(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.fake.add(run, liveTextItem("Hello"))
	rig.waitBumps(t, 1)
	if got := rig.read(t, ctx, conv, intake.LivePosition{}); got != (intake.LiveReply{}) {
		t.Fatalf("read before the run's row = %+v, want none", got)
	}
	if _, _, ok := intake.LiveFollower(rig.svc, tenantA, conv); !ok {
		t.Fatal("a read before the run's row dropped the text")
	}

	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	if got, want := rig.read(t, ctx, conv, intake.LivePosition{}), (intake.LiveReply{Run: run, Text: "Hello"}); got != want {
		t.Fatalf("read = %+v, want %+v", got, want)
	}
	rig.fake.add(run, liveTextItem(", world"))
	rig.waitBumps(t, 2)
	want := intake.LiveReply{Run: run, Text: "Hello, world"}
	if got := rig.read(t, ctx, conv, intake.LivePosition{}); got != want {
		t.Fatalf("read after growth = %+v, want %+v", got, want)
	}

	rig.fake.end(run)
	rig.waitFollowerDone(t, tenantA, conv)
	if got := rig.read(t, ctx, conv, intake.LivePosition{}); got != want {
		t.Errorf("read after the output ended = %+v, want %+v", got, want)
	}

	liveEndRun(t, ctx, rig.db, "k1")
	if got := rig.read(t, ctx, conv, intake.LivePosition{Run: run, From: 5}); got != (intake.LiveReply{}) {
		t.Errorf("read after the outcome = %+v, want none", got)
	}
	if _, _, ok := intake.LiveFollower(rig.svc, tenantA, conv); ok {
		t.Error("text still kept after the run got its outcome")
	}

	pending := ids.New[ids.ConversationID]()
	liveOpenRun(t, ctx, rig.db, pending, "k2", "")
	if got := rig.read(t, ctx, pending, intake.LivePosition{}); got != (intake.LiveReply{}) {
		t.Errorf("read of an open run without identifier = %+v, want none", got)
	}
}

// TestLiveReplyReadPositions checks which part of the text read serves for
// each position the caller gives.
func TestLiveReplyReadPositions(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	const whole = "ab😀c"
	rig.fake.add(run, liveTextItem("ab"), liveTextItem("😀c"))
	rig.waitBumps(t, 1)

	for _, tc := range []struct {
		name string
		from intake.LivePosition
		want intake.LiveReply
	}{
		{"start", intake.LivePosition{Run: run}, intake.LiveReply{Run: run, Text: whole}},
		{"middle boundary", intake.LivePosition{Run: run, From: 2}, intake.LiveReply{Run: run, From: 2, Text: "😀c"}},
		{"after the pair", intake.LivePosition{Run: run, From: 4}, intake.LiveReply{Run: run, From: 4, Text: "c"}},
		{"end", intake.LivePosition{Run: run, From: 5}, intake.LiveReply{Run: run, From: 5}},
		{"another run", intake.LivePosition{Run: ids.New[ids.RunID](), From: 2}, intake.LiveReply{Run: run, Text: whole}},
		{"no run", intake.LivePosition{From: 2}, intake.LiveReply{Run: run, Text: whole}},
		{"beyond the end", intake.LivePosition{Run: run, From: 6}, intake.LiveReply{Run: run, Text: whole}},
		{"inside a surrogate pair", intake.LivePosition{Run: run, From: 3}, intake.LiveReply{Run: run, Text: whole}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := rig.read(t, ctx, conv, tc.from); got != tc.want {
				t.Errorf("read %+v = %+v, want %+v", tc.from, got, tc.want)
			}
		})
	}

	t.Run("negative", func(t *testing.T) {
		_, err := intake.LiveRead(ctx, rig.svc, conv, intake.LivePosition{Run: run, From: -1})
		if !errors.Is(err, intake.ErrInvalidRequest) {
			t.Errorf("read from -1: err = %v, want ErrInvalidRequest", err)
		}
	})

	t.Run("no item yet", func(t *testing.T) {
		quiet, next := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
		liveOpenRun(t, ctx, rig.db, quiet, "k2", next)
		intake.LiveWatch(ctx, rig.svc, quiet, next)
		rig.waitCalls(t, next, 1)
		want := intake.LiveReply{Run: next}
		if got := rig.read(t, ctx, quiet, intake.LivePosition{Run: next, From: 3}); got != want {
			t.Errorf("read = %+v, want %+v", got, want)
		}
	})
}

// TestLiveFollowBumpsOnGrowth checks that following bumps the sequence once
// for every batch that made the text longer and at no other time.
func TestLiveFollowBumpsOnGrowth(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.waitCalls(t, run, 1)

	steps := []struct {
		name  string
		batch func()
		bumps int64
	}{
		{"text", func() { rig.fake.add(run, liveTextItem("a")) }, 1},
		{"empty batch", func() { rig.fake.emptyBatch(run) }, 1},
		{"empty fragment", func() { rig.fake.add(run, liveTextItem("")) }, 1},
		{"two items", func() { rig.fake.add(run, liveTextItem("b"), liveToolItem("Bash")) }, 2},
		{"tool call", func() { rig.fake.add(run, liveToolItem("Read")) }, 3},
	}
	for i, step := range steps {
		step.batch()
		// The follower asks again only after it handled the batch.
		rig.waitCalls(t, run, i+2)
		if got := rig.bumps.count(); got != step.bumps {
			t.Fatalf("after %s: bumps = %d, want %d", step.name, got, step.bumps)
		}
	}
	rig.fake.end(run)
	rig.waitFollowerDone(t, tenantA, conv)
	if got := rig.bumps.count(); got != 3 {
		t.Errorf("after the end: bumps = %d, want 3", got)
	}
	want := "ab\n→ Bash\n→ Read\n"
	if got := rig.read(t, ctx, conv, intake.LivePosition{}).Text; got != want {
		t.Errorf("text = %q, want %q", got, want)
	}
}

// TestLiveWatchIdempotent checks that watching the run a conversation already
// follows starts no second follower.
func TestLiveWatchIdempotent(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	_, first, _ := intake.LiveFollower(rig.svc, tenantA, conv)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.waitCalls(t, run, 1)

	rig.fake.add(run, liveTextItem("a"))
	rig.waitBumps(t, 1)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.fake.add(run, liveTextItem("b"))
	rig.waitBumps(t, 2)
	rig.fake.end(run)
	rig.waitFollowerDone(t, tenantA, conv)

	if _, last, _ := intake.LiveFollower(rig.svc, tenantA, conv); last != first {
		t.Error("a second watch replaced the follower")
	}
	if overlaps, repeats := rig.fake.anomalies(); overlaps != 0 || repeats != 0 {
		t.Errorf("overlapping calls = %d, repeated positions = %d, want none", overlaps, repeats)
	}
	if got := rig.read(t, ctx, conv, intake.LivePosition{}).Text; got != "ab" {
		t.Errorf("text = %q, want %q", got, "ab")
	}
}

// TestLiveWatchReplacesOlderRun checks that watching a newer run of a
// conversation drops the older run's text and stops its follower.
func TestLiveWatchReplacesOlderRun(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv := ids.New[ids.ConversationID]()
	older, newer := ids.New[ids.RunID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", older)
	intake.LiveWatch(ctx, rig.svc, conv, older)
	rig.fake.add(older, liveTextItem("old"))
	rig.waitBumps(t, 1)
	_, olderDone, _ := intake.LiveFollower(rig.svc, tenantA, conv)

	liveEndRun(t, ctx, rig.db, "k1")
	liveOpenRun(t, ctx, rig.db, conv, "k2", newer)
	intake.LiveWatch(ctx, rig.svc, conv, newer)
	liveWaitDone(t, "the older follower to return", olderDone)
	olderCalls := len(rig.fake.callsOf(older))

	if got, want := rig.read(t, ctx, conv, intake.LivePosition{Run: older, From: 3}), (intake.LiveReply{Run: newer}); got != want {
		t.Errorf("read before the newer run's output = %+v, want %+v", got, want)
	}
	rig.fake.add(older, liveTextItem(" and more"))
	rig.fake.add(newer, liveTextItem("new"))
	rig.waitBumps(t, 2)
	if got, want := rig.read(t, ctx, conv, intake.LivePosition{}), (intake.LiveReply{Run: newer, Text: "new"}); got != want {
		t.Errorf("read = %+v, want %+v", got, want)
	}
	if got := len(rig.fake.callsOf(older)); got != olderCalls {
		t.Errorf("calls for the older run = %d after it was replaced, want %d", got, olderCalls)
	}
}

// TestLiveReplyRebuiltAfterRestart checks that a new service watching the same
// run serves the same text at the same positions.
func TestLiveReplyRebuiltAfterRestart(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	rig.fake.add(run, liveTextItem("这是"), liveTextItem("𠮷 和 😀"), liveToolItem("Bash"), liveTextItem("完"))
	rig.fake.end(run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.waitFollowerDone(t, tenantA, conv)

	whole := rig.read(t, ctx, conv, intake.LivePosition{}).Text
	var boundaries []int
	n := 0
	for _, r := range whole {
		boundaries = append(boundaries, n)
		n += utf16.RuneLen(r)
	}
	boundaries = append(boundaries, n)
	before := make(map[int]intake.LiveReply)
	for _, p := range boundaries {
		before[p] = rig.read(t, ctx, conv, intake.LivePosition{Run: run, From: p})
	}

	liveStop(t, rig.svc)
	rig.svc = rig.start(t)
	if got, want := rig.read(t, ctx, conv, intake.LivePosition{Run: run, From: 2}), (intake.LiveReply{Run: run}); got != want {
		t.Errorf("read before watching = %+v, want %+v", got, want)
	}
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.waitFollowerDone(t, tenantA, conv)
	for _, p := range boundaries {
		if got := rig.read(t, ctx, conv, intake.LivePosition{Run: run, From: p}); got != before[p] {
			t.Errorf("read from %d after the restart = %+v, want %+v", p, got, before[p])
		}
	}
	if calls := rig.fake.callsOf(run); calls[len(calls)-1].From != 0 {
		t.Errorf("the new service asked from %d, want 0", calls[len(calls)-1].From)
	}
}

// TestLiveRetriesAfterFailure checks that a transient error is retried after
// RetryAfter from the same item position without adding text twice.
func TestLiveRetriesAfterFailure(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.fake.add(run, liveTextItem("ab"))
	rig.waitBumps(t, 1)
	rig.waitCalls(t, run, 2)

	rig.fake.failNext(run, errors.New("open /srv/deepflow/secret/path: agent unavailable"))
	liveWait(t, "the retry timer", func() bool { return rig.clock.Waiters() == 1 })
	rig.clock.Advance(liveRetry - time.Millisecond)
	if got := len(rig.fake.callsOf(run)); got != 2 || rig.clock.Waiters() != 1 {
		t.Fatalf("before RetryAfter: calls = %d, waiters = %d, want 2 and 1", got, rig.clock.Waiters())
	}
	rig.clock.Advance(time.Millisecond)
	rig.waitCalls(t, run, 3)
	if calls := rig.fake.callsOf(run); calls[2].From != calls[1].From {
		t.Errorf("retry asked from %d, want %d", calls[2].From, calls[1].From)
	}
	var warned int
	for _, r := range rig.logs.take() {
		if r.Level != slog.LevelWarn {
			continue
		}
		warned++
		if r.Attrs["class"] != "failed" || strings.Contains(fmt.Sprint(r.Attrs), "/srv/deepflow/secret/path") {
			t.Errorf("warning %q has attributes %v, want class failed and no error text", r.Msg, r.Attrs)
		}
	}
	if warned != 1 {
		t.Errorf("%d warnings, want 1", warned)
	}

	rig.fake.add(run, liveTextItem("c"))
	rig.waitBumps(t, 2)
	if got := rig.read(t, ctx, conv, intake.LivePosition{}).Text; got != "abc" {
		t.Errorf("text = %q, want %q", got, "abc")
	}
}

// TestLiveStopsWhenOutputGone checks that ErrLiveOutputGone ends following
// without a retry and keeps the text.
func TestLiveStopsWhenOutputGone(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.fake.add(run, liveTextItem("kept"))
	rig.waitBumps(t, 1)
	rig.waitCalls(t, run, 2)

	rig.fake.failNext(run, fmt.Errorf("adapter: %w", intake.ErrLiveOutputGone))
	rig.waitFollowerDone(t, tenantA, conv)
	if got := len(rig.fake.callsOf(run)); got != 2 {
		t.Errorf("calls = %d, want 2", got)
	}
	if got := rig.clock.Waiters(); got != 0 {
		t.Errorf("armed timers = %d, want 0", got)
	}
	if got, want := rig.read(t, ctx, conv, intake.LivePosition{}), (intake.LiveReply{Run: run, Text: "kept"}); got != want {
		t.Errorf("read = %+v, want %+v", got, want)
	}
}

// TestLiveStopEndsFollowing checks that stop ends a follower blocked in a
// wait, that watch does nothing afterwards and that read still answers.
func TestLiveStopEndsFollowing(t *testing.T) {
	rig := newLiveRig(t)
	ctx := inTenant(t, tenantA)
	conv, run := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, conv, "k1", run)
	intake.LiveWatch(ctx, rig.svc, conv, run)
	rig.fake.add(run, liveTextItem("x"))
	rig.waitBumps(t, 1)
	rig.waitCalls(t, run, 2)
	_, done, _ := intake.LiveFollower(rig.svc, tenantA, conv)

	liveStop(t, rig.svc)
	select {
	case <-done:
	default:
		t.Fatal("stop returned before the follower did")
	}

	later, next := ids.New[ids.ConversationID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctx, rig.db, later, "k2", next)
	intake.LiveWatch(ctx, rig.svc, later, next)
	if _, _, ok := intake.LiveFollower(rig.svc, tenantA, later); ok {
		t.Error("watch after stop kept a run")
	}
	if got := len(rig.fake.callsOf(next)); got != 0 {
		t.Errorf("calls for a run watched after stop = %d, want 0", got)
	}
	if got, want := rig.read(t, ctx, conv, intake.LivePosition{}), (intake.LiveReply{Run: run, Text: "x"}); got != want {
		t.Errorf("read after stop = %+v, want %+v", got, want)
	}
}

// TestLiveReplyTenantScoped checks that the same conversation identifier in
// two tenants keeps two texts, that each follower asks in its own tenant, and
// that read and watch without a tenant do nothing.
func TestLiveReplyTenantScoped(t *testing.T) {
	rig := newLiveRig(t)
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	conv := ids.New[ids.ConversationID]()
	runA, runB := ids.New[ids.RunID](), ids.New[ids.RunID]()
	liveOpenRun(t, ctxA, rig.db, conv, "k1", runA)
	liveOpenRun(t, ctxB, rig.db, conv, "k1", runB)
	intake.LiveWatch(ctxA, rig.svc, conv, runA)
	intake.LiveWatch(ctxB, rig.svc, conv, runB)
	rig.fake.add(runA, liveTextItem("alpha"))
	rig.fake.add(runB, liveTextItem("beta"))
	rig.waitBumps(t, 2)

	for _, tc := range []struct {
		ctx  context.Context
		id   tenant.ID
		run  ids.RunID
		text string
	}{{ctxA, tenantA, runA, "alpha"}, {ctxB, tenantB, runB, "beta"}} {
		if got, want := rig.read(t, tc.ctx, conv, intake.LivePosition{}), (intake.LiveReply{Run: tc.run, Text: tc.text}); got != want {
			t.Errorf("read in %s = %+v, want %+v", tc.id, got, want)
		}
		for _, c := range rig.fake.callsOf(tc.run) {
			if c.Tenant != tc.id {
				t.Errorf("call for the run of %s carried tenant %q", tc.id, c.Tenant)
			}
		}
	}

	if _, err := intake.LiveRead(context.Background(), rig.svc, conv, intake.LivePosition{}); !errors.Is(err, tenant.ErrNoTenantInContext) {
		t.Errorf("read without a tenant: err = %v, want tenant.ErrNoTenantInContext", err)
	}
	stray := ids.New[ids.RunID]()
	intake.LiveWatch(context.Background(), rig.svc, conv, stray)
	if _, _, ok := intake.LiveFollower(rig.svc, "", conv); ok {
		t.Error("watch without a tenant kept a run")
	}
	if got := len(rig.fake.callsOf(stray)); got != 0 {
		t.Errorf("calls for a run watched without a tenant = %d, want 0", got)
	}
}

// TestNewLiveRepliesRequiresDependencies checks that the constructor refuses
// a configuration missing any required dependency and names it.
func TestNewLiveRepliesRequiresDependencies(t *testing.T) {
	h := openIntakeDB(t)
	full := func() intake.LiveConfig {
		return intake.LiveConfig{DB: h, Agent: newLiveFake(), Seq: &liveBumps{}, Clock: clocktest.New(born)}
	}
	for _, tc := range []struct {
		field string
		drop  func(c *intake.LiveConfig)
	}{
		{"DB", func(c *intake.LiveConfig) { c.DB = nil }},
		{"Agent", func(c *intake.LiveConfig) { c.Agent = nil }},
		{"Seq", func(c *intake.LiveConfig) { c.Seq = nil }},
		{"Clock", func(c *intake.LiveConfig) { c.Clock = nil }},
	} {
		t.Run(tc.field, func(t *testing.T) {
			c := full()
			tc.drop(&c)
			svc, err := intake.LiveNew(c)
			if err == nil || !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err = %v, want one naming %s", err, tc.field)
			}
			if svc != nil {
				t.Error("a service was returned with the error")
			}
		})
	}

	svc, err := intake.LiveNew(full())
	if err != nil {
		t.Fatalf("complete configuration: %v", err)
	}
	liveStop(t, svc)
}
