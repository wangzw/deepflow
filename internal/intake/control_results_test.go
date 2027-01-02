package intake_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/catalog"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/intake/migrations"
)

const controlGoneTenant tenant.ID = "t_gone"

// controlResultsRig is the real reader over SQLite with the feed and roster
// doubles, a counting change sequence and a manual clock. The database logs
// through t, since some tests make a statement fail on purpose.
type controlResultsRig struct {
	h      *gorm.DB
	feed   *intake.ControlFeed
	roster *intake.ControlRoster
	seq    *intake.ControlSeq
	clk    *clocktest.Manual
	reader *intake.ControlResultReader
}

func newControlResultsRig(t *testing.T, tenants ...tenant.Tenant) *controlResultsRig {
	t.Helper()
	declared := core.Module{Name: intake.ModuleName, Resources: []any{db.Migrations{FS: migrations.FS}}}
	h := dbtest.OpenWith(t, sqlitetest.Options{DeclarationsOnly: true, Log: t}, catalog.Module(), declared).DB()
	rig := &controlResultsRig{
		h: h, feed: &intake.ControlFeed{}, roster: intake.NewControlRoster(t, tenants...),
		seq: &intake.ControlSeq{}, clk: clocktest.New(controlNow),
	}
	rig.reader = intake.NewControlResultReader(h, rig.feed, rig.roster, rig.seq, rig.clk)
	return rig
}

func controlTenant(id tenant.ID, status tenant.Status) tenant.Tenant {
	return tenant.Tenant{ID: id, Name: string(id), Status: status}
}

// controlResultsEntry appends a control entry with key and outcome, settled
// exactly when the outcome is final.
func controlResultsEntry(t *testing.T, ctx context.Context, h *gorm.DB, conv ids.ConversationID, key string, outcome intake.ControlOutcome) intake.EntryNo {
	t.Helper()
	e, _ := appendIn(t, ctx, h, intake.NewEntry{
		Conversation: conv, Kind: intake.EntryControl, Time: born, Key: key, Run: ids.New[ids.RunID](),
		Control: controlWithdraw, Target: "target-" + key, Outcome: string(outcome),
		Settled: outcome != intake.ControlPending,
	})
	return e.No
}

func controlResult(conv ids.ConversationID, key string, outcome intake.ControlOutcome, reason string) intake.ControlFeedResult {
	return intake.ControlFeedResult{Key: ids.IdempotencyKey(string(conv) + ":" + key), Outcome: outcome, Reason: reason}
}

func controlResultsPosition(t *testing.T, ctx context.Context, h *gorm.DB) string {
	t.Helper()
	p, err := intake.ReadPosition(ctx, h, intake.ControlResultsSource)
	if err != nil {
		t.Fatalf("read position: %v", err)
	}
	return p
}

func controlWantPosition(t *testing.T, ctx context.Context, h *gorm.DB, want string) {
	t.Helper()
	if got := controlResultsPosition(t, ctx, h); got != want {
		t.Fatalf("position = %q, want %q", got, want)
	}
}

func controlWantBumps(t *testing.T, seq *intake.ControlSeq, want int) {
	t.Helper()
	if got := intake.ControlBumps(seq); got != want {
		t.Fatalf("bumps = %d, want %d", got, want)
	}
}

func controlCatchUp(t *testing.T, ctx context.Context, r *intake.ControlResultReader, want bool) {
	t.Helper()
	if got := intake.CatchUpControlResults(ctx, r); got != want {
		t.Fatalf("catch-up without a failure = %v, want %v", got, want)
	}
}

// controlResultsLog collects the records of a text logger.
type controlResultsLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *controlResultsLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

// wantFailure checks that the log holds a failure record with the class
// "failed" and parts, and none of text, the failure's text.
func (l *controlResultsLog) wantFailure(t *testing.T, text string, parts ...string) {
	t.Helper()
	l.mu.Lock()
	out := l.buf.String()
	l.mu.Unlock()
	for _, p := range append([]string{intake.ControlResultsLogMessage, "class=failed"}, parts...) {
		if !strings.Contains(out, p) {
			t.Fatalf("log %q lacks %q", out, p)
		}
	}
	if strings.Contains(out, text) {
		t.Fatalf("log %q carries the error text %q", out, text)
	}
}

func controlResultsLogged() (context.Context, *controlResultsLog) {
	l := &controlResultsLog{}
	return log.WithLogger(context.Background(), slog.New(slog.NewTextHandler(l, nil))), l
}

func controlEventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestControlResultUpdatesEntry checks that a final result settles its
// pending control entry, and nothing else, in the transaction that moves the
// position, with one bump after the commit.
func TestControlResultUpdatesEntry(t *testing.T) {
	bg := context.Background()

	t.Run("settles pending entries and moves the position", func(t *testing.T) {
		rig := newControlResultsRig(t, controlTenant(tenantA, tenant.StatusActive))
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		pending := controlResultsEntry(t, ctx, rig.h, conv, "k1", intake.ControlPending)
		settled := controlResultsEntry(t, ctx, rig.h, conv, "k2", intake.ControlApplied)
		unsettled := controlResultsEntry(t, ctx, rig.h, conv, "k3", intake.ControlPending)
		tell, _ := appendIn(t, ctx, rig.h, intake.NewEntry{
			Conversation: conv, Kind: intake.EntryTell, Time: born, Key: "k4",
			Session: ids.New[ids.SessionID](), Outcome: string(intake.TellDelivered),
		})
		intake.AddControlResults(rig.feed, tenantA,
			controlResult(conv, "k1", intake.ControlNotApplied, "no such directory"),
			controlResult(conv, "k2", intake.ControlNotApplied, "too late"),
			controlResult(conv, "k3", intake.ControlPending, ""),
			controlResult(conv, "k4", intake.ControlApplied, "a tell's result"),
			controlResult(conv, "k9", intake.ControlApplied, ""),
			intake.ControlFeedResult{Key: "no-colon", Outcome: intake.ControlApplied},
		)

		controlCatchUp(t, bg, rig.reader, true)

		row := storedRow(t, ctx, rig.h, conv, pending)
		controlWantSettled(t, row, intake.ControlNotApplied, "no such directory")
		if !row.UpdatedAt.Equal(controlNow) {
			t.Fatalf("settled entry updated at %v, want the clock's %v", row.UpdatedAt, controlNow)
		}
		row = storedRow(t, ctx, rig.h, conv, settled)
		controlWantSettled(t, row, intake.ControlApplied, "")
		if !row.UpdatedAt.Equal(born) {
			t.Fatalf("entry settled before was updated at %v", row.UpdatedAt)
		}
		controlWantSettled(t, storedRow(t, ctx, rig.h, conv, unsettled), intake.ControlPending, "")
		if row := storedRow(t, ctx, rig.h, conv, tell.No); row.Outcome != string(intake.TellDelivered) || row.Reason != "" || row.Settled {
			t.Fatalf("tell entry = %+v, want it unchanged", row)
		}
		controlWantPosition(t, ctx, rig.h, "6")
		controlWantBumps(t, rig.seq, 1)

		reads := intake.ControlFeedReads(rig.feed)
		if len(reads) != 2 || reads[0].After != "" || reads[1].After != "6" {
			t.Fatalf("reads = %+v, want one after the start and one after 6", reads)
		}
		for _, rd := range reads {
			_, inTx := rd.Tx.Statement.ConnPool.(gorm.TxCommitter)
			if !inTx || rd.Tenant != tenantA || rd.Limit != intake.ControlResultsPageSize {
				t.Fatalf("read of tenant %s with limit %d, in a transaction: %v; want %s, %d, true",
					rd.Tenant, rd.Limit, inTx, tenantA, intake.ControlResultsPageSize)
			}
		}
	})

	t.Run("entries and position commit together", func(t *testing.T) {
		rig := newControlResultsRig(t, controlTenant(tenantA, tenant.StatusActive))
		ctx := inTenant(t, tenantA)
		conv := controlConversation(t, ctx, rig.h, nil, nil)
		no := controlResultsEntry(t, ctx, rig.h, conv, "k1", intake.ControlPending)
		intake.AddControlResults(rig.feed, tenantA, controlResult(conv, "k1", intake.ControlApplied, ""))
		if err := rig.h.WithContext(ctx).Exec(`CREATE TRIGGER control_results_refuse BEFORE INSERT ON intake_positions
			BEGIN SELECT RAISE(ABORT, 'position refused'); END`).Error; err != nil {
			t.Fatalf("create trigger: %v", err)
		}

		logCtx, logs := controlResultsLogged()
		controlCatchUp(t, logCtx, rig.reader, false)
		logs.wantFailure(t, "position refused", string(tenantA))
		controlWantSettled(t, storedRow(t, ctx, rig.h, conv, no), intake.ControlPending, "")
		controlWantPosition(t, ctx, rig.h, "")
		controlWantBumps(t, rig.seq, 0)

		if err := rig.h.WithContext(ctx).Exec(`DROP TRIGGER control_results_refuse`).Error; err != nil {
			t.Fatalf("drop trigger: %v", err)
		}
		controlCatchUp(t, bg, rig.reader, true)
		controlWantSettled(t, storedRow(t, ctx, rig.h, conv, no), intake.ControlApplied, "")
		controlWantPosition(t, ctx, rig.h, "1")
		controlWantBumps(t, rig.seq, 1)
	})
}

// TestControlResultReaderResumesFromPosition checks that a new reader starts
// after the stored position, and that a failed read commits nothing and is
// applied by the next catch-up.
func TestControlResultReaderResumesFromPosition(t *testing.T) {
	bg := context.Background()
	rig := newControlResultsRig(t, controlTenant(tenantA, tenant.StatusActive))
	ctx := inTenant(t, tenantA)
	conv := controlConversation(t, ctx, rig.h, nil, nil)
	first := controlResultsEntry(t, ctx, rig.h, conv, "k1", intake.ControlPending)
	second := controlResultsEntry(t, ctx, rig.h, conv, "k2", intake.ControlPending)
	third := controlResultsEntry(t, ctx, rig.h, conv, "k3", intake.ControlPending)
	intake.AddControlResults(rig.feed, tenantA,
		controlResult(conv, "k1", intake.ControlApplied, ""),
		controlResult(conv, "k2", intake.ControlNotApplied, "refused"))
	controlCatchUp(t, bg, rig.reader, true)
	controlWantPosition(t, ctx, rig.h, "2")

	seq := &intake.ControlSeq{}
	restarted := intake.NewControlResultReader(rig.h, rig.feed, rig.roster, seq, rig.clk)
	before := len(intake.ControlFeedReads(rig.feed))
	controlCatchUp(t, bg, restarted, true)
	if reads := intake.ControlFeedReads(rig.feed)[before:]; len(reads) != 1 || reads[0].After != "2" {
		t.Fatalf("reads of the new reader = %+v, want one after 2", reads)
	}
	controlWantBumps(t, seq, 0)

	intake.AddControlResults(rig.feed, tenantA, controlResult(conv, "k3", intake.ControlApplied, ""))
	intake.FailControlFeed(rig.feed, errors.New("open /srv/deepflow/secret/path: flow unavailable"))
	logCtx, logs := controlResultsLogged()
	controlCatchUp(t, logCtx, restarted, false)
	logs.wantFailure(t, "/srv/deepflow/secret/path", string(tenantA))
	controlWantSettled(t, storedRow(t, ctx, rig.h, conv, third), intake.ControlPending, "")
	controlWantPosition(t, ctx, rig.h, "2")
	controlWantBumps(t, seq, 0)

	intake.FailControlFeed(rig.feed, nil)
	controlCatchUp(t, bg, restarted, true)
	controlWantSettled(t, storedRow(t, ctx, rig.h, conv, first), intake.ControlApplied, "")
	controlWantSettled(t, storedRow(t, ctx, rig.h, conv, second), intake.ControlNotApplied, "refused")
	controlWantSettled(t, storedRow(t, ctx, rig.h, conv, third), intake.ControlApplied, "")
	controlWantPosition(t, ctx, rig.h, "3")
	controlWantBumps(t, seq, 1)
}

// TestControlResultReaderRetriesStalledPage checks that a page with results
// whose next position equals the position read after is a failure of the
// feed: it commits nothing, is logged and is read again only after the retry
// delay.
func TestControlResultReaderRetriesStalledPage(t *testing.T) {
	rig := newControlResultsRig(t, controlTenant(tenantA, tenant.StatusActive))
	ctx := inTenant(t, tenantA)
	conv := controlConversation(t, ctx, rig.h, nil, nil)
	no := controlResultsEntry(t, ctx, rig.h, conv, "k1", intake.ControlPending)
	intake.AddControlResults(rig.feed, tenantA, controlResult(conv, "k1", intake.ControlApplied, ""))
	intake.StallControlFeed(rig.feed, true)

	logCtx, logs := controlResultsLogged()
	runCtx, cancel := context.WithCancel(logCtx)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		_ = intake.RunControlResults(runCtx, rig.reader)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})

	controlEventually(t, "the retry timer after the stalled page", func() bool { return rig.clk.Waiters() == 1 })
	if n := len(intake.ControlFeedReads(rig.feed)); n != 1 {
		t.Fatalf("reads before the retry = %d, want 1", n)
	}
	logs.wantFailure(t, "does not advance", string(tenantA))
	controlWantSettled(t, storedRow(t, ctx, rig.h, conv, no), intake.ControlPending, "")
	controlWantPosition(t, ctx, rig.h, "")
	controlWantBumps(t, rig.seq, 0)

	intake.StallControlFeed(rig.feed, false)
	rig.clk.Advance(intake.ControlResultsRetryDelay)
	controlEventually(t, "the retry to apply the page", func() bool { return storedRow(t, ctx, rig.h, conv, no).Settled })
	controlWantSettled(t, storedRow(t, ctx, rig.h, conv, no), intake.ControlApplied, "")
	controlWantPosition(t, ctx, rig.h, "1")
}

// TestControlResultReaderPerTenant checks that every tenant that is not
// deleted keeps its own position, that a result read in one tenant changes
// nothing in another, and that one tenant's failure does not stop the others.
func TestControlResultReaderPerTenant(t *testing.T) {
	bg := context.Background()
	rig := newControlResultsRig(t,
		controlTenant(tenantA, tenant.StatusActive),
		controlTenant(tenantB, tenant.StatusDisabled),
		controlTenant(controlGoneTenant, tenant.StatusDeleted))
	ctxA, ctxB := inTenant(t, tenantA), inTenant(t, tenantB)
	convA := controlConversation(t, ctxA, rig.h, nil, nil)
	convB := controlConversation(t, ctxB, rig.h, nil, nil)
	noA := controlResultsEntry(t, ctxA, rig.h, convA, "k1", intake.ControlPending)
	noB := controlResultsEntry(t, ctxB, rig.h, convB, "k1", intake.ControlPending)

	intake.AddControlResults(rig.feed, tenantA,
		controlResult(convA, "k1", intake.ControlApplied, ""),
		controlResult(convB, "k1", intake.ControlApplied, ""))
	controlCatchUp(t, bg, rig.reader, true)
	controlWantSettled(t, storedRow(t, ctxA, rig.h, convA, noA), intake.ControlApplied, "")
	controlWantSettled(t, storedRow(t, ctxB, rig.h, convB, noB), intake.ControlPending, "")
	controlWantPosition(t, ctxA, rig.h, "2")
	controlWantPosition(t, ctxB, rig.h, "")
	if got := intake.ControlRosterEntered(rig.roster); !slices.Equal(got, []tenant.ID{tenantA, tenantB}) {
		t.Fatalf("entered tenants = %v, want %v", got, []tenant.ID{tenantA, tenantB})
	}

	intake.AddControlResults(rig.feed, tenantB, controlResult(convB, "k1", intake.ControlNotApplied, "refused"))
	controlCatchUp(t, bg, rig.reader, true)
	controlWantSettled(t, storedRow(t, ctxB, rig.h, convB, noB), intake.ControlNotApplied, "refused")
	controlWantPosition(t, ctxA, rig.h, "2")
	controlWantPosition(t, ctxB, rig.h, "1")

	laterA := controlResultsEntry(t, ctxA, rig.h, convA, "k2", intake.ControlPending)
	laterB := controlResultsEntry(t, ctxB, rig.h, convB, "k2", intake.ControlPending)
	intake.AddControlResults(rig.feed, tenantA, controlResult(convA, "k2", intake.ControlApplied, ""))
	intake.AddControlResults(rig.feed, tenantB, controlResult(convB, "k2", intake.ControlApplied, ""))
	commit(t, ctxA, rig.h, func(tx *gorm.DB) error {
		return intake.WritePosition(ctxA, tx, intake.ControlResultsSource, "not-a-position", born)
	})
	logCtx, logs := controlResultsLogged()
	controlCatchUp(t, logCtx, rig.reader, false)
	logs.wantFailure(t, "not-a-position", string(tenantA))
	controlWantSettled(t, storedRow(t, ctxA, rig.h, convA, laterA), intake.ControlPending, "")
	controlWantSettled(t, storedRow(t, ctxB, rig.h, convB, laterB), intake.ControlApplied, "")
	controlWantPosition(t, ctxB, rig.h, "2")
	if slices.Contains(intake.ControlRosterEntered(rig.roster), controlGoneTenant) {
		t.Fatalf("the deleted tenant was entered")
	}
}

// TestControlResultReaderFollowsChanges checks that run catches up at start
// and after flow's sequence moves, retries a failure after the delay on the
// clock or at the next change, and returns when its context ends.
func TestControlResultReaderFollowsChanges(t *testing.T) {
	rig := newControlResultsRig(t,
		controlTenant(tenantA, tenant.StatusActive),
		controlTenant(controlGoneTenant, tenant.StatusDeleted))
	ctx := inTenant(t, tenantA)
	conv := controlConversation(t, ctx, rig.h, nil, nil)
	// Each catch-up that applies one result reads that page and an empty one.
	readsDone := func(n int) {
		t.Helper()
		controlEventually(t, "the reader to finish its reads", func() bool {
			return len(intake.ControlFeedReads(rig.feed)) == n
		})
	}
	settledSoon := func(no intake.EntryNo, what string, reads int) {
		t.Helper()
		controlEventually(t, what, func() bool { return storedRow(t, ctx, rig.h, conv, no).Settled })
		readsDone(reads)
	}
	failNextChange := func(key string, reads int) intake.EntryNo {
		t.Helper()
		no := controlResultsEntry(t, ctx, rig.h, conv, key, intake.ControlPending)
		intake.AddControlResults(rig.feed, tenantA, controlResult(conv, key, intake.ControlApplied, ""))
		intake.FailControlFeed(rig.feed, errors.New("flow unavailable"))
		rig.feed.Bump()
		controlEventually(t, "the retry timer", func() bool { return rig.clk.Waiters() == 1 })
		if got := len(intake.ControlFeedReads(rig.feed)); got != reads+1 {
			t.Fatalf("reads after the failure = %d, want %d", got, reads+1)
		}
		controlWantSettled(t, storedRow(t, ctx, rig.h, conv, no), intake.ControlPending, "")
		intake.FailControlFeed(rig.feed, nil)
		return no
	}

	first := controlResultsEntry(t, ctx, rig.h, conv, "k1", intake.ControlPending)
	intake.AddControlResults(rig.feed, tenantA, controlResult(conv, "k1", intake.ControlApplied, ""))
	logCtx, logs := controlResultsLogged()
	runCtx, cancel := context.WithCancel(logCtx)
	var runErr error
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		runErr = intake.RunControlResults(runCtx, rig.reader)
	}()
	t.Cleanup(func() {
		cancel()
		<-finished
	})

	settledSoon(first, "the result present at start", 2)

	second := controlResultsEntry(t, ctx, rig.h, conv, "k2", intake.ControlPending)
	intake.AddControlResults(rig.feed, tenantA, controlResult(conv, "k2", intake.ControlApplied, ""))
	rig.feed.Bump()
	settledSoon(second, "the result after a change", 4)

	third := failNextChange("k3", 4)
	logs.wantFailure(t, "flow unavailable", string(tenantA))
	if got, want := rig.clk.Deadlines(), []time.Time{controlNow.Add(intake.ControlResultsRetryDelay)}; !slices.Equal(got, want) {
		t.Fatalf("retry deadlines = %v, want %v", got, want)
	}
	rig.clk.Advance(intake.ControlResultsRetryDelay)
	settledSoon(third, "the retry after the delay", 7)

	fourth := failNextChange("k4", 7)
	rig.feed.Bump()
	settledSoon(fourth, "the retry at the next change", 10)
	controlEventually(t, "the retry timer to stop", func() bool { return rig.clk.Waiters() == 0 })

	if slices.Contains(intake.ControlRosterEntered(rig.roster), controlGoneTenant) {
		t.Fatalf("the deleted tenant was entered")
	}
	cancel()
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Fatal("run did not return after its context ended")
	}
	if runErr != nil {
		t.Fatalf("run = %v, want nil", runErr)
	}
}
