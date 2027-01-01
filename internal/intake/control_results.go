package intake

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	// controlResultsSource is the intake_positions source of flow's
	// control-result stream.
	controlResultsSource = "flow-control-results"
	// controlResultsPageSize is the most results one transaction applies.
	controlResultsPageSize = 100
	// controlResultsRetryDelay is how long the reader waits after a failure
	// before it catches up again, unless flow changes first.
	controlResultsRetryDelay = 5 * time.Second
	// controlResultsLogMessage is the message of a failure's log record.
	controlResultsLogMessage = "intake control results: catch-up failed"
)

// controlResultReader writes the results flow reports after a control
// returned onto the control entries they belong to (design-intake
// "调用控制和发话").
type controlResultReader struct {
	db     *gorm.DB
	feed   ControlResultFeed
	roster controlRoster
	seq    bumper
	clk    clock.Clock
}

// newControlResultReader returns the reader that follows feed for every
// tenant of roster, writes through handle, stamps times from clk and bumps
// seq once after each committed page that changed an entry.
func newControlResultReader(handle *gorm.DB, feed ControlResultFeed, roster controlRoster, seq bumper, clk clock.Clock) *controlResultReader {
	return &controlResultReader{db: handle, feed: feed, roster: roster, seq: seq, clk: clk}
}

// run catches up every tenant of the roster that is not deleted, and again
// each time flow's change sequence moves. A failure is logged and retried
// after controlResultsRetryDelay on the clock or at the next change,
// whichever comes first. It returns nil once ctx ends.
func (r *controlResultReader) run(ctx context.Context) error {
	seen := r.feed.ChangeSeq()
	for ctx.Err() == nil {
		ok := r.catchUp(ctx)
		seen = r.wait(ctx, seen, !ok)
	}
	return nil
}

// wait returns flow's change sequence once it is greater than seen; with
// retry it also returns when controlResultsRetryDelay has passed, with the
// sequence taken then. It returns when ctx ends.
func (r *controlResultReader) wait(ctx context.Context, seen uint64, retry bool) uint64 {
	if !retry {
		next, _ := r.feed.WaitChange(ctx, seen)
		return next
	}
	timer := r.clk.NewTimer(controlResultsRetryDelay)
	defer timer.Stop()
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	changed := make(chan uint64, 1)
	go func() {
		if next, err := r.feed.WaitChange(waitCtx, seen); err == nil {
			changed <- next
		}
	}()
	select {
	case next := <-changed:
		return next
	case <-timer.C():
		return r.feed.ChangeSeq()
	case <-ctx.Done():
		return seen
	}
}

// catchUp applies the new results of every tenant of the roster that is not
// deleted and reports whether all of them were read without a failure. A
// tenant's failure is logged and does not stop the others.
func (r *controlResultReader) catchUp(ctx context.Context) bool {
	tenants, err := r.roster.List(ctx)
	if err != nil {
		controlLogFailure(ctx, "", fmt.Errorf("intake: list the tenants: %w", err))
		return false
	}
	ok := true
	for _, tn := range tenants {
		if tn.Status == tenant.StatusDeleted {
			continue
		}
		if ctx.Err() != nil {
			return false
		}
		if ferr := r.catchUpTenant(ctx, tn.ID); ferr != nil {
			controlLogFailure(ctx, tn.ID, ferr)
			ok = false
		}
	}
	return ok
}

// catchUpTenant applies tenant id's pages until a page is empty.
func (r *controlResultReader) catchUpTenant(ctx context.Context, id tenant.ID) error {
	ctx, err := r.roster.EnterRegistered(ctx, id)
	if err != nil {
		return fmt.Errorf("intake: enter tenant %s: %w", id, err)
	}
	for {
		n, changed, perr := r.applyPage(ctx)
		if perr != nil {
			return perr
		}
		if changed {
			r.seq.Bump()
		}
		if n == 0 {
			return nil
		}
	}
}

// applyPage reads, in one transaction, the page of results after the stored
// position, settles the pending control entries its final results name and
// moves the position past the page. It returns how many results the page
// held and whether an entry changed. A page with results whose Next does not
// advance is a failure, so that catchUpTenant does not read it again at once.
func (r *controlResultReader) applyPage(ctx context.Context) (int, bool, error) {
	var (
		n       int
		changed bool
	)
	err := db.Transact(ctx, r.db, func(ctx context.Context, tx *gorm.DB) error {
		after, err := readPosition(ctx, tx, controlResultsSource)
		if err != nil {
			return err
		}
		page, err := r.feed.ControlResultsAfter(ctx, tx, after, controlResultsPageSize)
		if err != nil {
			return fmt.Errorf("intake: read control results after %q: %w", after, err)
		}
		if len(page.Results) > 0 && page.Next == after {
			return fmt.Errorf("intake: the page of %d control results after %q does not advance the position", len(page.Results), after)
		}
		now := r.clk.Now()
		for _, res := range page.Results {
			settled, serr := controlApplyResult(ctx, tx, res, now)
			if serr != nil {
				return serr
			}
			changed = changed || settled
		}
		n = len(page.Results)
		if page.Next == after {
			return nil
		}
		return writePosition(ctx, tx, controlResultsSource, page.Next, now)
	})
	if err != nil {
		return 0, false, err
	}
	return n, changed, nil
}

// controlApplyResult settles the pending control entry res's key names with
// res's final outcome and reports whether it did. A pending result, a key
// that does not split into conversation and key, and a key naming no control
// entry, such as a tell's, change nothing.
func controlApplyResult(ctx context.Context, tx *gorm.DB, res ControlFeedResult, at time.Time) (bool, error) {
	if res.Outcome != ControlApplied && res.Outcome != ControlNotApplied {
		return false, nil
	}
	conv, key, ok := strings.Cut(string(res.Key), ":")
	if !ok || conv == "" || key == "" {
		return false, nil
	}
	e, found, err := controlEntryByKey(ctx, tx, ids.ConversationID(conv), key)
	if err != nil || !found {
		return false, err
	}
	return controlSettle(ctx, tx, ids.ConversationID(conv), e.No, res.Outcome, res.Reason, at)
}

// controlLogFailure writes a failure of a catch-up through ctx's logger,
// unless ctx has ended; id is empty when no tenant was being caught up.
func controlLogFailure(ctx context.Context, id tenant.ID, err error) {
	if ctx.Err() != nil {
		return
	}
	attrs := []slog.Attr{slog.String("class", errClass(err))}
	if id != "" {
		attrs = append(attrs, slog.String("tenant", string(id)))
	}
	log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, controlResultsLogMessage, attrs...)
}
