package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// assistantChangesSource names the position of agent's assistant stream in
// intake_positions.
const assistantChangesSource = "agent-assistant-changes"

const (
	// readBatch is the most changes one transaction applies.
	readBatch = 100
	// readInterval is the period of the reads that catch a change whose wake
	// was missed.
	readInterval = 5 * time.Minute
	// readMinBackoff is the delay before the read after a failed one, or
	// after one that left a change waiting for its run to be recorded; it
	// doubles up to the retry interval.
	readMinBackoff = time.Second
)

// errPositionMoved means the stored position changed between reading a batch
// and applying it.
var errPositionMoved = errors.New("intake: the position of agent's assistant stream moved")

// dispatchReader is the reading of agent's assistant stream, guarded by the
// dispatcher's mu.
type dispatchReader struct {
	loop *loop.Loop
	// cancel ends the wait for agent's changes.
	cancel context.CancelFunc
	// wait is the timer of the read made again while changes wait for their
	// runs to be recorded, nil when none waits.
	wait clock.Timer
	// waitDelay is the delay wait was armed with.
	waitDelay time.Duration
	// waiting holds the runs whose changes wait, each logged once.
	waiting map[ids.RunID]struct{}
}

// runWait is a change that waits for its run to be recorded, with the context
// of its tenant.
type runWait struct {
	ctx context.Context
	ch  AssistantChange
}

// startReaderLocked starts reading agent's assistant stream at once, whenever
// agent's sequence moves, every readInterval and, after a failed read, with
// backoff.
func (d *assistantDispatcher) startReaderLocked() {
	l := loop.New(d.read, loop.Options{
		Name: "intake-assistant-changes", Interval: readInterval, RunAtStart: true,
		MinBackoff: readMinBackoff, MaxBackoff: d.retryAfter(), Clock: d.c.Clock,
	})
	ctx, cancel := context.WithCancel(d.lines.base)
	d.reader = dispatchReader{loop: l, cancel: cancel}
	// Take the sequence before the first read so that no change is missed.
	seen := d.c.Agent.ChangeSeq()
	l.Start(d.lines.base)
	d.lines.wg.Add(1)
	go func() {
		defer d.lines.wg.Done()
		for {
			next, err := d.c.Agent.WaitChange(ctx, seen)
			if err != nil {
				return
			}
			seen = next
			l.Wake()
		}
	}()
}

// wakeReader asks for a read as soon as possible, for a change that waits for
// a start to be recorded or to end.
func (d *assistantDispatcher) wakeReader() {
	d.mu.Lock()
	l := d.reader.loop
	d.mu.Unlock()
	if l != nil {
		l.Wake()
	}
}

// stop ends the reading, cancelling a read in progress, and waits within ctx
// for it to return.
func (r dispatchReader) stop(ctx context.Context) error {
	if r.cancel != nil {
		r.cancel()
	}
	if r.loop == nil {
		return nil
	}
	return r.loop.Stop(ctx)
}

// read applies, for every tenant of the roster that can be entered, the
// changes of agent's assistant stream after the tenant's position, and has
// the read made again after a backoff while a change waits for its run to be
// recorded. It fails when the roster or a tenant's changes cannot be read or
// applied.
func (d *assistantDispatcher) read(ctx context.Context) error {
	tenants, err := d.c.Tenants.List(ctx)
	if err != nil {
		return fmt.Errorf("intake: list the tenants to read agent's assistant stream for: %s", errclass.Of(err))
	}
	var (
		errs  []error
		waits []runWait
	)
	for _, t := range tenants {
		tctx, enterErr := d.c.Tenants.EnterRegistered(ctx, t.ID)
		if enterErr != nil {
			continue
		}
		w, readErr := d.readTenant(tctx, t.ID)
		if readErr != nil {
			errs = append(errs, fmt.Errorf("tenant %s: %s", t.ID, errclass.Of(readErr)))
		}
		if w != nil {
			waits = append(waits, *w)
		}
	}
	d.waitForRecords(waits)
	return errors.Join(errs...)
}

// waitForRecords arms the read made again while waits is not empty, with a
// delay from readMinBackoff doubling up to the retry interval, and logs once
// at info level each run whose changes start to wait. An empty waits ends the
// backoff.
func (d *assistantDispatcher) waitForRecords(waits []runWait) {
	d.mu.Lock()
	r := &d.reader
	if r.wait != nil {
		r.wait.Stop()
		r.wait = nil
	}
	if len(waits) == 0 || d.lines.life != lifeRunning {
		r.waitDelay, r.waiting = 0, nil
		d.mu.Unlock()
		return
	}
	r.waitDelay = min(max(2*r.waitDelay, readMinBackoff), d.retryAfter())
	r.wait = d.c.Clock.AfterFunc(r.waitDelay, d.wakeReader)
	var fresh []runWait
	waiting := make(map[ids.RunID]struct{}, len(waits))
	for _, w := range waits {
		if _, seen := r.waiting[w.ch.Run]; !seen {
			fresh = append(fresh, w)
		}
		waiting[w.ch.Run] = struct{}{}
	}
	r.waiting = waiting
	d.mu.Unlock()
	for _, w := range fresh {
		log.FromContext(w.ctx).LogAttrs(w.ctx, slog.LevelInfo, "intake: a change of agent's assistant stream waits for its run to be recorded",
			slog.Uint64("seq", w.ch.Seq), slog.String("kind", string(w.ch.Kind)), slog.String("run", string(w.ch.Run)))
	}
}

// readTenant applies the changes after the position of tenant id, the tenant
// of ctx, one batch per transaction until none is left or a change waits for
// its run to be recorded, which it returns.
func (d *assistantDispatcher) readTenant(ctx context.Context, id tenant.ID) (*runWait, error) {
	for {
		n, w, err := d.readBatch(ctx, id)
		if err != nil || w != nil || n < readBatch {
			return w, err
		}
	}
}

// readBatch reads at most readBatch changes after the stored position. When
// there are some, it applies them and stores the position of the last applied
// in one transaction, bumps once after the commit and then does what the
// changes left. A change naming a run no row records is logged and passed
// over, unless a start or resume of the tenant is marked and not recorded:
// then the batch ends before that change, which readBatch returns as waiting
// for its run to be recorded. An outcome that is missing
// or of a kind intake does not know is logged as a defect and passed over.
// Any other failure rolls the batch back. It returns how many changes it
// applied or passed over and the change that waits, nil when none does.
func (d *assistantDispatcher) readBatch(ctx context.Context, id tenant.ID) (int, *runWait, error) {
	var (
		after   uint64
		changes []AssistantChange
	)
	err := dbtx.ReadOnly(ctx, d.c.DB, nil, func(tx *gorm.DB) error {
		var err error
		if after, err = readAssistantPosition(ctx, tx); err != nil {
			return err
		}
		changes, err = d.c.Agent.Changes(ctx, tx, after, readBatch)
		return err
	})
	if err != nil {
		return 0, nil, fmt.Errorf("intake: read agent's assistant stream: %w", err)
	}
	if len(changes) == 0 {
		return 0, nil, nil
	}
	var (
		done    []applied
		skipped []AssistantChange
		defects []skippedDefect
		n       int
	)
	err = d.write(ctx, func(ctx context.Context, tx *gorm.DB) (bool, error) {
		done, skipped, defects, n = nil, nil, nil, 0
		pos, posErr := readAssistantPosition(ctx, tx)
		if posErr != nil {
			return false, posErr
		}
		if pos != after {
			return false, fmt.Errorf("%w: from %d to %d", errPositionMoved, after, pos)
		}
		for _, ch := range changes {
			a, applyErr := d.applyChange(ctx, tx, ch)
			switch {
			case errors.Is(applyErr, errRunUnknown):
				waiting, waitErr := startsUnrecorded(ctx, tx)
				if waitErr != nil || waiting {
					return n > 0, d.endBatch(ctx, tx, changes[:n], waitErr)
				}
				skipped = append(skipped, ch)
			case errors.Is(applyErr, errOutcomeUnknown):
				defects = append(defects, skippedDefect{ch: ch, err: applyErr})
			case applyErr != nil:
				return false, fmt.Errorf("intake: apply change %d of agent's assistant stream: %w", ch.Seq, applyErr)
			default:
				done = append(done, a)
			}
			n++
		}
		return true, d.endBatch(ctx, tx, changes, nil)
	})
	if err != nil {
		return 0, nil, err
	}
	for _, ch := range skipped {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "intake: passed over a change of agent's assistant stream naming a run intake has no row for",
			slog.Uint64("seq", ch.Seq), slog.String("kind", string(ch.Kind)), slog.String("run", string(ch.Run)))
	}
	for _, s := range defects {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "intake: defect: passed over an outcome of agent's assistant stream intake cannot apply",
			slog.Uint64("seq", s.ch.Seq), slog.String("run", string(s.ch.Run)), slog.String("error_class", errclass.Of(s.err, errclass.Named{Err: errOutcomeUnknown, Name: "outcome-unknown"})))
	}
	for _, a := range done {
		d.afterApply(ctx, id, a)
	}
	if n < len(changes) {
		return n, &runWait{ctx: ctx, ch: changes[n]}, nil
	}
	return n, nil, nil
}

// skippedDefect is a change passed over as a defect and why.
type skippedDefect struct {
	ch  AssistantChange
	err error
}

// endBatch stores the position of the last of applied, when there is one and
// err is nil, and returns err.
func (d *assistantDispatcher) endBatch(ctx context.Context, tx *gorm.DB, applied []AssistantChange, err error) error {
	if err != nil || len(applied) == 0 {
		return err
	}
	last := strconv.FormatUint(applied[len(applied)-1].Seq, 10)
	return writePosition(ctx, tx, assistantChangesSource, last, d.c.Clock.Now())
}

// startsUnrecorded reports whether a row of the tenant of ctx is marked, not
// recorded and open: a start or resume whose run agent may know already.
func startsUnrecorded(ctx context.Context, tx *gorm.DB) (bool, error) {
	var n int64
	if err := tx.WithContext(ctx).Model(&runRow{}).
		Where("outcome = '' AND dispatched_at IS NOT NULL AND run_id = ''").Count(&n).Error; err != nil {
		return false, fmt.Errorf("intake: read the starts not recorded: %w", err)
	}
	return n > 0, nil
}

// readAssistantPosition returns the sequence of the last change of agent's
// assistant stream applied in the tenant of ctx, zero when none was.
func readAssistantPosition(ctx context.Context, tx *gorm.DB) (uint64, error) {
	pos, err := readPosition(ctx, tx, assistantChangesSource)
	if err != nil || pos == "" {
		return 0, err
	}
	n, err := strconv.ParseUint(pos, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("intake: position %q of agent's assistant stream: %w", pos, err)
	}
	return n, nil
}
