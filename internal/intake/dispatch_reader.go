package intake

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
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
	// readMinBackoff is the delay before the read after a failed one; it
	// doubles up to the retry interval.
	readMinBackoff = time.Second
)

var (
	// errPositionMoved means the stored position changed between reading a
	// batch and applying it.
	errPositionMoved = errors.New("intake: the position of agent's assistant stream moved")
	// errRunNotRecorded means a change names a run no row records while a
	// start or resume of the tenant is marked and not recorded, so the run
	// may be that one's.
	errRunNotRecorded = errors.New("intake: a change of agent's assistant stream names a run not recorded yet")
)

// dispatchReader is the reading of agent's assistant stream, guarded by the
// dispatcher's mu.
type dispatchReader struct {
	loop *loop.Loop
	// cancel ends the wait for agent's changes.
	cancel context.CancelFunc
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
// changes of agent's assistant stream after the tenant's position. It fails
// when the roster or a tenant's changes cannot be read or applied.
func (d *assistantDispatcher) read(ctx context.Context) error {
	tenants, err := d.c.Tenants.List(ctx)
	if err != nil {
		return fmt.Errorf("intake: list the tenants to read agent's assistant stream for: %w", err)
	}
	var errs []error
	for _, t := range tenants {
		tctx, enterErr := d.c.Tenants.EnterRegistered(ctx, t.ID)
		if enterErr != nil {
			continue
		}
		if err = d.readTenant(tctx, t.ID); err != nil {
			errs = append(errs, fmt.Errorf("tenant %s: %w", t.ID, err))
		}
	}
	return errors.Join(errs...)
}

// readTenant applies the changes after the position of tenant id, the tenant
// of ctx, one batch per transaction until none is left.
func (d *assistantDispatcher) readTenant(ctx context.Context, id tenant.ID) error {
	for {
		n, err := d.readBatch(ctx, id)
		if err != nil || n < readBatch {
			return err
		}
	}
}

// readBatch reads at most readBatch changes after the stored position. When
// there are some, it applies them and stores the position of the last applied
// in one transaction, bumps once after the commit and then does what the
// changes left. A change naming a run no row records is logged and passed
// over, unless a start or resume of the tenant is marked and not recorded:
// then the batch ends before that change and readBatch fails with
// errRunNotRecorded, so the change is read again. An outcome that is missing
// or of a kind intake does not know is logged as a defect and passed over.
// Any other failure rolls the batch back. It returns how many changes it
// applied or passed over.
func (d *assistantDispatcher) readBatch(ctx context.Context, id tenant.ID) (int, error) {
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
		return 0, fmt.Errorf("intake: read agent's assistant stream: %w", err)
	}
	if len(changes) == 0 {
		return 0, nil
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
		return 0, err
	}
	for _, ch := range skipped {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelWarn, "intake: passed over a change of agent's assistant stream naming a run intake has no row for",
			slog.Uint64("seq", ch.Seq), slog.String("kind", string(ch.Kind)), slog.String("run", string(ch.Run)))
	}
	for _, s := range defects {
		log.FromContext(ctx).LogAttrs(ctx, slog.LevelError, "intake: defect: passed over an outcome of agent's assistant stream intake cannot apply",
			slog.Uint64("seq", s.ch.Seq), slog.String("run", string(s.ch.Run)), slog.String("error", s.err.Error()))
	}
	for _, a := range done {
		d.afterApply(ctx, id, a)
	}
	if n < len(changes) {
		ch := changes[n]
		return n, fmt.Errorf("%w: change %d names run %s", errRunNotRecorded, ch.Seq, ch.Run)
	}
	return n, nil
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
