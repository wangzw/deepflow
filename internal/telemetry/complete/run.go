package complete

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vislake/speed/pkg/log"
	"github.com/vislake/speed/pkg/loop"
	"github.com/vislake/speed/pkg/tenant"
)

// sweepInterval is the period of the timer's sweep.
const sweepInterval = time.Minute

// triggers is the state of the completion's triggers. The zero value is
// ready for Start.
type triggers struct {
	mu       sync.Mutex
	started  bool
	stopped  bool
	loop     *loop.Loop
	cancel   context.CancelFunc
	waitDone chan struct{}

	// changed is set when agent's change sequence rose and cleared by the
	// sweep that follows.
	changed atomic.Bool
	// swept, watermarks and onSweep are touched only by the loop's runs;
	// watermarks holds, per tenant, the latest end time agent reported.
	swept      bool
	watermarks map[tenant.ID]time.Time
	// onSweep, when set before Start, is called at the end of every sweep.
	onSweep func(context.Context, sweepKind)
}

// Start starts the triggers: a sweep at once, one whenever agent's change
// sequence rises and one every sweepInterval, one at a time. It returns
// without waiting for the first sweep. The triggers log through
// log.FromContext(ctx); ending ctx does not stop them. A Start after Stop does
// nothing; a second Start panics.
func (c *Completer) Start(ctx context.Context) {
	t := &c.trig
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.started {
		panic("telemetry/complete: Start called twice")
	}
	t.started = true
	if t.stopped {
		return
	}
	t.watermarks = map[tenant.ID]time.Time{}
	t.loop = loop.New(c.runSweep, loop.Options{
		Name:       "telemetry-completion",
		Interval:   sweepInterval,
		RunAtStart: true,
		Clock:      c.cfg.Clock,
	})
	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	t.cancel = cancel
	t.waitDone = make(chan struct{})
	seen := c.cfg.Runs.ChangeSeq()
	t.loop.Start(ctx)
	go c.waitChanges(wctx, seen)
}

// Stop stops the triggers and waits for the sweep in flight, whose context it
// cancels; a run whose completion that interrupts stays pending. It returns
// an error wrapping ctx.Err() when ctx ends first. It may be called before
// Start and more than once; a later call waits again.
func (c *Completer) Stop(ctx context.Context) error {
	t := &c.trig
	t.mu.Lock()
	t.stopped = true
	lp, cancel, waitDone := t.loop, t.cancel, t.waitDone
	t.mu.Unlock()
	if lp == nil {
		return nil
	}
	cancel()
	if err := lp.Stop(ctx); err != nil {
		return fmt.Errorf("telemetry/complete: %w", err)
	}
	select {
	case <-waitDone:
		return nil
	default:
	}
	select {
	case <-waitDone:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("telemetry/complete: stop: %w", ctx.Err())
	}
}

// waitChanges wakes the loop for a change sweep whenever agent's change
// sequence rises past seen, until ctx ends.
func (c *Completer) waitChanges(ctx context.Context, seen uint64) {
	defer close(c.trig.waitDone)
	for {
		s, err := c.cfg.Runs.WaitChange(ctx, seen)
		if err != nil {
			if ctx.Err() == nil {
				log.FromContext(ctx).Error("telemetry completion stopped waiting for agent's changes", "error", errorClass(err))
			}
			return
		}
		seen = s
		c.trig.changed.Store(true)
		c.trig.loop.Wake()
	}
}

// runSweep is the loop's run: the startup sweep first, then a change sweep
// when agent's sequence rose since the last sweep and a timer sweep otherwise.
func (c *Completer) runSweep(ctx context.Context) error {
	t := &c.trig
	kind := sweepTimer
	if t.changed.Swap(false) {
		kind = sweepChange
	}
	if !t.swept {
		t.swept = true
		kind = sweepStartup
	}
	c.sweep(ctx, kind)
	if t.onSweep != nil {
		t.onSweep(ctx, kind)
	}
	return nil
}
