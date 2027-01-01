package line_test

import (
	"context"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/clock/clocktest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/flow/core"
)

// timerClock is a manual clock that reports each timer it arms.
type timerClock struct {
	*clocktest.Manual
	armed chan time.Duration
}

func (c timerClock) NewTimer(d time.Duration) clock.Timer {
	tm := c.Manual.NewTimer(d)
	c.armed <- d
	return tm
}

func (c timerClock) wait(t *testing.T) time.Duration {
	t.Helper()
	select {
	case d := <-c.armed:
		return d
	case <-time.After(hung):
		t.Fatal("the line armed no timer")
		return 0
	}
}

// TestThrottleYieldsWriteLock checks that after an input whose transaction
// held the write lock more than half of the last second the line waits as
// long as that hold before the next input, that after an input that held it
// the line does not wait when the parts of the holds inside the last second
// add up to half or less, and that Stop ends a wait.
func TestThrottleYieldsWriteLock(t *testing.T) {
	r := newLinesRig(t)
	clk := timerClock{Manual: r.clock, armed: make(chan time.Duration, 10)}
	r.clk = clk
	r.addPolicy(t, project)
	r.addInputs(t, pauseControl(1), pauseControl(2), pauseControl(3))
	// Input 1 holds 0 to 600 ms and the line waits until 1200 ms. Input 2
	// holds 1200 to 1500 ms: the second from 500 ms holds 100 ms of input 1's
	// and 300 ms of input 2's. Input 3 holds 1500 to 2100 ms: the second from
	// 1100 ms holds 300 ms of input 2's and 600 ms of input 3's.
	const hold, short = 600 * time.Millisecond, 300 * time.Millisecond
	holds := map[string]time.Duration{pauseControl(1).Identity: hold, pauseControl(2).Identity: short, pauseControl(3).Identity: hold}
	r.router.Func = func(_ context.Context, _ *gorm.DB, in core.Input) ([]core.Route, error) {
		r.clock.Advance(holds[in.Identity])
		return nil, nil
	}
	l := r.start(t)
	r.await(t, "input 1", func() bool { return r.own(t, project) == 1 })
	if d := clk.wait(t); d != hold {
		t.Fatalf("the line waits %v after input 1, want %v", d, hold)
	}
	if p := r.own(t, project); p != 1 {
		t.Fatalf("own position %d during the wait, want 1", p)
	}
	r.clock.Advance(hold)
	r.await(t, "inputs 2 and 3 without a wait between them", func() bool { return r.own(t, project) == 3 })
	if d := clk.wait(t); d != hold {
		t.Fatalf("the line waits %v after input 3, want %v", d, hold)
	}
	ctx, cancel := context.WithTimeout(context.Background(), hung)
	defer cancel()
	if err := l.Stop(ctx); err != nil {
		t.Errorf("Stop during the wait: %v", err)
	}
}
