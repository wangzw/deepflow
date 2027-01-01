package line

import (
	"context"
	"slices"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

const throttleWindow = time.Second

// throttle measures a line's transactions and makes the line yield the
// write lock under a backlog (design-flow "处理一条输入"). Only the line's
// own runs use it.
type throttle struct {
	clock clock.Clock
	// holds are the recent transactions' spans, oldest first.
	holds []span
	// total is the length of every hold so far.
	total time.Duration
}

type span struct{ start, end time.Time }

// wait waits held, the last input's hold, when the last second's holds add up to more than
// half of it, or until ctx ends, returning ctx's error.
func (t *throttle) wait(ctx context.Context, held time.Duration) error {
	from := t.clock.Now().Add(-throttleWindow)
	t.holds = slices.DeleteFunc(t.holds, func(h span) bool { return !h.end.After(from) })
	var sum time.Duration
	for _, h := range t.holds {
		sum += h.end.Sub(h.start) - max(from.Sub(h.start), 0)
	}
	if held <= 0 || 2*sum <= throttleWindow {
		return nil
	}
	timer := t.clock.NewTimer(held)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C():
		return nil
	}
}

// timedStore is a store whose transactions add their spans to a throttle.
type timedStore struct {
	store.Repository
	throttle *throttle
}

// Transact adds the span of the store's transaction, on the throttle's clock, to the throttle.
func (s timedStore) Transact(ctx context.Context, fn func(ctx context.Context, tx *gorm.DB) error) error {
	start := s.throttle.clock.Now()
	defer func() {
		end := s.throttle.clock.Now()
		s.throttle.holds = append(s.throttle.holds, span{start: start, end: end})
		s.throttle.total += end.Sub(start)
	}()
	return s.Repository.Transact(ctx, fn)
}
