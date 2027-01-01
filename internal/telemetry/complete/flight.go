package complete

import (
	"context"
	"sync"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// flightKey identifies the completion of one run.
type flightKey struct {
	tenant tenant.ID
	run    ids.RunID
}

// flight is a completion in progress; err is set before done is closed.
type flight struct {
	done chan struct{}
	err  error
}

// flights lets one call at a time run the completion of a run.
type flights struct {
	mu sync.Mutex
	m  map[flightKey]*flight
	// onWait, when set, is called as a call starts waiting for another's flight.
	onWait func(flightKey)
}

// do runs fn for key, or, while another call runs it, waits for that call and
// returns its result. A waiter whose ctx ends returns ctx.Err() and leaves the
// running call alone.
func (f *flights) do(ctx context.Context, key flightKey, fn func() error) error {
	f.mu.Lock()
	if fl, ok := f.m[key]; ok {
		f.mu.Unlock()
		if f.onWait != nil {
			f.onWait(key)
		}
		select {
		case <-fl.done:
			return fl.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	fl := &flight{done: make(chan struct{})}
	f.m[key] = fl
	f.mu.Unlock()
	defer func() {
		f.mu.Lock()
		delete(f.m, key)
		f.mu.Unlock()
		close(fl.done)
	}()
	fl.err = fn()
	return fl.err
}
