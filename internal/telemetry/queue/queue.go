package queue

import (
	"sync"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/telemetry"
)

type dropKey struct {
	tenant tenant.ID
	run    ids.RunID
	day    time.Time
	reason telemetry.DropReason
}

// Queue is a bounded queue of batches, counted in events. It starts no
// goroutine and is safe for concurrent use.
type Queue struct {
	capacity int
	now      func() time.Time
	ready    chan struct{}

	mu      sync.Mutex
	batches []Batch
	events  int
	drops   map[dropKey]int64
	order   []dropKey
}

// New returns a queue holding at most capacity events. now gives the time
// that dates a drop. New panics when capacity is not positive or now is nil.
func New(capacity int, now func() time.Time) *Queue {
	if capacity <= 0 {
		panic("telemetry/queue: capacity must be positive")
	}
	if now == nil {
		panic("telemetry/queue: now is required")
	}
	return &Queue{
		capacity: capacity,
		now:      now,
		ready:    make(chan struct{}, 1),
		drops:    make(map[dropKey]int64),
	}
}

// Offer adds b without blocking and without splitting it. It refuses a batch
// that would exceed the capacity, and records a queue_full drop for it.
func (q *Queue) Offer(b Batch) bool {
	n := b.Len()
	q.mu.Lock()
	if q.events+n > q.capacity {
		q.mu.Unlock()
		q.RecordDrop(Drop{
			Tenant: b.Tenant,
			Run:    b.Run,
			Day:    q.now(),
			Reason: telemetry.DropQueueFull,
			Count:  int64(n),
		})
		return false
	}
	q.batches = append(q.batches, b)
	q.events += n
	q.mu.Unlock()
	select {
	case q.ready <- struct{}{}:
	default:
	}
	return true
}

// Take removes and returns the oldest batches whose events total at most
// maxEvents, and at least one batch when any waits.
func (q *Queue) Take(maxEvents int) []Batch {
	q.mu.Lock()
	defer q.mu.Unlock()
	total, n := 0, 0
	for n < len(q.batches) {
		l := q.batches[n].Len()
		if n > 0 && total+l > maxEvents {
			break
		}
		total += l
		n++
	}
	if n == 0 {
		return nil
	}
	out := make([]Batch, n)
	copy(out, q.batches[:n])
	rest := make([]Batch, len(q.batches)-n)
	copy(rest, q.batches[n:])
	q.batches = rest
	q.events -= total
	return out
}

// Ready is signalled after every accepted offer. Its capacity is one, so
// signals of several offers may merge.
func (q *Queue) Ready() <-chan struct{} { return q.ready }

// Len returns the number of events waiting.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.events
}

// RecordDrop adds d to the aggregate of its tenant, run, UTC day and reason.
func (q *Queue) RecordDrop(d Drop) {
	k := dropKey{
		tenant: d.Tenant,
		run:    d.Run,
		day:    d.Day.UTC().Truncate(24 * time.Hour),
		reason: d.Reason,
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.drops[k]; !ok {
		q.order = append(q.order, k)
	}
	q.drops[k] += d.Count
}

// TakeDrops returns the aggregated drops, in the order each key first
// appeared, and clears them.
func (q *Queue) TakeDrops() []Drop {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.order) == 0 {
		return nil
	}
	out := make([]Drop, 0, len(q.order))
	for _, k := range q.order {
		out = append(out, Drop{Tenant: k.tenant, Run: k.run, Day: k.day, Reason: k.reason, Count: q.drops[k]})
	}
	q.drops = make(map[dropKey]int64)
	q.order = nil
	return out
}
