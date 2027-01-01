package line

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/loop"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var errPanicked = errors.New("train line: work panicked")

// work is one piece of work given to a line. It returns the project's poll
// interval, or a non-positive one when it did not learn it.
type work func(ctx context.Context) (time.Duration, error)

// job is a queued piece of work, or a timed processing when run is nil.
// started and dropped are guarded by the line's mutex; result receives
// exactly one value for a piece of work.
type job struct {
	ctx     context.Context
	run     work
	result  chan error
	started bool
	dropped bool
}

// projectLine is the processing line of one project: a loop that runs the
// queued jobs one at a time and a timer that queues a timed processing.
type projectLine struct {
	project ids.ProjectID
	clock   clock.Clock
	timed   func(ctx context.Context, project ids.ProjectID) (time.Duration, error)
	loop    *loop.Loop

	mu      sync.Mutex
	jobs    []*job
	asked   bool
	timer   clock.Timer
	stopped bool
}

func newProjectLine(ctx context.Context, k lineKey, o options) *projectLine {
	p := &projectLine{project: k.project, clock: o.clock, timed: o.timed}
	p.loop = loop.New(p.run, loop.Options{
		Name:       fmt.Sprintf("train-line %s/%s", k.tenant, k.project),
		MinBackoff: minBackoff,
		MaxBackoff: maxBackoff,
		Clock:      o.clock,
	})
	p.loop.Start(ctx)
	return p
}

func (p *projectLine) add(j *job) error {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return ErrStopped
	}
	p.jobs = append(p.jobs, j)
	p.mu.Unlock()
	p.loop.Wake()
	return nil
}

// ask queues a timed processing unless one is queued and not started.
func (p *projectLine) ask() {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		return
	}
	p.queueTimedLocked()
	p.mu.Unlock()
	p.loop.Wake()
}

func (p *projectLine) queueTimedLocked() {
	if !p.asked {
		p.asked = true
		p.jobs = append(p.jobs, &job{})
	}
}

func (p *projectLine) wait(j *job) error {
	select {
	case err := <-j.result:
		return err
	case <-j.ctx.Done():
	}
	p.mu.Lock()
	if !j.started && !j.dropped {
		j.dropped = true
		p.mu.Unlock()
		return j.ctx.Err()
	}
	p.mu.Unlock()
	return <-j.result
}

// run runs the jobs queued when it starts; jobs queued meanwhile woke the
// loop and run next. It returns the error of a failed timed processing,
// whose retry it has queued for the loop's back-off to run. The loop logs
// that error, so it holds the class of the failure, not its text.
func (p *projectLine) run(ctx context.Context) error {
	p.mu.Lock()
	n := len(p.jobs)
	p.mu.Unlock()
	var failed error
	for ; n > 0; n-- {
		j := p.take()
		if j == nil {
			break
		}
		if j.run != nil {
			p.runWork(j)
			continue
		}
		poll, err := p.timed(ctx, p.project)
		if err != nil {
			failed = fmt.Errorf("train line: timed processing failed: %s", errorClass(err))
			p.mu.Lock()
			p.queueTimedLocked()
			p.mu.Unlock()
			continue
		}
		p.arm(poll)
	}
	return failed
}

// take removes and returns the next job to run, answering the pieces of
// work whose context has ended on the way, or nil once the queue is empty
// or the line is stopped.
func (p *projectLine) take() *job {
	p.mu.Lock()
	defer p.mu.Unlock()
	for !p.stopped && len(p.jobs) > 0 {
		j := p.jobs[0]
		p.jobs[0] = nil
		p.jobs = p.jobs[1:]
		switch {
		case j.run == nil:
			p.asked = false
			return j
		case j.dropped:
		case j.ctx.Err() != nil:
			j.dropped = true
			j.result <- j.ctx.Err()
		default:
			j.started = true
			return j
		}
	}
	return nil
}

// runWork runs a piece of work in its caller's context; a panic still
// answers the caller before the loop recovers it.
func (p *projectLine) runWork(j *job) {
	err := errPanicked
	defer func() { j.result <- err }()
	var poll time.Duration
	poll, err = j.run(j.ctx)
	if err == nil {
		p.arm(poll)
	}
}

// arm queues a timed processing once poll has passed, replacing the timer
// armed before; a non-positive poll leaves the timer as it is.
func (p *projectLine) arm(poll time.Duration) {
	if poll <= 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	if p.timer != nil {
		p.timer.Stop()
	}
	p.timer = p.clock.AfterFunc(poll, p.ask)
}

// halt refuses work from now on, answers the queued pieces of work with
// ErrStopped and stops the timer; the loop is stopped separately.
func (p *projectLine) halt() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.stopped = true
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
	for _, j := range p.jobs {
		if j.run != nil && !j.dropped {
			j.dropped = true
			j.result <- ErrStopped
		}
	}
	p.jobs = nil
}
