package observe

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/loop"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	defaultInterval = time.Minute
	tightFactor     = 5
	resumeGrace     = 10 * time.Second
	minBackoff      = time.Second
	maxBackoff      = time.Minute
)

// projectLoop observes one project of one tenant.
type projectLoop struct {
	project ids.ProjectID
	rounds  rounds
	gate    forge.Gate
	clock   clock.Clock
	loop    *loop.Loop

	// mu is held while the next round is armed, from the read of the
	// interval to the timer, so that an arming cannot use an interval read
	// before a concurrent one.
	mu      sync.Mutex
	running bool
	stopped bool
	last    outcome
	timer   clock.Timer
}

func (p *projectLoop) run(ctx context.Context) error {
	p.mu.Lock()
	p.running = true
	p.stopTimerLocked()
	p.mu.Unlock()

	out, err := p.rounds.run(ctx, p.project)

	p.mu.Lock()
	defer p.mu.Unlock()
	p.running = false
	if err != nil {
		return err
	}
	p.last = out
	return p.armLocked(ctx)
}

func (p *projectLoop) reschedule(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.running {
		return nil
	}
	return p.armLocked(ctx)
}

func (p *projectLoop) stop(ctx context.Context) error {
	p.mu.Lock()
	p.stopped = true
	p.stopTimerLocked()
	p.mu.Unlock()
	return p.loop.Stop(ctx)
}

func (p *projectLoop) armLocked(ctx context.Context) error {
	if p.stopped || p.last.round.Started.IsZero() {
		return nil
	}
	interval, err := p.rounds.store.Interval(ctx, p.project)
	if err != nil {
		return fmt.Errorf("interval of %s: %w", p.project, err)
	}
	var gate forge.GateState
	if p.last.forgeURL != "" {
		gate = p.gate.State(p.last.forgeURL)
	}
	p.stopTimerLocked()
	wait := nextDue(p.last.round, interval, gate).Sub(p.clock.Now())
	if wait <= 0 {
		p.loop.Wake()
		return nil
	}
	p.timer = p.clock.AfterFunc(wait, p.loop.Wake)
	return nil
}

func (p *projectLoop) stopTimerLocked() {
	if p.timer != nil {
		p.timer.Stop()
		p.timer = nil
	}
}

func nextDue(last external.Round, interval time.Duration, gate forge.GateState) time.Time {
	if interval <= 0 {
		interval = defaultInterval
	}
	if gate.Mode == forge.GateTight {
		interval *= tightFactor
	}
	due := last.Started.Add(interval)
	if end := pauseEnd(last, gate); !end.IsZero() && !due.Before(end) && due.Before(end.Add(resumeGrace)) {
		due = end.Add(resumeGrace)
	}
	return due
}

func pauseEnd(last external.Round, gate forge.GateState) time.Time {
	var end time.Time
	if gate.Mode == forge.GatePaused {
		end = gate.ResumeAt
	}
	if last.Failure != nil && last.Failure.ResumeAt.After(end) {
		end = last.Failure.ResumeAt
	}
	return end
}
