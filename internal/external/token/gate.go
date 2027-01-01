package token

import (
	"context"
	"crypto/sha256"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const (
	tightPercent    = 20
	pauseFirst      = time.Minute
	pauseMax        = time.Hour
	pauseProbeAfter = 65 * time.Minute
	sameTokenWait   = 10 * time.Minute
	probeHold       = 30 * time.Second
)

// digest identifies a token without holding its value.
type digest [sha256.Size]byte

func digestOf(token string) digest { return sha256.Sum256([]byte(token)) }

// gate implements forge.Gate with one state per forge URL in memory. It is safe
// for concurrent use.
type gate struct {
	clock  clock.Clock
	held   func(forgeURL string) (digest, bool)
	notify func()

	mu     sync.Mutex
	forges map[string]*gateState
}

// gateState is one forge's state. While a probe is outstanding the next report
// is taken as its reply; any other report during a pause or while the token is
// invalid answers a request admitted earlier and changes neither the pause nor
// the token part.
type gateState struct {
	tight bool

	pausedUntil time.Time
	pauseStart  time.Time
	backoff     time.Duration

	invalid       bool
	failure       external.TokenFailure
	changedAt     time.Time
	rejected      digest
	rejectedKnown bool
	rejectedAt    time.Time
	updated       bool
	updatedDigest digest

	probeUntil time.Time
}

// newGate returns a gate. held returns the digest of the token the source holds
// for a forge, false when it holds none; it is called with the gate's lock held
// and must not call the gate. notify, which may be nil, is called without the
// lock after each change of a forge's token part and must not block.
func newGate(c clock.Clock, held func(forgeURL string) (digest, bool), notify func()) *gate {
	return &gate{clock: c, held: held, notify: notify, forges: map[string]*gateState{}}
}

// Admit implements forge.Gate; it never blocks.
func (g *gate) Admit(_ context.Context, forgeURL string) error {
	now := g.clock.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.forges[forgeURL]
	if s == nil {
		return nil
	}
	probe, err := g.admission(forgeURL, s, now)
	if err == nil && probe {
		s.probeUntil = now.Add(probeHold)
	}
	return err
}

// check returns what Admit would return for the forge now, without taking the
// probe slot.
func (g *gate) check(forgeURL string) error {
	now := g.clock.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.forges[forgeURL]
	if s == nil {
		return nil
	}
	_, err := g.admission(forgeURL, s, now)
	return err
}

func (g *gate) admission(forgeURL string, s *gateState, now time.Time) (probe bool, err error) {
	if s.invalid {
		if !g.tokenProbeAllowed(forgeURL, s, now) {
			return false, &external.TokenError{Failure: s.failure}
		}
		probe = true
	}
	if now.Before(s.pausedUntil) {
		if !s.pauseProbeAllowed(now) {
			return false, &external.RateLimitError{ResumeAt: s.pausedUntil}
		}
		probe = true
	}
	return probe, nil
}

func (g *gate) tokenProbeAllowed(forgeURL string, s *gateState, now time.Time) bool {
	if !s.updated || s.probing(now) {
		return false
	}
	if d, ok := g.held(forgeURL); !ok || d != s.updatedDigest {
		return false
	}
	return !s.rejectedKnown || s.updatedDigest != s.rejected || now.Sub(s.rejectedAt) >= sameTokenWait
}

func (s *gateState) pauseProbeAllowed(now time.Time) bool {
	probeAt := s.pauseStart.Add(pauseProbeAfter)
	return !s.probing(now) && s.pausedUntil.After(probeAt) && !now.Before(probeAt)
}

func (s *gateState) probing(now time.Time) bool { return now.Before(s.probeUntil) }

// Report implements forge.Gate.
func (g *gate) Report(forgeURL string, r forge.Reply) {
	now := g.clock.Now()
	g.mu.Lock()
	s := g.state(forgeURL)
	probe := s.probing(now)
	s.probeUntil = time.Time{}
	if r.Quota != nil {
		s.tight = r.Quota.Remaining*100 < r.Quota.Limit*tightPercent
	}
	s.reportPause(r, now, probe)
	changed := false
	switch {
	case r.TokenRejected:
		d, ok := g.held(forgeURL)
		changed = s.invalidate(external.TokenRejected, d, ok, now)
	case s.invalid && probe && !r.Limited:
		s.invalid, s.failure, s.changedAt = false, "", now
		changed = true
	}
	g.mu.Unlock()
	if changed {
		g.changed()
	}
}

// reportPause applies a reply to the pause; a resume time only extends the
// pause and leaves the back-off alone.
func (s *gateState) reportPause(r forge.Reply, now time.Time, probe bool) {
	fresh := probe || !now.Before(s.pausedUntil)
	switch {
	case r.Limited && !r.ResumeAt.IsZero():
		if fresh {
			s.pauseStart = now
		}
		if r.ResumeAt.After(s.pausedUntil) {
			s.pausedUntil = r.ResumeAt
		}
	case r.Limited && fresh:
		s.backoff = min(max(2*s.backoff, pauseFirst), pauseMax)
		s.pauseStart = now
		s.pausedUntil = now.Add(s.backoff)
	case !r.Limited && fresh:
		s.pausedUntil, s.backoff = time.Time{}, 0
	}
}

// State implements forge.Gate.
func (g *gate) State(forgeURL string) forge.GateState {
	now := g.clock.Now()
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.forges[forgeURL]
	switch {
	case s == nil:
		return forge.GateState{Mode: forge.GateAvailable}
	case s.invalid:
		return forge.GateState{Mode: forge.GateTokenInvalid}
	case now.Before(s.pausedUntil):
		return forge.GateState{Mode: forge.GatePaused, ResumeAt: s.pausedUntil}
	case s.tight:
		return forge.GateState{Mode: forge.GateTight}
	default:
		return forge.GateState{Mode: forge.GateAvailable}
	}
}

// markInvalid makes the forge token-invalid with failure f and no known digest
// of the rejected token.
func (g *gate) markInvalid(forgeURL string, f external.TokenFailure) {
	now := g.clock.Now()
	g.mu.Lock()
	changed := g.state(forgeURL).invalidate(f, digest{}, false, now)
	g.mu.Unlock()
	if changed {
		g.changed()
	}
}

// credentialUpdated records that the forge's credential holds the token whose
// digest is d. A token-invalid forge admits a probe only while the source holds
// that token; becoming token-invalid forgets it.
func (g *gate) credentialUpdated(forgeURL string, d digest) {
	g.mu.Lock()
	defer g.mu.Unlock()
	s := g.state(forgeURL)
	s.updated, s.updatedDigest = true, d
}

// tokenState returns the forge's token part: whether it is invalid, the failure
// and when either last changed; zero values when the gate has no state for it.
func (g *gate) tokenState(forgeURL string) (invalid bool, failure external.TokenFailure, at time.Time) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if s := g.forges[forgeURL]; s != nil {
		return s.invalid, s.failure, s.changedAt
	}
	return false, "", time.Time{}
}

func (g *gate) state(forgeURL string) *gateState {
	s := g.forges[forgeURL]
	if s == nil {
		s = &gateState{}
		g.forges[forgeURL] = s
	}
	return s
}

func (s *gateState) invalidate(f external.TokenFailure, d digest, known bool, now time.Time) bool {
	changed := !s.invalid || s.failure != f
	if changed {
		s.changedAt = now
	}
	s.invalid, s.failure = true, f
	s.rejected, s.rejectedKnown, s.rejectedAt = d, known, now
	s.updated = false
	s.probeUntil = time.Time{}
	return changed
}

func (g *gate) changed() {
	if g.notify != nil {
		g.notify()
	}
}
