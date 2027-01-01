package token

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

const gateForge = "https://forge.test"

// heldTokens scripts the token the source holds per forge.
type heldTokens struct {
	mu     sync.Mutex
	tokens map[string]string
}

func (h *heldTokens) set(forgeURL, token string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.tokens[forgeURL] = token
}

func (h *heldTokens) digest(forgeURL string) (digest, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	t, ok := h.tokens[forgeURL]
	if !ok {
		return digest{}, false
	}
	return digestOf(t), true
}

type gateRig struct {
	g        *gate
	clock    *clocktest.Manual
	held     *heldTokens
	notified atomic.Int32
}

func newGateRig() *gateRig {
	r := &gateRig{
		clock: clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)),
		held:  &heldTokens{tokens: map[string]string{}},
	}
	r.g = newGate(r.clock, r.held.digest, func() { r.notified.Add(1) })
	return r
}

// updated makes the source hold token and records it as the credential's.
func (r *gateRig) updated(forgeURL, token string) {
	r.held.set(forgeURL, token)
	r.g.credentialUpdated(forgeURL, digestOf(token))
}

func (r *gateRig) admit(forgeURL string) error {
	return r.g.Admit(context.Background(), forgeURL)
}

func wantMode(t *testing.T, g *gate, forgeURL string, want forge.GateMode) {
	t.Helper()
	if got := g.State(forgeURL).Mode; got != want {
		t.Fatalf("mode = %s, want %s", got, want)
	}
}

func wantAdmitted(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("admit: %v, want nil", err)
	}
}

func wantTokenError(t *testing.T, err error, f external.TokenFailure) {
	t.Helper()
	var te *external.TokenError
	if !errors.Is(err, external.ErrTokenInvalid) || !errors.As(err, &te) || te.Failure != f {
		t.Fatalf("admit: %v, want a token error with failure %s", err, f)
	}
}

func wantRateLimit(t *testing.T, err error, resumeAt time.Time) {
	t.Helper()
	var re *external.RateLimitError
	if !errors.Is(err, external.ErrRateLimited) || !errors.As(err, &re) || !re.ResumeAt.Equal(resumeAt) {
		t.Fatalf("admit: %v, want a rate limit until %s", err, resumeAt)
	}
}

// TestGateTight checks that a quota below 20% of the limit makes the forge
// tight, 20% or more available, and a reply without quota keeps the mode.
func TestGateTight(t *testing.T) {
	r := newGateRig()
	r.g.Report(gateForge, forge.Reply{Quota: &forge.Quota{Remaining: 19, Limit: 100}})
	wantMode(t, r.g, gateForge, forge.GateTight)
	wantAdmitted(t, r.admit(gateForge))
	r.g.Report(gateForge, forge.Reply{})
	wantMode(t, r.g, gateForge, forge.GateTight)
	r.g.Report(gateForge, forge.Reply{Quota: &forge.Quota{Remaining: 20, Limit: 100}})
	wantMode(t, r.g, gateForge, forge.GateAvailable)
	r.g.Report(gateForge, forge.Reply{})
	wantMode(t, r.g, gateForge, forge.GateAvailable)
}

// TestGatePauseUntilResumeAt checks that a limited reply with a resume time
// pauses the forge until then, and that replies to requests sent earlier do not
// end the pause.
func TestGatePauseUntilResumeAt(t *testing.T) {
	r := newGateRig()
	resume := r.clock.Now().Add(10 * time.Minute)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: resume})
	if got := r.g.State(gateForge); got.Mode != forge.GatePaused || !got.ResumeAt.Equal(resume) {
		t.Fatalf("state = %+v, want paused until %s", got, resume)
	}
	wantRateLimit(t, r.admit(gateForge), resume)

	r.g.Report(gateForge, forge.Reply{})
	wantRateLimit(t, r.admit(gateForge), resume)
	later := resume.Add(5 * time.Minute)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: later})
	wantRateLimit(t, r.admit(gateForge), later)

	r.clock.Advance(15*time.Minute - time.Second)
	wantRateLimit(t, r.admit(gateForge), later)
	r.clock.Advance(time.Second)
	wantAdmitted(t, r.admit(gateForge))
	wantMode(t, r.g, gateForge, forge.GateAvailable)
}

// TestGateResumeAtOnlyExtends checks that a limited reply whose resume time is
// earlier than the current pause does not shorten it.
func TestGateResumeAtOnlyExtends(t *testing.T) {
	r := newGateRig()
	resume := r.clock.Now().Add(10 * time.Minute)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: resume})
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: r.clock.Now().Add(5 * time.Minute)})
	wantRateLimit(t, r.admit(gateForge), resume)

	backoff := "https://backoff.test"
	r.g.Report(backoff, forge.Reply{Limited: true})
	r.g.Report(backoff, forge.Reply{Limited: true, ResumeAt: r.clock.Now().Add(30 * time.Second)})
	wantRateLimit(t, r.admit(backoff), r.clock.Now().Add(pauseFirst))
}

// TestGateResumeAtKeepsBackoff checks that a limited reply with a resume time
// neither doubles nor resets the back-off of limited replies without one.
func TestGateResumeAtKeepsBackoff(t *testing.T) {
	r := newGateRig()
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: r.clock.Now().Add(time.Minute)})
	r.clock.Advance(time.Minute)
	r.g.Report(gateForge, forge.Reply{Limited: true})
	wantRateLimit(t, r.admit(gateForge), r.clock.Now().Add(pauseFirst))

	r.clock.Advance(pauseFirst)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: r.clock.Now().Add(time.Minute)})
	r.clock.Advance(time.Minute)
	r.g.Report(gateForge, forge.Reply{Limited: true})
	wantRateLimit(t, r.admit(gateForge), r.clock.Now().Add(2*pauseFirst))
}

// TestGatePauseBackoff checks that limited replies without a resume time pause
// for 1 minute doubling to at most 1 hour, that replies to requests sent before
// the pause do not double it, and that a normal reply resets it.
func TestGatePauseBackoff(t *testing.T) {
	r := newGateRig()
	for _, want := range []time.Duration{1, 2, 4, 8, 16, 32, 60, 60} {
		want *= time.Minute
		r.g.Report(gateForge, forge.Reply{Limited: true})
		r.g.Report(gateForge, forge.Reply{Limited: true})
		resume := r.clock.Now().Add(want)
		wantRateLimit(t, r.admit(gateForge), resume)
		r.clock.Advance(want - time.Second)
		wantRateLimit(t, r.admit(gateForge), resume)
		r.clock.Advance(time.Second)
		wantAdmitted(t, r.admit(gateForge))
	}
	r.g.Report(gateForge, forge.Reply{})
	r.g.Report(gateForge, forge.Reply{Limited: true})
	wantRateLimit(t, r.admit(gateForge), r.clock.Now().Add(time.Minute))
}

// TestGateProbeAfter65Minutes checks that a pause lasting beyond 65 minutes
// admits one probe at 65 minutes, that a limited reply to it starts a new pause
// and that a normal reply to it ends the pause.
func TestGateProbeAfter65Minutes(t *testing.T) {
	r := newGateRig()
	resume := r.clock.Now().Add(3 * time.Hour)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: resume})
	r.clock.Advance(pauseProbeAfter - time.Second)
	wantRateLimit(t, r.admit(gateForge), resume)
	r.clock.Advance(time.Second)
	wantAdmitted(t, r.admit(gateForge))
	wantRateLimit(t, r.admit(gateForge), resume)

	again := r.clock.Now().Add(3 * time.Hour)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: again})
	r.clock.Advance(pauseProbeAfter - time.Second)
	wantRateLimit(t, r.admit(gateForge), again)
	r.clock.Advance(time.Second)
	wantAdmitted(t, r.admit(gateForge))

	r.g.Report(gateForge, forge.Reply{})
	wantMode(t, r.g, gateForge, forge.GateAvailable)
	wantAdmitted(t, r.admit(gateForge))
	wantAdmitted(t, r.admit(gateForge))
}

// TestGateTokenInvalidProbeRules checks when a token-invalid forge admits a
// probe: only after a credential update with the token the source holds, at
// once for a different or unknown digest, after 10 minutes for the same one,
// and one probe at a time.
func TestGateTokenInvalidProbeRules(t *testing.T) {
	r := newGateRig()

	same := "https://same.test"
	r.held.set(same, "token-a")
	r.g.Report(same, forge.Reply{TokenRejected: true})
	wantTokenError(t, r.admit(same), external.TokenRejected)
	r.updated(same, "token-a")
	wantTokenError(t, r.g.check(same), external.TokenRejected)
	r.clock.Advance(sameTokenWait - time.Second)
	wantTokenError(t, r.admit(same), external.TokenRejected)
	r.clock.Advance(time.Second)
	wantAdmitted(t, r.g.check(same))
	wantAdmitted(t, r.admit(same))
	wantTokenError(t, r.admit(same), external.TokenRejected)
	wantTokenError(t, r.g.check(same), external.TokenRejected)

	different := "https://different.test"
	r.held.set(different, "token-a")
	r.g.Report(different, forge.Reply{TokenRejected: true})
	r.updated(different, "token-b")
	wantAdmitted(t, r.admit(different))

	unknown := "https://unknown.test"
	r.g.markInvalid(unknown, external.TokenUnobtainable)
	wantTokenError(t, r.admit(unknown), external.TokenUnobtainable)
	r.updated(unknown, "token-a")
	wantAdmitted(t, r.admit(unknown))

	noneHeld := "https://none-held.test"
	r.g.Report(noneHeld, forge.Reply{TokenRejected: true})
	r.updated(noneHeld, "token-a")
	wantAdmitted(t, r.admit(noneHeld))

	stale := "https://stale.test"
	r.held.set(stale, "token-a")
	r.g.Report(stale, forge.Reply{TokenRejected: true})
	r.updated(stale, "token-b")
	r.held.set(stale, "token-c")
	wantTokenError(t, r.admit(stale), external.TokenRejected)
}

// TestGateProbeSlotFreed checks that a probe without a reported reply frees
// its slot after 30 seconds, for a token probe and for a pause probe.
func TestGateProbeSlotFreed(t *testing.T) {
	r := newGateRig()
	r.held.set(gateForge, "token-a")
	r.g.Report(gateForge, forge.Reply{TokenRejected: true})
	r.updated(gateForge, "token-b")
	wantAdmitted(t, r.admit(gateForge))
	r.clock.Advance(probeHold - time.Second)
	wantTokenError(t, r.admit(gateForge), external.TokenRejected)
	r.clock.Advance(time.Second)
	wantAdmitted(t, r.admit(gateForge))

	paused := "https://paused.test"
	resume := r.clock.Now().Add(3 * time.Hour)
	r.g.Report(paused, forge.Reply{Limited: true, ResumeAt: resume})
	r.clock.Advance(pauseProbeAfter)
	wantAdmitted(t, r.admit(paused))
	r.clock.Advance(probeHold - time.Second)
	wantRateLimit(t, r.admit(paused), resume)
	r.clock.Advance(time.Second)
	wantAdmitted(t, r.admit(paused))
}

// TestGateRecovery checks that only an accepted probe admitted while the token
// is invalid returns the forge to valid, and that entering and leaving
// token-invalid each notify once.
func TestGateRecovery(t *testing.T) {
	r := newGateRig()
	r.held.set(gateForge, "token-a")
	r.g.Report(gateForge, forge.Reply{TokenRejected: true})
	r.g.Report(gateForge, forge.Reply{TokenRejected: true})
	if n := r.notified.Load(); n != 1 {
		t.Fatalf("notifications after rejection = %d, want 1", n)
	}
	rejectedAt := r.clock.Now()
	if invalid, f, at := r.g.tokenState(gateForge); !invalid || f != external.TokenRejected || !at.Equal(rejectedAt) {
		t.Fatalf("token state = %v %s %s, want invalid rejected at %s", invalid, f, at, rejectedAt)
	}

	r.g.Report(gateForge, forge.Reply{})
	wantMode(t, r.g, gateForge, forge.GateTokenInvalid)
	r.updated(gateForge, "token-b")
	wantAdmitted(t, r.admit(gateForge))
	r.g.Report(gateForge, forge.Reply{Limited: true})
	wantMode(t, r.g, gateForge, forge.GateTokenInvalid)

	r.clock.Advance(time.Minute)
	wantAdmitted(t, r.admit(gateForge))
	r.g.Report(gateForge, forge.Reply{})
	r.g.Report(gateForge, forge.Reply{})
	wantMode(t, r.g, gateForge, forge.GateAvailable)
	if n := r.notified.Load(); n != 2 {
		t.Fatalf("notifications after recovery = %d, want 2", n)
	}
	if invalid, f, at := r.g.tokenState(gateForge); invalid || f != "" || !at.Equal(r.clock.Now()) {
		t.Fatalf("token state = %v %s %s, want valid at %s", invalid, f, at, r.clock.Now())
	}

	earlier := "https://earlier.test"
	r.g.Report(earlier, forge.Reply{Limited: true, ResumeAt: r.clock.Now().Add(3 * time.Hour)})
	r.clock.Advance(pauseProbeAfter)
	wantAdmitted(t, r.admit(earlier))
	r.g.markInvalid(earlier, external.TokenUnobtainable)
	r.g.Report(earlier, forge.Reply{})
	wantMode(t, r.g, earlier, forge.GateTokenInvalid)
}

// TestGateStatePrecedence checks that State reports token-invalid over paused
// over tight over available, that a pause holds back a token probe, and that
// forges the gate never heard of are available without creating state.
func TestGateStatePrecedence(t *testing.T) {
	r := newGateRig()
	wantMode(t, r.g, gateForge, forge.GateAvailable)
	wantAdmitted(t, r.admit(gateForge))
	if invalid, _, _ := r.g.tokenState(gateForge); invalid || len(r.g.forges) != 0 {
		t.Fatalf("state created for an unknown forge: %d forges", len(r.g.forges))
	}

	r.g.Report(gateForge, forge.Reply{Quota: &forge.Quota{Remaining: 10, Limit: 100}})
	wantMode(t, r.g, gateForge, forge.GateTight)
	resume := r.clock.Now().Add(5 * time.Minute)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: resume})
	wantMode(t, r.g, gateForge, forge.GatePaused)
	r.g.markInvalid(gateForge, external.TokenUnobtainable)
	wantMode(t, r.g, gateForge, forge.GateTokenInvalid)
	wantTokenError(t, r.admit(gateForge), external.TokenUnobtainable)

	r.updated(gateForge, "token-a")
	wantRateLimit(t, r.admit(gateForge), resume)
	r.clock.Advance(5 * time.Minute)
	wantMode(t, r.g, gateForge, forge.GateTokenInvalid)
	wantAdmitted(t, r.admit(gateForge))
	r.g.Report(gateForge, forge.Reply{Quota: &forge.Quota{Remaining: 10, Limit: 100}})
	wantMode(t, r.g, gateForge, forge.GateTight)
	r.g.Report(gateForge, forge.Reply{Quota: &forge.Quota{Remaining: 50, Limit: 100}})
	wantMode(t, r.g, gateForge, forge.GateAvailable)
}

// TestGateErrors checks that Admit's refusals match ErrRateLimited and
// ErrTokenInvalid with their typed fields and carry no token.
func TestGateErrors(t *testing.T) {
	r := newGateRig()
	resume := r.clock.Now().Add(time.Hour)
	r.g.Report(gateForge, forge.Reply{Limited: true, ResumeAt: resume})
	wantRateLimit(t, r.admit(gateForge), resume)

	rejected := "https://rejected.test"
	r.held.set(rejected, "token-secret-a")
	r.g.Report(rejected, forge.Reply{TokenRejected: true})
	err := r.admit(rejected)
	wantTokenError(t, err, external.TokenRejected)
	if strings.Contains(err.Error(), "token-secret-a") {
		t.Fatal("token error text contains the token")
	}

	unobtainable := "https://unobtainable.test"
	r.g.markInvalid(unobtainable, external.TokenUnobtainable)
	wantTokenError(t, r.admit(unobtainable), external.TokenUnobtainable)
}

// TestGateConcurrentUse checks that the gate is safe for concurrent use.
func TestGateConcurrentUse(t *testing.T) {
	r := newGateRig()
	forges := []string{"https://one.test", "https://two.test"}
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			for j := range 200 {
				f := forges[(i+j)%len(forges)]
				switch j % 8 {
				case 0:
					r.g.Report(f, forge.Reply{TokenRejected: true})
				case 1:
					r.updated(f, "token-a")
				case 2:
					r.g.Report(f, forge.Reply{Limited: true})
				case 3:
					r.g.Report(f, forge.Reply{Quota: &forge.Quota{Remaining: j, Limit: 200}})
				case 4:
					r.g.markInvalid(f, external.TokenUnobtainable)
				case 5:
					r.clock.Advance(time.Minute)
				case 6:
					_ = r.g.check(f)
					r.g.tokenState(f)
				default:
					_ = r.admit(f)
					r.g.State(f)
				}
			}
		})
	}
	wg.Wait()
}
