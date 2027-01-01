package token

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

const (
	roundForge           = credForge
	tenantB    tenant.ID = "tenant-b"
	tenantGone tenant.ID = "tenant-gone"
	noToken              = "no login"
)

// rosterFake is a Roster of fixed tenants; it enters a tenant with tenanttest.
type rosterFake struct {
	t       *testing.T
	tenants []tenant.Tenant
}

func (r *rosterFake) List(context.Context) ([]tenant.Tenant, error) { return r.tenants, nil }

func (r *rosterFake) EnterRegistered(ctx context.Context, id tenant.ID) (context.Context, error) {
	return tenanttest.Enter(r.t, ctx, id), nil
}

// roundRig is a keeper over three tenants (two live, one deleted) with one
// forge, a scripted token command, the fakes, a wake counter and a log buffer.
type roundRig struct {
	*credRig
	wakes atomic.Int32
	logs  *bytes.Buffer
}

func newRoundRig(t *testing.T, answers ...any) *roundRig {
	t.Helper()
	clk := clocktest.New(time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC))
	creds, store := newCredFake(), newStoreFake()
	rig := &roundRig{logs: &bytes.Buffer{}}
	roster := &rosterFake{t: t, tenants: []tenant.Tenant{
		{ID: credTenant, Status: tenant.StatusActive},
		{ID: tenantB, Status: tenant.StatusActive},
		{ID: tenantGone, Status: tenant.StatusDeleted},
	}}
	k := New(Options{
		Clock: clk, Credentials: creds, Uses: creds, Store: store, Roster: roster,
		Wake:   func() { rig.wakes.Add(1) },
		Logger: slog.New(slog.NewTextHandler(rig.logs, nil)),
	})
	k.AddForge(forgetest.NewForge(roundForge, clk))
	s := &scriptedRun{}
	s.push(answers...)
	k.run = s.run
	rig.credRig = &credRig{k: k, clk: clk, run: s, creds: creds, store: store, ctx: tenanttest.Enter(t, context.Background(), credTenant)}
	return rig
}

func (r *roundRig) mode() forge.GateMode { return r.k.Gate().State(roundForge).Mode }

func (r *roundRig) unavailable(t *testing.T) credential.Unavailable {
	t.Helper()
	c, err := r.creds.Get(r.ctx, r.id())
	if err != nil {
		t.Fatal(err)
	}
	return c.Unavailable
}

func noLogin() error {
	return &external.TokenError{Failure: external.TokenUnobtainable, Text: noToken}
}

func wantRoundTokenError(t *testing.T, step string, err error, failure external.TokenFailure) {
	t.Helper()
	var te *external.TokenError
	if !errors.As(err, &te) || te.Failure != failure || !errors.Is(err, external.ErrTokenInvalid) {
		t.Fatalf("%s: want a token error with failure %q, got %v", step, failure, err)
	}
}

func TestBeginRoundUnobtainable(t *testing.T) {
	r := newRoundRig(t, "tok-1", noLogin())
	if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	if r.unavailable(t) != "" {
		t.Fatal("credential unavailable before the round")
	}
	err := r.k.BeginRound(r.ctx, roundForge)
	wantRoundTokenError(t, "round", err, external.TokenUnobtainable)
	if got := r.unavailable(t); got != credential.UnavailableDisabled {
		t.Fatalf("credential unavailable reason %q, want disabled", got)
	}
	if r.mode() != forge.GateTokenInvalid {
		t.Fatalf("gate mode %q, want token-invalid", r.mode())
	}
	if n := r.wakes.Load(); n != 1 {
		t.Fatalf("notifications %d, want 1", n)
	}
	wantRoundTokenError(t, "admit", r.k.Gate().Admit(r.ctx, roundForge), external.TokenUnobtainable)

	if err = r.k.BeginRound(r.ctx, "https://unknown.test"); !errors.Is(err, external.ErrUnknownForge) {
		t.Fatalf("unknown forge: %v", err)
	}
}

func TestBeginRoundProbeAfterUpdate(t *testing.T) {
	r := newRoundRig(t, "tok-1", "tok-2")
	if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	r.k.Gate().Report(roundForge, forge.Reply{TokenRejected: true})
	wantRoundTokenError(t, "rejected", r.k.Gate().Admit(r.ctx, roundForge), external.TokenRejected)

	if err := r.k.BeginRound(r.ctx, roundForge); err != nil {
		t.Fatalf("round with a new token and a probe possible: %v", err)
	}
	r.wantPassword(t, "after the round", "tok-2")
	if err := r.k.Gate().Admit(r.ctx, roundForge); err != nil {
		t.Fatalf("probe: %v", err)
	}
	wantRoundTokenError(t, "second probe", r.k.Gate().Admit(r.ctx, roundForge), external.TokenRejected)
	r.k.Gate().Report(roundForge, forge.Reply{})
	if r.mode() != forge.GateAvailable {
		t.Fatalf("gate mode %q after an accepted probe", r.mode())
	}
}

func TestBeginRoundCredentialFailure(t *testing.T) {
	r := newRoundRig(t, "tok-1")
	r.creds.failNext("Create", errors.New("create failed"))
	if err := r.k.BeginRound(r.ctx, roundForge); err != nil {
		t.Fatalf("valid forge, failed credential update: %v", err)
	}
	logs := r.logs.String()
	if carries, leaks := strings.Contains(logs, "class=failed"), strings.Contains(logs, "create failed") || strings.Contains(logs, "tok-1"); !carries || leaks {
		t.Fatalf("log carries the failure: %v, carries the token: %v", carries, leaks)
	}

	r.k.Gate().Report(roundForge, forge.Reply{TokenRejected: true})
	r.creds.failNext("Create", errors.New("create failed again"))
	wantRoundTokenError(t, "token-invalid", r.k.BeginRound(r.ctx, roundForge), external.TokenRejected)
	wantRoundTokenError(t, "admit", r.k.Gate().Admit(r.ctx, roundForge), external.TokenRejected)
}

// TestBeginRoundCredentialFailureAfterUpdate checks that a round whose
// credential step fails while the token is invalid gives the gate's token error,
// although an earlier round updated the credential with the same token.
func TestBeginRoundCredentialFailureAfterUpdate(t *testing.T) {
	r := newRoundRig(t, "tok-1", "tok-2", "tok-2")
	if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	r.k.Gate().Report(roundForge, forge.Reply{TokenRejected: true})

	if err := r.k.BeginRound(r.ctx, roundForge); err != nil {
		t.Fatalf("round with a new token: %v", err)
	}
	if err := r.k.Gate().Admit(r.ctx, roundForge); err != nil {
		t.Fatalf("probe: %v", err)
	}
	r.k.Gate().Report(roundForge, forge.Reply{Limited: true})
	if r.mode() != forge.GateTokenInvalid {
		t.Fatalf("gate mode %q after a rate-limited probe", r.mode())
	}
	r.clk.Advance(pauseFirst)

	r.creds.failNext("Get", errors.New("get failed"))
	wantRoundTokenError(t, "credential step failed", r.k.BeginRound(r.ctx, roundForge), external.TokenRejected)
}

// TestBeginRoundFailureBeforeLaterUpdate checks that a round's failed fetch,
// the disabling of the credential and the token-invalid mark cannot land after
// a credential step that fetched a token after them.
func TestBeginRoundFailureBeforeLaterUpdate(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fetchDone := make(chan struct{})
		failedFetch := func() (string, error) {
			<-fetchDone
			return "", noLogin()
		}
		r := newRoundRig(t, "tok-1", failedFetch, "tok-2")
		if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
			t.Fatal(err)
		}
		getDone := make(chan struct{})
		var fetchOnce, getOnce sync.Once
		t.Cleanup(func() {
			fetchOnce.Do(func() { close(fetchDone) })
			getOnce.Do(func() { close(getDone) })
		})
		var getHeld atomic.Bool
		r.creds.hook = func(c credCall) {
			if c.method == "Get" && getHeld.CompareAndSwap(false, true) {
				<-getDone
			}
		}

		holder, round, later := make(chan error, 1), make(chan error, 1), make(chan error, 1)
		go func() { holder <- r.k.UpdateCredential(r.ctx, roundForge) }()
		synctest.Wait()
		go func() { round <- r.k.BeginRound(r.ctx, roundForge) }()
		synctest.Wait()
		// Senders blocked on the credLock channel are served in arrival order.
		go func() { later <- r.k.UpdateCredential(r.ctx, roundForge) }()
		synctest.Wait()
		fetchOnce.Do(func() { close(fetchDone) })
		synctest.Wait()
		getOnce.Do(func() { close(getDone) })

		if err := <-holder; err != nil {
			t.Fatalf("credential step holding the lock: %v", err)
		}
		wantRoundTokenError(t, "round", <-round, external.TokenUnobtainable)
		if err := <-later; err != nil {
			t.Fatalf("credential step after the round: %v", err)
		}
		if got := r.unavailable(t); got != "" {
			t.Fatalf("credential %q after the later update, want enabled", got)
		}
		r.wantPassword(t, "later update", "tok-2")
		if r.mode() != forge.GateTokenInvalid {
			t.Fatalf("gate mode %q, want token-invalid", r.mode())
		}
		if err := r.k.gate.check(roundForge); err != nil {
			t.Fatalf("probe refused after the later update: %v", err)
		}
	})
}

func TestBeginRoundPaused(t *testing.T) {
	r := newRoundRig(t, "tok-1")
	resume := r.clk.Now().Add(10 * time.Minute)
	r.k.Gate().Report(roundForge, forge.Reply{Limited: true, ResumeAt: resume})
	err := r.k.BeginRound(r.ctx, roundForge)
	var rl *external.RateLimitError
	if !errors.As(err, &rl) || !rl.ResumeAt.Equal(resume) || !errors.Is(err, external.ErrRateLimited) {
		t.Fatalf("paused round: %v", err)
	}
	r.wantPassword(t, "credential still synchronised", "tok-1")
	r.clk.Advance(11 * time.Minute)
	if err = r.k.BeginRound(r.ctx, roundForge); err != nil {
		t.Fatalf("after the pause: %v", err)
	}
}

// TestWrittenStateOnlyFromRoundsAndReplies checks D-2: a fetch, a credential
// update and ForgeTokenCredential leave the token state alone, even when the
// fetch fails; a round's failed fetch and a rejected reply change it.
func TestWrittenStateOnlyFromRoundsAndReplies(t *testing.T) {
	r := newRoundRig(t, noLogin(), "tok-1", noLogin())
	steady := func(step string) {
		t.Helper()
		if r.mode() != forge.GateAvailable || r.wakes.Load() != 0 {
			t.Fatalf("%s: gate mode %q, notifications %d", step, r.mode(), r.wakes.Load())
		}
	}
	if _, err := r.k.Source().Token(r.ctx, roundForge); err == nil {
		t.Fatal("want the failed fetch")
	}
	steady("failed fetch by Token")
	if _, err := r.k.ForgeTokenCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	steady("credential steps")
	if _, err := r.k.Source().Refresh(r.ctx, roundForge); err == nil {
		t.Fatal("want the failed refresh")
	}
	if _, err := r.k.ForgeTokenCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	steady("failed refresh")
	if err := r.k.Record(r.ctx); err != nil {
		t.Fatal(err)
	}
	if r.mode() != forge.GateAvailable || len(r.store.appended()) != 0 {
		t.Fatal("Record changed state that nothing had changed")
	}

	wantRoundTokenError(t, "round", r.k.BeginRound(r.ctx, roundForge), external.TokenUnobtainable)
	if r.mode() != forge.GateTokenInvalid || r.wakes.Load() != 1 {
		t.Fatalf("after a failed round: mode %q, notifications %d", r.mode(), r.wakes.Load())
	}
}

// TestWalkthroughTokenRows follows the last three rows of the walkthrough in
// design-external: logout, a re-login whose credential update fails, and the
// next round that restores the forge.
func TestWalkthroughTokenRows(t *testing.T) {
	r := newRoundRig(t, "tok-1", noLogin(), "tok-2")
	r.store.setProjects(credTenant, roundForge, 1)
	r.store.setProjects(tenantB, roundForge, 1)
	if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
		t.Fatal(err)
	}
	changes := func(step string, want int, kind external.ChangeKind) {
		t.Helper()
		if err := r.k.Record(context.Background()); err != nil {
			t.Fatal(err)
		}
		got := r.store.appended()
		if len(got) != want {
			t.Fatalf("%s: %d changes, want %d", step, len(got), want)
		}
		for _, c := range got[max(0, want-2):] {
			if want > 0 && c.kind != kind {
				t.Fatalf("%s: change kind %q, want %q", step, c.kind, kind)
			}
		}
	}

	wantRoundTokenError(t, "logout", r.k.BeginRound(r.ctx, roundForge), external.TokenUnobtainable)
	if got := r.unavailable(t); got != credential.UnavailableDisabled {
		t.Fatalf("logout: credential %q, want disabled", got)
	}
	changes("logout", 2, external.ChangeTokenInvalid)
	changes("logout again", 2, external.ChangeTokenInvalid)

	r.creds.failNext("Replace", errors.New("replace failed"))
	wantRoundTokenError(t, "re-login, update fails", r.k.BeginRound(r.ctx, roundForge), external.TokenUnobtainable)
	if got := r.unavailable(t); got != credential.UnavailableDisabled {
		t.Fatalf("failed update: credential %q, want disabled", got)
	}
	changes("failed update", 2, external.ChangeTokenInvalid)

	if err := r.k.BeginRound(r.ctx, roundForge); err != nil {
		t.Fatalf("next round: %v", err)
	}
	if got := r.unavailable(t); got != "" {
		t.Fatalf("next round: credential %q, want enabled", got)
	}
	r.wantPassword(t, "next round", "tok-2")
	if err := r.k.Gate().Admit(r.ctx, roundForge); err != nil {
		t.Fatalf("probe: %v", err)
	}
	r.k.Gate().Report(roundForge, forge.Reply{})
	if r.mode() != forge.GateAvailable {
		t.Fatalf("gate mode %q after the accepted probe", r.mode())
	}
	changes("restored", 4, external.ChangeTokenRestored)
}

// TestBeginRoundLogsClassNotErrorText checks that the failures a round logs
// carry their class and none of the text of the error behind them.
func TestBeginRoundLogsClassNotErrorText(t *testing.T) {
	const leak = "/srv/deepflow/secret/path"
	t.Run("update", func(t *testing.T) {
		r := newRoundRig(t, "tok-1")
		r.creds.failNext("Create", fmt.Errorf("open %s: %w", leak, credential.ErrUnavailable))
		if err := r.k.BeginRound(r.ctx, roundForge); err != nil {
			t.Fatalf("valid forge, failed credential update: %v", err)
		}
		wantClassNotText(t, r.logs.String(), "unavailable", leak)
	})
	t.Run("disable", func(t *testing.T) {
		r := newRoundRig(t, "tok-1", noLogin())
		if err := r.k.UpdateCredential(r.ctx, roundForge); err != nil {
			t.Fatal(err)
		}
		r.creds.failNext("Disable", errors.New("disk error at "+leak))
		wantRoundTokenError(t, "logout", r.k.BeginRound(r.ctx, roundForge), external.TokenUnobtainable)
		wantClassNotText(t, r.logs.String(), "failed", leak)
	})
}

func wantClassNotText(t *testing.T, logs, class, leak string) {
	t.Helper()
	if !strings.Contains(logs, "class="+class) || strings.Contains(logs, leak) {
		t.Fatalf("want class=%s and no %q in the log:\n%s", class, leak, logs)
	}
}
