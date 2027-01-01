package observe

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/loop"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/observe/observetest"
)

const rigRemote = "https://forge.test/owner/repo.git"

// tokenDouble is a Tokens that records the forge URLs it is asked for, runs
// during inside each call and returns err.
type tokenDouble struct {
	forges []string
	during func()
	err    error
}

func (d *tokenDouble) BeginRound(_ context.Context, forgeURL string) error {
	d.forges = append(d.forges, forgeURL)
	if d.during != nil {
		d.during()
	}
	return d.err
}

type remoteDouble string

func (d remoteDouble) RemoteURL(context.Context, *gorm.DB, ids.ProjectID) (string, error) {
	return string(d), nil
}

// testSeq is a changeseq.Seq over speed's loop.Sequence.
type testSeq struct{ loop.Sequence }

func (s *testSeq) ChangeSeq() uint64 { return s.Current() }

func (s *testSeq) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.Wait(ctx, seen)
}

type roundRig struct {
	*rig
	tokens *tokenDouble
	seq    *testSeq
	rounds rounds
}

func newRoundRig(t *testing.T) *roundRig {
	t.Helper()
	r := newRig(t)
	tokens, seq := &tokenDouble{}, &testSeq{}
	return &roundRig{rig: r, tokens: tokens, seq: seq, rounds: rounds{
		store: r.store, remotes: remoteDouble(rigRemote), forges: []forge.Forge{r.forge},
		tokens: tokens, changes: seq, clock: r.clock,
	}}
}

func (r *roundRig) run() outcome {
	r.t.Helper()
	out, err := r.rounds.run(r.ctx, rigProject)
	if err != nil {
		r.t.Fatal(err)
	}
	return out
}

// lastRound returns the recorded round and checks that the outcome carries it.
func (r *roundRig) lastRound(out outcome) external.Round {
	r.t.Helper()
	got := r.state().LastRound
	if !sameRound(got, out.round) {
		r.t.Fatalf("recorded round = %+v, outcome %+v", got, out.round)
	}
	return got
}

func sameRound(a, b external.Round) bool {
	if !a.Started.Equal(b.Started) || a.Succeeded != b.Succeeded || (a.Failure == nil) != (b.Failure == nil) {
		return false
	}
	return a.Failure == nil || (a.Failure.Cause == b.Failure.Cause && a.Failure.Text == b.Failure.Text &&
		a.Failure.ResumeAt.Equal(b.Failure.ResumeAt))
}

func (r *roundRig) saves() int {
	return r.calls(observetest.MethodSaveIssues) + r.calls(observetest.MethodSaveComments) + r.calls(observetest.MethodSaveBranches)
}

// TestRoundSuccessTimeIsStart checks that a successful round records the time
// it started as its success time, not a later one.
func TestRoundSuccessTimeIsStart(t *testing.T) {
	r := newRoundRig(t)
	mine := r.serviceIssue("u1")
	r.forge.AddComment(r.repo, mine, "alice")
	r.tokens.during = func() { r.clock.Advance(30 * time.Second) }
	start := r.clock.Now()

	out := r.run()
	got := r.lastRound(out)
	if !got.Succeeded || got.Failure != nil || !got.Started.Equal(start) {
		t.Fatalf("round = %+v, want succeeded and started at %v", got, start)
	}
	if st := r.state(); !st.LastSuccess.Equal(start) {
		t.Fatalf("last success = %v, want %v", st.LastSuccess, start)
	}
	if ch := r.changes(); len(ch) != 1 || !ch[0].At.After(start) {
		t.Fatalf("changes = %+v, want one stamped after %v", ch, start)
	}
	if out.forgeURL != r.forge.URL() || len(r.tokens.forges) != 1 || r.tokens.forges[0] != r.forge.URL() {
		t.Fatalf("forge = %q, token step for %v", out.forgeURL, r.tokens.forges)
	}
}

// TestRoundPartialFailureKeepsOtherKinds checks that a kind whose read fails
// writes nothing, the other kinds are still recorded, and the round fails
// with the failing kind's cause.
func TestRoundPartialFailureKeepsOtherKinds(t *testing.T) {
	r := newRoundRig(t)
	mine := r.serviceIssue("u1")
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	first := r.clock.Now()
	r.run()
	_, commentsBefore := r.progress()

	r.clock.Advance(time.Minute)
	r.forge.CloseIssueOutside(r.repo, mine, external.CloseCompleted)
	r.forge.AddComment(r.repo, mine, "alice")
	r.forge.SetHead(r.repo, "main", "B")
	r.forge.FailNext(forgetest.MethodListComments, fmt.Errorf("%w: connection reset", external.ErrUnreachable))
	out := r.run()

	now := r.clock.Now()
	checkChanges(t, r.changes(), []external.Change{
		{Number: 1, Project: rigProject, Kind: external.ChangeIssueClosed, At: now, Issue: mine, CloseReason: external.CloseCompleted},
		moved(2, now, "main", "A", "B", false),
	})
	if _, pos := r.progress(); !pos.Equal(commentsBefore) {
		t.Fatalf("comment position = %v, want %v", pos, commentsBefore)
	}
	got := r.lastRound(out)
	if got.Succeeded || got.Failure == nil || got.Failure.Cause != external.CauseUnreachable ||
		!strings.Contains(got.Failure.Text, "list comments") || !got.Failure.ResumeAt.IsZero() {
		t.Fatalf("round = %+v %+v, want failed as unreachable listing comments", got, got.Failure)
	}
	if st := r.state(); !st.LastSuccess.Equal(first) {
		t.Fatalf("last success = %v, want %v", st.LastSuccess, first)
	}
}

// TestRoundRefreshFailureReadsNothing checks that a failed token step ends
// the round before any read and records the token failure.
func TestRoundRefreshFailureReadsNothing(t *testing.T) {
	r := newRoundRig(t)
	r.serviceIssue("u1")
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	r.tokens.err = &external.TokenError{Failure: external.TokenUnobtainable, Text: "not logged in"}

	out := r.run()
	if calls := r.forge.Calls(); len(calls) != 0 {
		t.Fatalf("forge calls = %+v, want none", calls)
	}
	if n := r.calls(observetest.MethodProgress) + r.calls(observetest.MethodTargetBranches) + r.saves(); n != 0 {
		t.Fatalf("%d kind calls to the store, want none", n)
	}
	got := r.lastRound(out)
	if got.Succeeded || got.Failure == nil || got.Failure.Cause != external.CauseTokenInvalid ||
		got.Failure.Text != r.tokens.err.Error() {
		t.Fatalf("round = %+v %+v, want failed with the token error", got, got.Failure)
	}
}

// TestRoundDuringPauseRecordsRateLimit checks that a round while requests are
// paused reads nothing and records the rate limit with its resume time,
// whether the pause is reported by the token step or by the requests.
func TestRoundDuringPauseRecordsRateLimit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		pause func(r *roundRig, err error)
	}{
		{"token step", func(r *roundRig, err error) { r.tokens.err = err }},
		{"requests", func(r *roundRig, err error) {
			gated := fmt.Errorf("gate: %w", err)
			for _, m := range []forgetest.Method{forgetest.MethodListIssues, forgetest.MethodListComments, forgetest.MethodHead} {
				r.forge.FailAlways(m, gated)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRoundRig(t)
			r.serviceIssue("u1")
			r.target("main")
			r.forge.SetHead(r.repo, "main", "A")
			resume := r.clock.Now().Add(10 * time.Minute)
			tc.pause(r, &external.RateLimitError{ResumeAt: resume})

			out := r.run()
			if n := r.saves(); n != 0 || len(r.changes()) != 0 {
				t.Fatalf("%d kind saves, changes %+v, want none", n, r.changes())
			}
			got := r.lastRound(out)
			if got.Succeeded || got.Failure == nil || got.Failure.Cause != external.CauseRateLimited ||
				!got.Failure.ResumeAt.Equal(resume) {
				t.Fatalf("round = %+v %+v, want rate limited until %v", got, got.Failure, resume)
			}
			if st := r.state(); !st.LastSuccess.IsZero() {
				t.Fatalf("last success = %v, want none", st.LastSuccess)
			}
		})
	}
}

// TestRoundFailureTextHasNoToken checks that a recorded failure text keeps
// the error's words but none of the forge's tokens.
func TestRoundFailureTextHasNoToken(t *testing.T) {
	const leaked = "fake-Leak42"
	for _, tc := range []struct {
		name string
		fail func(r *roundRig, err error)
	}{
		{"token step", func(r *roundRig, err error) { r.tokens.err = err }},
		{"read", func(r *roundRig, err error) { r.forge.FailNext(forgetest.MethodListIssues, err) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newRoundRig(t)
			tc.fail(r, fmt.Errorf("%w: %s refused as bad credentials", external.ErrTokenInvalid, leaked))

			got := r.lastRound(r.run())
			if got.Failure == nil || got.Failure.Cause != external.CauseTokenInvalid {
				t.Fatalf("round = %+v %+v, want failed as token invalid", got, got.Failure)
			}
			text := got.Failure.Text
			for _, p := range r.forge.TokenPatterns() {
				if p.MatchString(text) {
					t.Fatalf("failure text %q matches token pattern %s", text, p)
				}
			}
			if strings.Contains(text, leaked) || !strings.Contains(text, "refused as bad credentials") {
				t.Fatalf("failure text = %q", text)
			}
		})
	}
}

// bumpProbe records the change sequence as each kind's save starts.
type bumpProbe struct {
	Store
	seq    *testSeq
	atSave []uint64
}

func (p *bumpProbe) SaveIssues(ctx context.Context, project ids.ProjectID, issues []external.IssueState, changes []external.Change, position time.Time) error {
	p.atSave = append(p.atSave, p.seq.Current())
	return p.Store.SaveIssues(ctx, project, issues, changes, position)
}

func (p *bumpProbe) SaveComments(ctx context.Context, project ids.ProjectID, comments []forge.Comment, changes []external.Change, position time.Time) error {
	p.atSave = append(p.atSave, p.seq.Current())
	return p.Store.SaveComments(ctx, project, comments, changes, position)
}

func (p *bumpProbe) SaveBranches(ctx context.Context, project ids.ProjectID, branches []external.BranchState, changes []external.Change) error {
	p.atSave = append(p.atSave, p.seq.Current())
	return p.Store.SaveBranches(ctx, project, branches, changes)
}

// TestRoundBumpsChangesAfterSave checks that the change sequence is bumped
// once after each save that appended changes and not for saves that appended
// none or failed.
func TestRoundBumpsChangesAfterSave(t *testing.T) {
	r := newRoundRig(t)
	probe := &bumpProbe{Store: r.store, seq: r.seq}
	r.rounds.store = probe
	mine := r.serviceIssue("u1")
	r.target("main")
	r.forge.SetHead(r.repo, "main", "A")
	r.run()
	if got := r.seq.Current(); got != 0 {
		t.Fatalf("sequence after a round without changes = %d, want 0", got)
	}

	r.clock.Advance(time.Minute)
	r.forge.AddComment(r.repo, mine, "alice")
	r.forge.SetHead(r.repo, "main", "B")
	probe.atSave = nil
	r.run()
	if got := r.seq.Current(); got != 2 || fmt.Sprint(probe.atSave) != "[0 0 1]" {
		t.Fatalf("sequence = %d, at each save %v; want 2, [0 0 1]", got, probe.atSave)
	}

	r.clock.Advance(time.Minute)
	r.forge.AddComment(r.repo, mine, "bob")
	r.forge.SetHead(r.repo, "main", "C")
	r.store.FailNext(observetest.MethodSaveComments, errors.New("disk full"))
	if _, err := r.rounds.run(r.ctx, rigProject); err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("run = %v, want the store failure", err)
	}
	if got := r.seq.Current(); got != 3 || len(r.changes()) != 3 {
		t.Fatalf("sequence = %d, changes %+v; want 3 and 3", got, r.changes())
	}
}

// TestRoundCutShortNotRecorded checks that a round whose context ends while
// it runs returns the context's error and records no round.
func TestRoundCutShortNotRecorded(t *testing.T) {
	r := newRoundRig(t)
	ctx, cancel := context.WithCancel(r.ctx)
	defer cancel()
	r.tokens.during = cancel

	if _, err := r.rounds.run(ctx, rigProject); !errors.Is(err, context.Canceled) {
		t.Fatalf("run = %v, want context.Canceled", err)
	}
	if n := r.calls(observetest.MethodSaveRound); n != 0 {
		t.Fatalf("SaveRound called %d times, want none", n)
	}
}

// TestRoundNoForgeForRemote checks that a remote no forge recognizes fails
// the round as other, with a text that does not repeat the remote, before
// any token step or read.
func TestRoundNoForgeForRemote(t *testing.T) {
	r := newRoundRig(t)
	r.rounds.remotes = remoteDouble("https://elsewhere.test/owner/repo.git")

	out := r.run()
	if out.forgeURL != "" || len(r.tokens.forges) != 0 || len(r.forge.Calls()) != 0 {
		t.Fatalf("forge %q, token step for %v, forge calls %+v; want none", out.forgeURL, r.tokens.forges, r.forge.Calls())
	}
	got := r.lastRound(out)
	if got.Succeeded || got.Failure == nil || got.Failure.Cause != external.CauseOther ||
		got.Failure.Text == "" || strings.Contains(got.Failure.Text, "elsewhere") {
		t.Fatalf("round = %+v %+v", got, got.Failure)
	}
}
