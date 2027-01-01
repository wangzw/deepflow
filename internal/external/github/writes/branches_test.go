package writes

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

const (
	ffBranch      = "main"
	ffRefPath     = repoPath + "/git/refs/heads/main"
	ffExpected    = otherSHA
	ffNext        = headSHA
	ffMoved       = "5d0c1a7e3b9f2468ace13579bdf02468ace13579"
	ffCommitPath  = repoPath + "/git/commits/" + ffNext
	ffComparePath = repoPath + "/compare/" + ffExpected + "..." + ffNext
	delBranch     = "probe/ff-4"
	delRefPath    = repoPath + "/git/refs/heads/probe/ff-4"
)

// The texts #20 recorded for refused ref updates and deletes, all with status
// 422.
const (
	textNotFastForward = "Update is not a fast forward"
	textChecksExpected = "2 of 2 required status checks are expected."
	textRuleset        = "Repository rule violations found\n\n2 of 2 required status checks are expected.\n\n"
	textNoReference    = "Reference does not exist"
	textNoObject       = "Object does not exist"
)

var refusalTexts = []string{textNotFastForward, textChecksExpected, textRuleset, textNoReference, textNoObject}

func newBranchWriter(t *testing.T) (*Writer, *fakeTransport, *forgetest.Forge) {
	t.Helper()
	tr := newFakeTransport(t)
	fg := forgetest.NewForge("https://github.com", clocktest.New(t0))
	return New(tr, fg, nil), tr, fg
}

func ffOp() forge.Op {
	return forge.Op{Kind: forge.OpFastForward, Branch: ffBranch, Expected: ffExpected, Next: ffNext}
}

func deleteOp() forge.Op {
	return forge.Op{Kind: forge.OpDeleteBranch, Branch: delBranch}
}

func commitFound() *fakeReply {
	r := reply(http.StatusOK, `{"sha": "`+ffNext+`"}`)
	return &r
}

func commitMissing() *fakeReply {
	r := notFound()
	return &r
}

// ffState is what a refused fast-forward finds when it reads the state back,
// with the text GitHub gives or would give in it and the result the state
// must give.
type ffState struct {
	name     string
	text     string
	head     string
	commit   *fakeReply
	compare  string
	want     external.FastForwardOutcome
	refusal  bool
	notFound bool
}

func ffStates() []ffState {
	return []ffState{
		{name: "head moved", text: textNotFastForward, head: ffMoved, want: external.FastForwardHeadMoved},
		{name: "head already new", text: textNotFastForward, head: ffNext, want: external.FastForwardSucceeded},
		{name: "protection", text: textChecksExpected, head: ffExpected, commit: commitFound(), compare: "ahead", want: external.FastForwardProtectionRejected},
		{name: "protection by ruleset", text: textRuleset, head: ffExpected, commit: commitFound(), compare: "ahead", want: external.FastForwardProtectionRejected},
		{name: "commit unknown", text: textNoObject, head: ffExpected, commit: commitMissing(), refusal: true},
		{name: "diverged", text: textNotFastForward, head: ffExpected, commit: commitFound(), compare: "diverged", refusal: true},
		{name: "behind", text: textNotFastForward, head: ffExpected, commit: commitFound(), compare: "behind", refusal: true},
		{name: "branch absent", text: textNoReference, notFound: true},
	}
}

// refusedFastForward applies a fast-forward that GitHub refuses with 422 and
// text, in state s; the reads s does not script fail the test.
func refusedFastForward(t *testing.T, s ffState, text string) (*fakeTransport, forge.Outcome, error) {
	t.Helper()
	w, tr, fg := newBranchWriter(t)
	if s.head != "" {
		fg.SetHead(testRepo, ffBranch, s.head)
	}
	tr.on(http.MethodPatch, ffRefPath, nil, refusal(http.StatusUnprocessableEntity, text))
	if s.commit != nil {
		tr.on(http.MethodGet, ffCommitPath, nil, *s.commit)
	}
	if s.compare != "" {
		tr.on(http.MethodGet, ffComparePath, nil, replyJSON(t, http.StatusOK, map[string]any{"status": s.compare}))
	}
	out, err := w.applyFastForward(context.Background(), testRepo, ffOp())
	return tr, out, err
}

// checkRefused checks the result of refusedFastForward against s.
func checkRefused(t *testing.T, s ffState, text string, out forge.Outcome, err error) {
	t.Helper()
	var rejected *external.RejectedError
	switch {
	case s.notFound:
		if !errors.Is(err, external.ErrNotFound) || errors.Is(err, external.ErrRejected) {
			t.Errorf("error = %v, want ErrNotFound only", err)
		}
	case s.refusal:
		if !errors.As(err, &rejected) || rejected.Text != text {
			t.Errorf("error = %v, want the refusal %q", err, text)
		}
	default:
		want := external.FastForwardResult{Outcome: s.want}
		if s.want == external.FastForwardProtectionRejected {
			want.Text = text
		}
		if err != nil || out.FastForward != want {
			t.Errorf("outcome = %+v, %v; want %+v, nil", out.FastForward, err, want)
		}
	}
	if err != nil && out != (forge.Outcome{}) {
		t.Errorf("outcome = %+v with an error", out)
	}
}

// TestFastForwardOutcomes checks each outcome of a fast-forward: a 200 reply,
// every state a 422 refusal can be read back in, and failed reads while
// classifying.
func TestFastForwardOutcomes(t *testing.T) {
	ctx := context.Background()
	t.Run("200", func(t *testing.T) {
		w, tr, fg := newBranchWriter(t)
		tr.on(http.MethodPatch, ffRefPath, nil, replyFile(t, http.StatusOK, "q2-setup-ff"))
		out, err := w.applyFastForward(ctx, testRepo, ffOp())
		if err != nil || out.FastForward != (external.FastForwardResult{Outcome: external.FastForwardSucceeded}) {
			t.Fatalf("applyFastForward = %+v, %v; want succeeded", out, err)
		}
		calls := tr.recorded()
		if len(calls) != 1 || calls[0].method != http.MethodPatch || calls[0].path != ffRefPath {
			t.Fatalf("calls = %+v, want the PATCH only", calls)
		}
		if obj := calls[0].object(t); len(obj) != 2 || obj["sha"] != ffNext || obj["force"] != false {
			t.Errorf("payload = %v, want sha %s and force false", obj, ffNext)
		}
		if n := len(fg.Calls()); n != 0 {
			t.Errorf("reader called %d times, want none", n)
		}
	})
	t.Run("200 without the new head", func(t *testing.T) {
		w, tr, _ := newBranchWriter(t)
		tr.on(http.MethodPatch, ffRefPath, nil, replyJSON(t, http.StatusOK, map[string]any{"object": map[string]any{"sha": ffMoved}}))
		if _, err := w.applyFastForward(ctx, testRepo, ffOp()); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("error = %v, want ErrUnknown", err)
		}
	})

	for _, s := range ffStates() {
		t.Run("422 "+s.name, func(t *testing.T) {
			_, out, err := refusedFastForward(t, s, s.text)
			checkRefused(t, s, s.text, out, err)
		})
	}

	t.Run("422 no common ancestor", func(t *testing.T) {
		w, tr, fg := newBranchWriter(t)
		fg.SetHead(testRepo, ffBranch, ffExpected)
		tr.on(http.MethodPatch, ffRefPath, nil, refusal(http.StatusUnprocessableEntity, textNotFastForward))
		tr.on(http.MethodGet, ffCommitPath, nil, *commitFound())
		tr.on(http.MethodGet, ffComparePath, nil, notFound())
		out, err := w.applyFastForward(ctx, testRepo, ffOp())
		var rejected *external.RejectedError
		if !errors.As(err, &rejected) || rejected.Text != textNotFastForward || !errors.Is(err, external.ErrRejected) {
			t.Errorf("error = %v, want the original refusal %q", err, textNotFastForward)
		}
		if errors.Is(err, external.ErrNotFound) {
			t.Errorf("error = %v, must not be ErrNotFound", err)
		}
		if out != (forge.Outcome{}) {
			t.Errorf("outcome = %+v with an error", out)
		}
	})

	unreachable := fmt.Errorf("fake: %w", external.ErrUnreachable)
	t.Run("head read fails", func(t *testing.T) {
		w, tr, fg := newBranchWriter(t)
		tr.on(http.MethodPatch, ffRefPath, nil, refusal(http.StatusUnprocessableEntity, textNotFastForward))
		fg.FailNext(forgetest.MethodHead, unreachable)
		if _, err := w.applyFastForward(ctx, testRepo, ffOp()); !errors.Is(err, unreachable) {
			t.Errorf("error = %v, want the head read's error", err)
		}
	})
	for _, c := range []struct {
		name            string
		commit, compare fakeReply
		compared        bool
	}{
		{name: "commit read fails", commit: failure(http.StatusBadGateway, unreachable)},
		{name: "compare read fails", commit: *commitFound(), compare: failure(http.StatusBadGateway, unreachable), compared: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			w, tr, fg := newBranchWriter(t)
			fg.SetHead(testRepo, ffBranch, ffExpected)
			tr.on(http.MethodPatch, ffRefPath, nil, refusal(http.StatusUnprocessableEntity, textChecksExpected))
			tr.on(http.MethodGet, ffCommitPath, nil, c.commit)
			if c.compared {
				tr.on(http.MethodGet, ffComparePath, nil, c.compare)
			}
			out, err := w.applyFastForward(ctx, testRepo, ffOp())
			if !errors.Is(err, unreachable) || errors.Is(err, external.ErrRejected) || out != (forge.Outcome{}) {
				t.Errorf("applyFastForward = %+v, %v; want the read's error", out, err)
			}
		})
	}
}

// TestFastForwardNeverReadsMessage checks that a refused fast-forward's
// outcome depends on the state read back only: every recorded text gives the
// same outcome in the same state, so the not-a-fast-forward text in a
// protection state is protection-rejected.
func TestFastForwardNeverReadsMessage(t *testing.T) {
	for _, s := range ffStates() {
		for _, text := range refusalTexts {
			t.Run(s.name+"/"+text, func(t *testing.T) {
				_, out, err := refusedFastForward(t, s, text)
				checkRefused(t, s, text, out, err)
			})
		}
	}
}

// TestFastForwardPassesOtherErrors checks that errors other than a 422
// refusal are returned unchanged without reading any state.
func TestFastForwardPassesOtherErrors(t *testing.T) {
	for _, c := range []struct {
		name  string
		reply fakeReply
	}{
		{name: "403 refusal", reply: refusal(http.StatusForbidden, textNotFastForward)},
		{name: "unknown", reply: unknownSend()},
		{name: "rate limited", reply: failure(http.StatusForbidden, fmt.Errorf("fake transport: %w", &external.RateLimitError{ResumeAt: t0.Add(time.Hour)}))},
		{name: "token rejected", reply: failure(http.StatusUnauthorized, fmt.Errorf("fake transport: %w", &external.TokenError{Failure: external.TokenRejected, Text: "Bad credentials"}))},
	} {
		t.Run(c.name, func(t *testing.T) {
			w, tr, fg := newBranchWriter(t)
			fg.SetHead(testRepo, ffBranch, ffExpected)
			tr.on(http.MethodPatch, ffRefPath, nil, c.reply)
			out, err := w.applyFastForward(context.Background(), testRepo, ffOp())
			if !errors.Is(err, c.reply.err) || err.Error() != c.reply.err.Error() || out != (forge.Outcome{}) {
				t.Errorf("applyFastForward = %+v, %v; want %v unchanged", out, err, c.reply.err)
			}
			if n := len(tr.recorded()); n != 1 {
				t.Errorf("%d requests, want the PATCH only", n)
			}
			if n := len(fg.Calls()); n != 0 {
				t.Errorf("reader called %d times, want none", n)
			}
		})
	}
}

// TestDeleteBranch checks deleting a branch: 204 is success, a 422 refusal
// is not found when the branch is gone and the refusal when it is there, and
// other errors pass unchanged.
func TestDeleteBranch(t *testing.T) {
	ctx := context.Background()
	t.Run("204", func(t *testing.T) {
		w, tr, fg := newBranchWriter(t)
		tr.on(http.MethodDelete, delRefPath, nil, reply(http.StatusNoContent, ""))
		if _, err := w.applyDeleteBranch(ctx, testRepo, deleteOp()); err != nil {
			t.Fatalf("applyDeleteBranch = %v, want nil", err)
		}
		calls := tr.recorded()
		if len(calls) != 1 || calls[0].method != http.MethodDelete || calls[0].path != delRefPath || calls[0].payload != nil {
			t.Errorf("calls = %+v, want one DELETE of %s without a body", calls, delRefPath)
		}
		if n := len(fg.Calls()); n != 0 {
			t.Errorf("reader called %d times, want none", n)
		}
	})
	t.Run("422 branch absent", func(t *testing.T) {
		w, tr, _ := newBranchWriter(t)
		tr.on(http.MethodDelete, delRefPath, nil, refusal(http.StatusUnprocessableEntity, textNoReference))
		_, err := w.applyDeleteBranch(ctx, testRepo, deleteOp())
		if !errors.Is(err, external.ErrNotFound) || errors.Is(err, external.ErrRejected) {
			t.Errorf("error = %v, want ErrNotFound only", err)
		}
	})
	t.Run("422 branch present", func(t *testing.T) {
		w, tr, fg := newBranchWriter(t)
		fg.SetHead(testRepo, delBranch, ffMoved)
		tr.on(http.MethodDelete, delRefPath, nil, refusal(http.StatusUnprocessableEntity, textNoReference))
		_, err := w.applyDeleteBranch(ctx, testRepo, deleteOp())
		var rejected *external.RejectedError
		if !errors.As(err, &rejected) || rejected.Text != textNoReference {
			t.Errorf("error = %v, want the refusal", err)
		}
	})
	t.Run("other error", func(t *testing.T) {
		w, tr, fg := newBranchWriter(t)
		tr.on(http.MethodDelete, delRefPath, nil, unknownSend())
		if _, err := w.applyDeleteBranch(ctx, testRepo, deleteOp()); !errors.Is(err, external.ErrUnknown) {
			t.Errorf("error = %v, want ErrUnknown", err)
		}
		if n := len(fg.Calls()); n != 0 {
			t.Errorf("reader called %d times, want none", n)
		}
	})
}

// TestVerifyBranchStates checks the verdicts of fast-forward and
// delete-branch for each branch state, read through the reader only.
func TestVerifyBranchStates(t *testing.T) {
	succeeded := forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardSucceeded}}
	moved := forge.Outcome{FastForward: external.FastForwardResult{Outcome: external.FastForwardHeadMoved}}
	for _, c := range []struct {
		name     string
		op       forge.Op
		head     string
		want     forge.Verdict
		notFound bool
	}{
		{name: "fast-forward at the new head", op: ffOp(), head: ffNext, want: forge.Verdict{Applied: true, Outcome: succeeded}},
		{name: "fast-forward at the expected head", op: ffOp(), head: ffExpected},
		{name: "fast-forward at another head", op: ffOp(), head: ffMoved, want: forge.Verdict{Applied: true, Outcome: moved}},
		{name: "fast-forward without the branch", op: ffOp(), notFound: true},
		{name: "delete with the branch absent", op: deleteOp(), want: forge.Verdict{Applied: true}},
		{name: "delete with the branch present", op: deleteOp(), head: ffMoved},
	} {
		t.Run(c.name, func(t *testing.T) {
			w, tr, fg := newBranchWriter(t)
			if c.head != "" {
				fg.SetHead(testRepo, c.op.Branch, c.head)
			}
			var v forge.Verdict
			var err error
			if c.op.Kind == forge.OpFastForward {
				v, err = w.verifyFastForward(context.Background(), testRepo, c.op)
			} else {
				v, err = w.verifyDeleteBranch(context.Background(), testRepo, c.op)
			}
			switch {
			case c.notFound:
				if !errors.Is(err, external.ErrNotFound) {
					t.Errorf("error = %v, want ErrNotFound", err)
				}
			case err != nil || v != c.want:
				t.Errorf("verdict = %+v, %v; want %+v, nil", v, err, c.want)
			}
			if n := len(tr.recorded()); n != 0 {
				t.Errorf("%d requests, want none", n)
			}
		})
	}
}
