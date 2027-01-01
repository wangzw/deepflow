package writes_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/clock/clocktest"
	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
	"github.com/wangzw/deepflow/internal/external/internal/writes/writestest"
)

const (
	forgeURL           = "https://forge.test"
	remote             = "https://forge.test/acme/app.git"
	tenantA  tenant.ID = "tenant-a"
	token              = "fake-Secret123"
)

var (
	start   = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	errBoom = errors.New("boom")
)

// hookedForge runs a function before every Apply.
type hookedForge struct {
	*forgetest.Forge
	mu     sync.Mutex
	before func()
}

func (f *hookedForge) setBefore(fn func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.before = fn
}

func (f *hookedForge) Apply(ctx context.Context, repo forge.Repo, op forge.Op) (forge.Outcome, error) {
	f.mu.Lock()
	fn := f.before
	f.mu.Unlock()
	if fn != nil {
		fn()
	}
	return f.Forge.Apply(ctx, repo, op)
}

type rig struct {
	ctx      context.Context
	clock    *clocktest.Manual
	forge    *forgetest.Forge
	hook     *hookedForge
	gate     *forgetest.Gate
	store    *writestest.Store
	projects *externaltest.Fake
	svc      *writes.Service
	repo     forge.Repo
	project  ids.ProjectID
}

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{
		ctx:      tenanttest.Enter(t, context.Background(), tenantA),
		clock:    clocktest.New(start),
		gate:     forgetest.NewGate(),
		store:    writestest.NewStore(),
		projects: externaltest.New(),
		project:  ids.New[ids.ProjectID](),
	}
	r.forge = forgetest.NewForge(forgeURL, r.clock)
	r.forge.AddRepo(remote, forge.RepoInfo{ID: "repo-1", DefaultBranch: "main"})
	r.hook = &hookedForge{Forge: r.forge}
	repo, ok := r.forge.Recognize(remote)
	if !ok {
		t.Fatalf("the forge does not recognize %s", remote)
	}
	r.repo = repo
	r.projects.AddProject(external.Project{ID: r.project, Name: "app", DefaultBranch: "main"}, remote)
	svc, err := writes.New(r.options())
	if err != nil {
		t.Fatal(err)
	}
	r.svc = svc
	return r
}

func (r *rig) options() writes.Options {
	return writes.Options{
		Store:    r.store,
		Projects: r.projects,
		Forges:   []forge.Forge{r.hook},
		Gate:     r.gate,
		Clock:    r.clock,
	}
}

func (r *rig) write(key ids.IdempotencyKey, op forge.Op) (forge.Outcome, error) {
	return r.svc.WriteOp(r.ctx, key, r.project, op)
}

func (r *rig) record(t *testing.T, key ids.IdempotencyKey) writes.Record {
	t.Helper()
	rec, ok, err := r.store.Record(r.ctx, key)
	if err != nil || !ok {
		t.Fatalf("Record(%s) = %v, %v", key, ok, err)
	}
	return rec
}

func (r *rig) noRecord(t *testing.T) {
	t.Helper()
	if got := r.store.Records(r.ctx); len(got) != 0 {
		t.Errorf("records = %+v, want none", got)
	}
}

// methods returns the forge methods called since the n-th call.
func (r *rig) methods(n int) []forgetest.Method {
	var out []forgetest.Method
	for _, c := range r.forge.Calls()[n:] {
		out = append(out, c.Method)
	}
	return out
}

func (r *rig) mark() int { return len(r.forge.Calls()) }

func (r *rig) wantMethods(t *testing.T, since int, want ...forgetest.Method) {
	t.Helper()
	if got := r.methods(since); !slices.Equal(got, want) {
		t.Errorf("forge calls = %v, want %v", got, want)
	}
}

func (r *rig) openIssue() external.IssueRef {
	return r.forge.AddIssue(r.repo, forge.Issue{Open: true}).Ref
}

func (r *rig) checkRequest(t *testing.T) external.CheckRequestRef {
	t.Helper()
	out, err := r.forge.Apply(r.ctx, r.repo, forge.Op{Kind: forge.OpStartCheck, Branch: "task/x", Target: "main", Head: "c1"})
	if err != nil {
		t.Fatal(err)
	}
	return out.Request
}

func closeOp(issue external.IssueRef) forge.Op {
	return forge.Op{Kind: forge.OpCloseIssue, Issue: issue, Reason: external.CloseCompleted}
}

func fastForwardOp() forge.Op {
	return forge.Op{Kind: forge.OpFastForward, Branch: "main", Expected: "c1", Next: "c2"}
}

func retryOp(req external.CheckRequestRef) forge.Op {
	return forge.Op{Kind: forge.OpRetryCheck, Request: req}
}

// verifySent returns the sent argument of the Verify call at index i.
func (r *rig) verifySent(t *testing.T, i int) *forge.Sent {
	t.Helper()
	c := r.forge.Calls()[i]
	if c.Method != forgetest.MethodVerify || len(c.Args) != 2 {
		t.Fatalf("call %d = %+v, want Verify", i, c)
	}
	sent, _ := c.Args[1].(*forge.Sent)
	return sent
}

func unknownErr(text string) error { return fmt.Errorf("%w: %s", external.ErrUnknown, text) }

// TestWriteNewKeySendsOnce checks that a write under a new key commits its
// record as sent before the send, sends once and records the success.
func TestWriteNewKeySendsOnce(t *testing.T) {
	r := newRig(t)
	op := closeOp(r.openIssue())
	var atSend writes.Record
	r.hook.setBefore(func() { atSend = r.record(t, "k1") })

	if _, err := r.write("k1", op); err != nil {
		t.Fatal(err)
	}
	r.wantMethods(t, 0, forgetest.MethodVerify, forgetest.MethodApply)
	if sent := r.verifySent(t, 0); sent != nil {
		t.Errorf("Verify before the first send got sent %+v, want nil", sent)
	}
	if atSend.State != writes.StateSent || !atSend.Sent.At.Equal(start) {
		t.Errorf("record at the send = %+v, want sent at %v", atSend, start)
	}
	rec := r.record(t, "k1")
	if rec.State != writes.StateSucceeded || rec.Op != op || rec.Project != r.project ||
		rec.Digest == "" || rec.Digest != atSend.Digest || !rec.Sent.At.Equal(start) {
		t.Errorf("record = %+v, want succeeded with the operation, the project and the send time", rec)
	}
	if v, err := r.forge.Verify(r.ctx, r.repo, op, nil); err != nil || !v.Applied {
		t.Errorf("issue closed = %v, %v, want closed", v.Applied, err)
	}
}

// TestWriteSameKeyReturnsFirstResult checks that the same key with the same
// content returns the first outcome without any request.
func TestWriteSameKeyReturnsFirstResult(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	first, err := r.write("k1", fastForwardOp())
	if err != nil {
		t.Fatal(err)
	}
	if first.FastForward.Outcome != external.FastForwardSucceeded {
		t.Fatalf("first outcome = %+v, want succeeded", first)
	}
	r.forge.SetHead(r.repo, "main", "c9")
	n := r.mark()
	again, err := r.write("k1", fastForwardOp())
	if err != nil || again != first {
		t.Errorf("resubmission = %+v, %v, want %+v", again, err, first)
	}
	r.wantMethods(t, n)
}

// TestWriteSameKeyDifferentContent checks that a key reused for other content
// gives ErrMismatch and changes nothing, and that references count by Ref.
func TestWriteSameKeyDifferentContent(t *testing.T) {
	r := newRig(t)
	issue := r.openIssue()
	if _, err := r.write("k1", closeOp(issue)); err != nil {
		t.Fatal(err)
	}
	before := r.record(t, "k1")
	other := ids.New[ids.ProjectID]()
	r.projects.AddProject(external.Project{ID: other, Name: "other", DefaultBranch: "main"}, remote)
	notPlanned := closeOp(issue)
	notPlanned.Reason = external.CloseNotPlanned

	n := r.mark()
	for name, call := range map[string]func() error{
		"other reason": func() error { _, err := r.write("k1", notPlanned); return err },
		"other kind": func() error {
			_, err := r.write("k1", forge.Op{Kind: forge.OpReopenIssue, Issue: issue})
			return err
		},
		"other project": func() error { _, err := r.svc.WriteOp(r.ctx, "k1", other, closeOp(issue)); return err },
	} {
		if err := call(); !errors.Is(err, external.ErrMismatch) {
			t.Errorf("%s: err = %v, want ErrMismatch", name, err)
		}
	}
	r.wantMethods(t, n)
	if after := r.record(t, "k1"); after != before {
		t.Errorf("record = %+v after mismatches, want %+v", after, before)
	}

	sameRef := closeOp(external.IssueRef{Ref: issue.Ref, URL: "https://forge.test/elsewhere"})
	if _, err := r.write("k1", sameRef); err != nil {
		t.Errorf("same ref with another URL: %v, want the first result", err)
	}
}

// TestWriteFailedKeyRetries checks that a key whose send did not take effect
// may be sent again, except for retry-check, which gives ErrNotApplied
// without any request.
func TestWriteFailedKeyRetries(t *testing.T) {
	t.Run("close-issue", func(t *testing.T) {
		r := newRig(t)
		op := closeOp(r.openIssue())
		r.forge.FailNext(forgetest.MethodApply, &external.RejectedError{Text: "closing is not allowed"})
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrRejected) {
			t.Fatalf("err = %v, want ErrRejected", err)
		}
		if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseRejected ||
			!strings.Contains(rec.Text, "closing is not allowed") {
			t.Errorf("record = %+v, want failed as rejected with the forge's words", rec)
		}
		n := r.mark()
		if _, err := r.write("k1", op); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded {
			t.Errorf("record = %+v, want succeeded", rec)
		}
	})

	t.Run("retry-check", func(t *testing.T) {
		r := newRig(t)
		op := retryOp(r.checkRequest(t))
		r.failRetryably("c1")
		r.forge.FailNext(forgetest.MethodApply, fmt.Errorf("%w: no connection", external.ErrUnreachable))
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrUnreachable) {
			t.Fatalf("err = %v, want ErrUnreachable", err)
		}
		n := r.mark()
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrNotApplied) {
			t.Errorf("resubmission err = %v, want ErrNotApplied", err)
		}
		r.wantMethods(t, n)
	})
}

// TestWriteUnknownStaysSent checks that an Apply without definite reply leaves
// the record sent and gives ErrUnknown.
func TestWriteUnknownStaysSent(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
	_, err := r.write("k1", fastForwardOp())
	if !errors.Is(err, external.ErrUnknown) || external.CauseOf(err) != external.CauseUnknown {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
	if n := strings.Count(err.Error(), external.ErrUnknown.Error()); n != 1 {
		t.Errorf("err text %q names the unknown result %d times, want once", err, n)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateSent || !rec.Sent.At.Equal(start) {
		t.Errorf("record = %+v, want sent at %v", rec, start)
	}
}

// TestWriteSentVerifiesBeforeResend checks that a resubmission of a key sent
// without result looks at the forge with the recorded send first: applied
// succeeds without a send, not applied is sent again, and retry-check not
// applied fails with ErrNotApplied for good.
func TestWriteSentVerifiesBeforeResend(t *testing.T) {
	t.Run("applied", func(t *testing.T) {
		r := newRig(t)
		issue := r.openIssue()
		r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		if _, err := r.write("k1", closeOp(issue)); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
		sentRec := r.record(t, "k1")
		r.forge.CloseIssueOutside(r.repo, issue, external.CloseCompleted)
		n := r.mark()
		if _, err := r.write("k1", closeOp(issue)); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if sent := r.verifySent(t, n); sent == nil || *sent != sentRec.Sent {
			t.Errorf("Verify got sent %+v, want %+v", sent, sentRec.Sent)
		}
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded {
			t.Errorf("record = %+v, want succeeded", rec)
		}
	})

	t.Run("not applied", func(t *testing.T) {
		r := newRig(t)
		r.forge.SetHead(r.repo, "main", "c1")
		r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		if _, err := r.write("k1", fastForwardOp()); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
		r.clock.Advance(time.Minute)
		n := r.mark()
		out, err := r.write("k1", fastForwardOp())
		if err != nil || out.FastForward.Outcome != external.FastForwardSucceeded {
			t.Fatalf("resubmission = %+v, %v, want succeeded", out, err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || !rec.Sent.At.Equal(start.Add(time.Minute)) {
			t.Errorf("record = %+v, want succeeded, sent again at %v", rec, start.Add(time.Minute))
		}
	})

	t.Run("retry-check not applied", func(t *testing.T) {
		r := newRig(t)
		op := retryOp(r.checkRequest(t))
		r.failRetryably("c1")
		r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
		n := r.mark()
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrNotApplied) {
			t.Fatalf("resubmission err = %v, want ErrNotApplied", err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseNotApplied {
			t.Errorf("record = %+v, want failed as not applied", rec)
		}
		n = r.mark()
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrNotApplied) {
			t.Errorf("third submission err = %v, want ErrNotApplied", err)
		}
		r.wantMethods(t, n)
	})

	t.Run("retry-check applied", func(t *testing.T) {
		r := newRig(t)
		op := retryOp(r.checkRequest(t))
		r.failRetryably("c1")
		r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
		if _, err := r.forge.Apply(r.ctx, r.repo, op); err != nil {
			t.Fatal(err)
		}
		n := r.mark()
		if _, err := r.write("k1", op); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded {
			t.Errorf("record = %+v, want succeeded", rec)
		}
	})
}

// TestWriteVerifyUnreachableIsUnknown checks that a failed look at a send
// without result leaves the record sent and gives ErrUnknown, while
// ErrNotFound and ErrMismatch from the look fail the record.
func TestWriteVerifyUnreachableIsUnknown(t *testing.T) {
	sentRig := func(t *testing.T) (*rig, forge.Op) {
		t.Helper()
		r := newRig(t)
		op := closeOp(r.openIssue())
		r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
		return r, op
	}

	t.Run("unreachable", func(t *testing.T) {
		r, op := sentRig(t)
		r.forge.FailNext(forgetest.MethodVerify, fmt.Errorf("%w: no connection", external.ErrUnreachable))
		n := r.mark()
		_, err := r.write("k1", op)
		if !errors.Is(err, external.ErrUnknown) || errors.Is(err, external.ErrUnreachable) {
			t.Errorf("err = %v, want ErrUnknown only", err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateSent {
			t.Errorf("record = %+v, want still sent", rec)
		}
	})

	for _, c := range []struct {
		name  string
		err   error
		cause external.Cause
	}{
		{"not found", external.ErrNotFound, external.CauseNotFound},
		{"mismatch", external.ErrMismatch, external.CauseMismatch},
	} {
		t.Run(c.name, func(t *testing.T) {
			r, op := sentRig(t)
			r.forge.FailNext(forgetest.MethodVerify, fmt.Errorf("%w: from the look", c.err))
			if _, err := r.write("k1", op); !errors.Is(err, c.err) {
				t.Errorf("err = %v, want %v", err, c.err)
			}
			if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != c.cause {
				t.Errorf("record = %+v, want failed as %s", rec, c.cause)
			}
		})
	}
}

// TestWriteUnclassifiedErrorIsUnknown checks that an Apply error matching no
// sentinel that says the write did not take effect leaves the record sent and
// gives ErrUnknown.
func TestWriteUnclassifiedErrorIsUnknown(t *testing.T) {
	for name, applyErr := range map[string]error{
		"unclassified": errors.New("unexpected EOF"),
		"cancelled":    context.Canceled,
	} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t)
			r.forge.FailNext(forgetest.MethodApply, applyErr)
			_, err := r.write("k1", closeOp(r.openIssue()))
			if !errors.Is(err, external.ErrUnknown) || !strings.Contains(err.Error(), applyErr.Error()) {
				t.Errorf("err = %v, want ErrUnknown with the forge's text", err)
			}
			if rec := r.record(t, "k1"); rec.State != writes.StateSent {
				t.Errorf("record = %+v, want still sent", rec)
			}
		})
	}
}

// TestWritePutFailureAfterApplyIsUnknown checks that a record that cannot be
// updated after the send gives ErrUnknown and stays sent, so that the
// resubmission verifies instead of sending again, and that a record that
// cannot be committed before the send stops the write.
func TestWritePutFailureAfterApplyIsUnknown(t *testing.T) {
	t.Run("after the send", func(t *testing.T) {
		r := newRig(t)
		op := closeOp(r.openIssue())
		r.hook.setBefore(func() { r.store.FailNext(writestest.MethodPut, errBoom) })
		if _, err := r.write("k1", op); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("err = %v, want ErrUnknown", err)
		}
		if rec := r.record(t, "k1"); rec.State != writes.StateSent {
			t.Fatalf("record = %+v, want still sent", rec)
		}
		r.hook.setBefore(nil)
		n := r.mark()
		if _, err := r.write("k1", op); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded {
			t.Errorf("record = %+v, want succeeded", rec)
		}
	})

	t.Run("before the send", func(t *testing.T) {
		r := newRig(t)
		r.store.FailNext(writestest.MethodPut, errBoom)
		if _, err := r.write("k1", closeOp(r.openIssue())); !errors.Is(err, errBoom) {
			t.Fatalf("err = %v, want the store's error", err)
		}
		r.wantMethods(t, 0, forgetest.MethodVerify)
		r.noRecord(t)
	})
}

// TestWriteCheckedKindsLookFirst checks the look before the first send: a
// required state already there succeeds without a send, a fast-forward whose
// head moved gives head-moved, retry-check records the re-run count it read,
// and a failed look is returned with nothing recorded.
func TestWriteCheckedKindsLookFirst(t *testing.T) {
	t.Run("already closed", func(t *testing.T) {
		r := newRig(t)
		issue := r.openIssue()
		r.forge.CloseIssueOutside(r.repo, issue, external.CloseCompleted)
		if _, err := r.write("k1", closeOp(issue)); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, 0, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || !rec.Sent.At.IsZero() {
			t.Errorf("record = %+v, want succeeded and never sent", rec)
		}
	})

	for _, c := range []struct {
		name, head string
		want       external.FastForwardOutcome
	}{
		{"head at next", "c2", external.FastForwardSucceeded},
		{"head moved", "c7", external.FastForwardHeadMoved},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			r.forge.SetHead(r.repo, "main", c.head)
			out, err := r.write("k1", fastForwardOp())
			if err != nil || out.FastForward.Outcome != c.want {
				t.Errorf("outcome = %+v, %v, want %s", out, err, c.want)
			}
			r.wantMethods(t, 0, forgetest.MethodVerify)
			if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Outcome != out {
				t.Errorf("record = %+v, want succeeded with %+v", rec, out)
			}
		})
	}

	t.Run("retry-check reruns", func(t *testing.T) {
		r := newRig(t)
		op := retryOp(r.checkRequest(t))
		for range 2 {
			r.failRetryably("c1")
			if _, err := r.forge.Apply(r.ctx, r.repo, op); err != nil {
				t.Fatal(err)
			}
		}
		r.failRetryably("c1")
		var atSend writes.Record
		r.hook.setBefore(func() { atSend = r.record(t, "k1") })
		n := r.mark()
		if _, err := r.write("k1", op); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
		if sent := r.verifySent(t, n); sent != nil {
			t.Errorf("Verify before the first send got sent %+v, want nil", sent)
		}
		if atSend.State != writes.StateSent || atSend.Sent.Reruns != 2 {
			t.Errorf("record at the send = %+v, want sent with 2 re-runs", atSend)
		}
	})

	for _, c := range []struct {
		name string
		err  error
	}{
		{"not found", nil},
		{"unreachable", fmt.Errorf("%w: no connection", external.ErrUnreachable)},
	} {
		t.Run("look fails: "+c.name, func(t *testing.T) {
			r := newRig(t)
			issue := external.IssueRef{Ref: "issue-404"}
			want := external.ErrNotFound
			if c.err != nil {
				issue = r.openIssue()
				r.forge.FailNext(forgetest.MethodVerify, c.err)
				want = external.ErrUnreachable
			}
			n := r.mark()
			_, err := r.write("k1", closeOp(issue))
			if !errors.Is(err, want) || errors.Is(err, external.ErrUnknown) {
				t.Errorf("err = %v, want %v", err, want)
			}
			r.wantMethods(t, n, forgetest.MethodVerify)
			r.noRecord(t)
		})
	}
}

// TestWritesDuringPause checks that a write submitted while the gate is
// paused is neither recorded nor sent and gives a *RateLimitError, so that a
// retry-check key stays usable, while a key with a result still returns it.
func TestWritesDuringPause(t *testing.T) {
	r := newRig(t)
	issue := r.openIssue()
	if _, err := r.write("done", closeOp(issue)); err != nil {
		t.Fatal(err)
	}
	req := r.checkRequest(t)
	r.failRetryably("c1")
	resume := start.Add(time.Hour)
	r.gate.SetState(forgeURL, forge.GateState{Mode: forge.GatePaused, ResumeAt: resume})
	n := r.mark()

	_, err := r.write("retry", retryOp(req))
	var rl *external.RateLimitError
	if !errors.As(err, &rl) || !rl.ResumeAt.Equal(resume) || !errors.Is(err, external.ErrRateLimited) {
		t.Fatalf("err = %v, want a *RateLimitError until %v", err, resume)
	}
	if _, err := r.write("done", closeOp(issue)); err != nil {
		t.Errorf("key with a result during the pause: %v, want its result", err)
	}
	r.wantMethods(t, n)
	if recs := r.store.Records(r.ctx); len(recs) != 1 || recs[0].Key != "done" {
		t.Errorf("records = %+v, want only the earlier one", recs)
	}

	r.gate.SetState(forgeURL, forge.GateState{Mode: forge.GateAvailable})
	if _, err := r.write("retry", retryOp(req)); err != nil {
		t.Fatalf("retry-check after the pause: %v", err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
}

// TestWriteSameKeySerialized checks that a second write under a key waits
// for the first and then returns its result without another send.
func TestWriteSameKeySerialized(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	r.hook.setBefore(func() {
		once.Do(func() {
			close(entered)
			<-release
		})
	})
	type result struct {
		out forge.Outcome
		err error
	}
	results := make(chan result, 2)
	submit := func() {
		out, err := r.write("k1", fastForwardOp())
		results <- result{out, err}
	}

	go submit()
	<-entered
	go submit()
	deadline := time.Now().Add(10 * time.Second)
	for r.svc.KeyHolders(tenantA, "k1") < 2 {
		if time.Now().After(deadline) {
			t.Fatal("the second write never waited for the key")
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	for range 2 {
		res := <-results
		if res.err != nil || res.out.FastForward.Outcome != external.FastForwardSucceeded {
			t.Errorf("write = %+v, %v, want succeeded", res.out, res.err)
		}
	}
	r.wantMethods(t, 0, forgetest.MethodVerify, forgetest.MethodApply)
}

// TestWriteFailureTextHasNoToken checks that no failure text stored or
// returned contains a token, and that the returned error keeps its type.
func TestWriteFailureTextHasNoToken(t *testing.T) {
	t.Run("rejected", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodApply, &external.RejectedError{Text: "token " + token + " may not close"})
		_, err := r.write("k1", closeOp(r.openIssue()))
		var re *external.RejectedError
		if !errors.As(err, &re) || strings.Contains(re.Text, token) || !strings.Contains(re.Text, "may not close") {
			t.Fatalf("err = %v, want a *RejectedError without the token", err)
		}
		if strings.Contains(err.Error(), token) {
			t.Errorf("error text %q contains the token", err)
		}
		if rec := r.record(t, "k1"); rec.Failure != external.CauseRejected || strings.Contains(rec.Text, token) {
			t.Errorf("record = %+v, want rejected without the token", rec)
		}
	})

	t.Run("token invalid", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodApply, &external.TokenError{Failure: external.TokenRejected, Text: "refused " + token})
		_, err := r.write("k1", closeOp(r.openIssue()))
		var te *external.TokenError
		if !errors.As(err, &te) || te.Failure != external.TokenRejected || strings.Contains(err.Error(), token) {
			t.Errorf("err = %v, want a *TokenError without the token", err)
		}
		if rec := r.record(t, "k1"); strings.Contains(rec.Text, token) {
			t.Errorf("record text %q contains the token", rec.Text)
		}
	})

	t.Run("unknown", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodApply, errors.New("connection reset for "+token))
		_, err := r.write("k1", closeOp(r.openIssue()))
		if !errors.Is(err, external.ErrUnknown) || strings.Contains(err.Error(), token) {
			t.Errorf("err = %v, want ErrUnknown without the token", err)
		}
	})

	t.Run("look", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodVerify, fmt.Errorf("%w: read with %s", external.ErrUnreachable, token))
		_, err := r.write("k1", closeOp(r.openIssue()))
		if !errors.Is(err, external.ErrUnreachable) || strings.Contains(err.Error(), token) {
			t.Errorf("err = %v, want ErrUnreachable without the token", err)
		}
	})
}

// TestWriteRequiresTenant checks that a context without a tenant gives an
// error matching no sentinel and reaches neither the projects nor the forge.
func TestWriteRequiresTenant(t *testing.T) {
	r := newRig(t)
	op := closeOp(r.openIssue())
	n := r.mark()
	_, err := r.svc.WriteOp(context.Background(), "k1", r.project, op)
	if err == nil || external.CauseOf(err) != external.CauseOther ||
		errors.Is(err, external.ErrInvalid) || errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("err = %v, want an error matching no sentinel", err)
	}
	r.wantMethods(t, n)
	if calls := r.projects.Calls(); len(calls) != 0 {
		t.Errorf("project calls = %+v, want none", calls)
	}
	r.noRecord(t)
}

// TestWriteUnknownOrPendingProject checks that an unknown project and a first
// registration not yet confirmed give ErrProjectNotFound with nothing
// recorded or sent.
func TestWriteUnknownOrPendingProject(t *testing.T) {
	r := newRig(t)
	op := closeOp(r.openIssue())
	pending := ids.New[ids.ProjectID]()
	r.projects.SetRegistration("/srv/pending", external.PendingRegistration{
		Project: pending, Name: "pending", RemoteURL: remote, DefaultBranch: "main", New: true,
	}, nil)
	if _, err := r.projects.Register(r.ctx, "/srv/pending"); err != nil {
		t.Fatal(err)
	}
	n := r.mark()
	for name, project := range map[string]ids.ProjectID{"unknown": ids.New[ids.ProjectID](), "pending": pending} {
		if _, err := r.svc.WriteOp(r.ctx, "k1", project, op); !errors.Is(err, external.ErrProjectNotFound) {
			t.Errorf("%s: err = %v, want ErrProjectNotFound", name, err)
		}
	}
	r.wantMethods(t, n)
	r.noRecord(t)
}

// TestWriteInvalidArguments checks that a malformed key, operation or enum
// value gives ErrInvalid with nothing recorded or sent.
func TestWriteInvalidArguments(t *testing.T) {
	r := newRig(t)
	issue := r.openIssue()
	withBranch := closeOp(issue)
	withBranch.Branch = "main"
	n := r.mark()
	for _, c := range []struct {
		name string
		key  ids.IdempotencyKey
		op   forge.Op
	}{
		{"empty key", "", closeOp(issue)},
		{"blank in key", "k 1", closeOp(issue)},
		{"unknown kind", "k1", forge.Op{Kind: "merge", Branch: "main"}},
		{"missing field", "k1", forge.Op{Kind: forge.OpCloseIssue, Issue: issue}},
		{"unused field", "k1", withBranch},
		{"unknown reason", "k1", forge.Op{Kind: forge.OpCloseIssue, Issue: issue, Reason: "wontfix"}},
	} {
		if _, err := r.write(c.key, c.op); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", c.name, err)
		}
	}
	r.wantMethods(t, n)
	r.noRecord(t)
}

// TestNewRequiresDependencies checks that New names each missing dependency.
func TestNewRequiresDependencies(t *testing.T) {
	r := newRig(t)
	for _, c := range []struct {
		name   string
		adjust func(*writes.Options)
	}{
		{"Store", func(o *writes.Options) { o.Store = nil }},
		{"Projects", func(o *writes.Options) { o.Projects = nil }},
		{"Forges", func(o *writes.Options) { o.Forges = nil }},
		{"Forges[1]", func(o *writes.Options) { o.Forges = append(o.Forges, nil) }},
		{"Gate", func(o *writes.Options) { o.Gate = nil }},
		{"Clock", func(o *writes.Options) { o.Clock = nil }},
	} {
		o := r.options()
		c.adjust(&o)
		if _, err := writes.New(o); err == nil || !strings.Contains(err.Error(), c.name) {
			t.Errorf("New without %s: err = %v, want one naming it", c.name, err)
		}
	}
	if _, err := writes.New(r.options()); err != nil {
		t.Errorf("New with every dependency: %v", err)
	}
}
