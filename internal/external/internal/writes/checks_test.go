package writes_test

import (
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
)

// startCheck starts a check of task/x at head against main.
func (r *rig) startCheck(key ids.IdempotencyKey, head string) (external.CheckRequestRef, error) {
	return r.svc.StartCheck(r.ctx, key, r.project, "task/x", head, "main")
}

// reruns returns the re-run count of req on the forge.
func (r *rig) reruns(t *testing.T, req external.CheckRequestRef) int {
	t.Helper()
	v, err := r.forge.Verify(r.ctx, r.repo, retryOp(req), nil)
	if err != nil {
		t.Fatal(err)
	}
	return v.Reruns
}

// tipBranch and tipHead are the target branch and its tip that the
// retry-branch-check tests retry.
const tipBranch, tipHead = "main", "t1"

// failRetryably sets a failed conclusion on head with a check that can be
// re-run.
func (r *rig) failRetryably(head string) {
	r.forge.SetConclusion(r.repo, head, external.Conclusion{
		State:    external.ConclusionFailed,
		Evidence: []external.Evidence{{Check: "build", Retryable: true}},
	})
}

// retryTip retries the checks of tipHead on tipBranch under key.
func (r *rig) retryTip(key ids.IdempotencyKey) error {
	return r.svc.RetryBranchCheck(r.ctx, key, r.project, tipBranch, tipHead)
}

// tipReruns returns the re-run count of tipHead on tipBranch on the forge.
func (r *rig) tipReruns() int { return r.forge.BranchReruns(r.repo, tipBranch, tipHead) }

func tipOp() forge.Op {
	return forge.Op{Kind: forge.OpRetryBranchCheck, Branch: tipBranch, Head: tipHead}
}

// TestStartCheckSameBranchNewKey checks that the same branch yields the same
// check request under a new key, and that nothing is looked at before a send.
func TestStartCheckSameBranchNewKey(t *testing.T) {
	r := newRig(t)
	first, err := r.startCheck("k1", "c1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := r.startCheck("k2", "c1")
	if err != nil || second != first {
		t.Fatalf("StartCheck under k2 = %+v, %v, want %+v", second, err, first)
	}
	r.wantMethods(t, 0, forgetest.MethodApply, forgetest.MethodApply)
	for _, k := range []ids.IdempotencyKey{"k1", "k2"} {
		if rec := r.record(t, k); rec.State != writes.StateSucceeded || rec.Outcome.Request != first {
			t.Errorf("record %s = %+v, want succeeded with %+v", k, rec, first)
		}
	}
	other, err := r.svc.StartCheck(r.ctx, "k3", r.project, "task/y", "c1", "main")
	if err != nil || other == first {
		t.Errorf("StartCheck of another branch = %+v, %v, want a new request", other, err)
	}
}

// TestStartCheckMismatch checks that an existing request of the branch at
// another head gives ErrMismatch and a failed record, whether the send or the
// look at a send without result finds it.
func TestStartCheckMismatch(t *testing.T) {
	t.Run("send", func(t *testing.T) {
		r := newRig(t)
		if _, err := r.startCheck("k1", "c1"); err != nil {
			t.Fatal(err)
		}
		if _, err := r.startCheck("k2", "c2"); !errors.Is(err, external.ErrMismatch) {
			t.Fatalf("StartCheck at another head = %v, want ErrMismatch", err)
		}
		if rec := r.record(t, "k2"); rec.State != writes.StateFailed || rec.Failure != external.CauseMismatch {
			t.Errorf("record k2 = %+v, want failed as mismatch", rec)
		}
	})

	t.Run("look after a send without result", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodApply, unknownErr("no reply"))
		if _, err := r.startCheck("k1", "c2"); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("StartCheck = %v, want ErrUnknown", err)
		}
		r.checkRequest(t)
		n := r.mark()
		if _, err := r.startCheck("k1", "c2"); !errors.Is(err, external.ErrMismatch) {
			t.Fatalf("resubmission = %v, want ErrMismatch", err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseMismatch {
			t.Errorf("record k1 = %+v, want failed as mismatch", rec)
		}
	})
}

// TestStartCheckRecordsTarget checks that StartCheck records its target branch
// before the send, also when the send fails or the gate is paused, and records
// nothing for invalid arguments or an unknown project.
func TestStartCheckRecordsTarget(t *testing.T) {
	r := newRig(t)
	var atSend []string
	r.hook.setBefore(func() { atSend = r.store.TargetBranches(r.ctx, r.project) })
	if _, err := r.startCheck("k1", "c1"); err != nil {
		t.Fatal(err)
	}
	r.hook.setBefore(nil)
	if !slices.Equal(atSend, []string{"main"}) {
		t.Errorf("target branches at the send = %v, want [main]", atSend)
	}

	r.forge.FailNext(forgetest.MethodApply, &external.RejectedError{Text: "refused"})
	if _, err := r.svc.StartCheck(r.ctx, "k2", r.project, "task/y", "c1", "release"); !errors.Is(err, external.ErrRejected) {
		t.Errorf("StartCheck refused = %v, want ErrRejected", err)
	}
	r.gate.SetState(forgeURL, forge.GateState{Mode: forge.GatePaused, ResumeAt: start.Add(time.Hour)})
	if _, err := r.svc.StartCheck(r.ctx, "k3", r.project, "task/z", "c1", "next"); !errors.Is(err, external.ErrRateLimited) {
		t.Errorf("StartCheck during the pause = %v, want ErrRateLimited", err)
	}
	r.gate.SetState(forgeURL, forge.GateState{Mode: forge.GateAvailable})

	if _, err := r.svc.StartCheck(r.ctx, "k4", r.project, "", "c1", "invalid"); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("StartCheck without a branch = %v, want ErrInvalid", err)
	}
	unknown := ids.New[ids.ProjectID]()
	if _, err := r.svc.StartCheck(r.ctx, "k5", unknown, "task/w", "c1", "main"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("StartCheck in an unknown project = %v, want ErrProjectNotFound", err)
	}
	if got, want := r.store.TargetBranches(r.ctx, r.project), []string{"main", "next", "release"}; !slices.Equal(got, want) {
		t.Errorf("target branches = %v, want %v", got, want)
	}
	if got := r.store.TargetBranches(r.ctx, unknown); len(got) != 0 {
		t.Errorf("target branches of the unknown project = %v, want none", got)
	}
}

// TestConcurrentStartCheckSerialized checks that concurrent StartCheck calls
// for one branch under different keys send one at a time and all return the
// same request.
func TestConcurrentStartCheckSerialized(t *testing.T) {
	r := newRig(t)
	entered, release := make(chan struct{}), make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	defer free()
	var first sync.Once
	var inFlight, overlaps atomic.Int32
	r.hook.setBefore(func() {
		if inFlight.Add(1) > 1 {
			overlaps.Add(1)
		}
		first.Do(func() {
			close(entered)
			<-release
		})
		inFlight.Add(-1)
	})
	const n = 8
	got := make([]external.CheckRequestRef, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := func(i int) {
		wg.Go(func() {
			got[i], errs[i] = r.startCheck(ids.IdempotencyKey(fmt.Sprintf("k%d", i)), "c1")
		})
	}
	start(0)
	<-entered
	for i := 1; i < n; i++ {
		start(i)
	}
	deadline := time.Now().Add(10 * time.Second)
	for r.svc.BranchHolders(tenantA, r.project, "task/x") < n {
		if time.Now().After(deadline) {
			t.Fatal("the other calls never waited for the branch held by the first send")
		}
		runtime.Gosched()
	}
	free()
	wg.Wait()
	for i := range n {
		if errs[i] != nil || got[i] != got[0] {
			t.Errorf("call %d = %+v, %v, want %+v", i, got[i], errs[i], got[0])
		}
	}
	if c := overlaps.Load(); c != 0 {
		t.Errorf("%d start-check sends overlapped another for the same branch, want none", c)
	}
	if c := r.applies(forge.OpStartCheck); c != n {
		t.Errorf("start-check sends = %d, want one per key (%d)", c, n)
	}
}

// TestRetryCheckNeverTwice checks that a retry-check key sends at most once:
// after a success, after a failed send and after a send without result that
// took effect, the same key sends nothing again.
func TestRetryCheckNeverTwice(t *testing.T) {
	t.Run("succeeded", func(t *testing.T) {
		r := newRig(t)
		req := r.checkRequest(t)
		r.failRetryably("c1")
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); err != nil {
			t.Fatal(err)
		}
		n := r.mark()
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); err != nil {
			t.Errorf("resubmission = %v, want nil", err)
		}
		r.wantMethods(t, n)
		if c := r.reruns(t, req); c != 1 {
			t.Errorf("re-runs = %d, want 1", c)
		}
	})

	t.Run("failed", func(t *testing.T) {
		r := newRig(t)
		req := r.checkRequest(t)
		r.failRetryably("c1")
		r.forge.FailNext(forgetest.MethodApply, fmt.Errorf("%w: connection reset", external.ErrUnreachable))
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); !errors.Is(err, external.ErrUnreachable) {
			t.Fatalf("RetryCheck = %v, want ErrUnreachable", err)
		}
		n := r.mark()
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); !errors.Is(err, external.ErrNotApplied) {
			t.Errorf("resubmission = %v, want ErrNotApplied", err)
		}
		r.wantMethods(t, n)
		if c := r.applies(forge.OpRetryCheck); c != 1 {
			t.Errorf("retry-check sends = %d, want 1", c)
		}
	})

	t.Run("sent and took effect", func(t *testing.T) {
		r := newRig(t)
		req := r.checkRequest(t)
		r.failRetryably("c1")
		r.hook.setBefore(func() {
			if _, err := r.forge.Apply(r.ctx, r.repo, retryOp(req)); err != nil {
				t.Error(err)
			}
			r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		})
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("RetryCheck = %v, want ErrUnknown", err)
		}
		r.hook.setBefore(nil)
		n := r.mark()
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); err != nil {
			t.Fatalf("resubmission = %v, want nil", err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		n = r.mark()
		if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); err != nil {
			t.Errorf("third submission = %v, want nil", err)
		}
		r.wantMethods(t, n)
		if c := r.reruns(t, req); c != 1 {
			t.Errorf("re-runs = %d, want 1", c)
		}
	})
}

// TestRetryCheckRecordsRerunsBeforeSend checks that the re-run count read
// before the first send is committed with the sent record and kept after the
// success.
func TestRetryCheckRecordsRerunsBeforeSend(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	for range 2 {
		r.failRetryably("c1")
		if _, err := r.forge.Apply(r.ctx, r.repo, retryOp(req)); err != nil {
			t.Fatal(err)
		}
	}
	r.failRetryably("c1")
	var atSend writes.Record
	r.hook.setBefore(func() { atSend = r.record(t, "k1") })
	n := r.mark()
	if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); err != nil {
		t.Fatal(err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
	if sent := r.verifySent(t, n); sent != nil {
		t.Errorf("Verify before the first send got sent %+v, want nil", sent)
	}
	if atSend.State != writes.StateSent || atSend.Sent.Reruns != 2 || !atSend.Sent.At.Equal(start) {
		t.Errorf("record at the send = %+v, want sent at %v with 2 re-runs", atSend, start)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Sent.Reruns != 2 {
		t.Errorf("record = %+v, want succeeded with 2 re-runs", rec)
	}
}

// TestRetryCheckNotApplied checks that a resubmission whose send without
// result left the re-run count as it was gives ErrNotApplied without a second
// send, for good, while a new key sends.
func TestRetryCheckNotApplied(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	r.failRetryably("c1")
	r.forge.FailNext(forgetest.MethodApply, unknownErr("no reply"))
	if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); !errors.Is(err, external.ErrUnknown) {
		t.Fatalf("RetryCheck = %v, want ErrUnknown", err)
	}
	n := r.mark()
	err := r.svc.RetryCheck(r.ctx, "k1", r.project, req)
	if !errors.Is(err, external.ErrNotApplied) || external.CauseOf(err) != external.CauseNotApplied {
		t.Fatalf("resubmission = %v, want ErrNotApplied", err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify)
	if sent := r.verifySent(t, n); sent == nil || sent.Reruns != 0 {
		t.Errorf("Verify got sent %+v, want the send with 0 re-runs", sent)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseNotApplied {
		t.Errorf("record = %+v, want failed as not applied", rec)
	}
	n = r.mark()
	if err := r.svc.RetryCheck(r.ctx, "k1", r.project, req); !errors.Is(err, external.ErrNotApplied) {
		t.Errorf("third submission = %v, want ErrNotApplied", err)
	}
	r.wantMethods(t, n)
	if err := r.svc.RetryCheck(r.ctx, "k2", r.project, req); err != nil {
		t.Fatalf("RetryCheck under a new key = %v", err)
	}
	if c := r.applies(forge.OpRetryCheck); c != 2 {
		t.Errorf("retry-check sends = %d, want 2 (the lost one and the new key's)", c)
	}
}

// TestRetryCheckNothingToRerun checks that a retry-check with no failed check
// left to re-run on the request's head succeeds without a send.
func TestRetryCheckNothingToRerun(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	testNothingToRerun(t, r, "c1", retryOp(req), func(key ids.IdempotencyKey) error {
		return r.svc.RetryCheck(r.ctx, key, r.project, req)
	})
}

// TestRetryBranchCheckNothingToRerun checks that a retry-branch-check with no
// failed check left to re-run on the tip succeeds without a send.
func TestRetryBranchCheckNothingToRerun(t *testing.T) {
	r := newRig(t)
	testNothingToRerun(t, r, tipHead, tipOp(), r.retryTip)
}

// testNothingToRerun checks that retry, which sends op, returns nil without a
// send and records success with no send time when no check on head is left
// to re-run; that the same key then returns nil without reading the forge;
// that a new key after a re-run started sends nothing; and that a re-run
// started by someone else between the look and the send also succeeds.
func testNothingToRerun(t *testing.T, r *rig, head string, op forge.Op, retry func(ids.IdempotencyKey) error) {
	t.Helper()
	n := r.mark()
	if err := retry("k1"); err != nil {
		t.Fatalf("retry with nothing failed = %v, want nil", err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify)
	if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || !rec.Sent.At.IsZero() {
		t.Errorf("record k1 = %+v, want succeeded and never sent", rec)
	}
	n = r.mark()
	if err := retry("k1"); err != nil {
		t.Errorf("resubmission = %v, want nil", err)
	}
	r.wantMethods(t, n)

	r.failRetryably(head)
	if err := retry("k2"); err != nil {
		t.Fatal(err)
	}
	n = r.mark()
	if err := retry("k3"); err != nil {
		t.Errorf("new key after the re-run started = %v, want nil", err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify)

	r.failRetryably(head)
	r.hook.setBefore(func() {
		if _, err := r.forge.Apply(r.ctx, r.repo, op); err != nil {
			t.Error(err)
		}
	})
	if err := retry("k4"); err != nil {
		t.Errorf("retry re-run by someone else before the send = %v, want nil", err)
	}
	r.hook.setBefore(nil)
	if rec := r.record(t, "k4"); rec.State != writes.StateSucceeded {
		t.Errorf("record k4 = %+v, want succeeded", rec)
	}
	if v, err := r.forge.Verify(r.ctx, r.repo, op, nil); err != nil || v.Reruns != 2 {
		t.Errorf("re-runs = %d, %v, want 2 (k2's and the one before k4's send)", v.Reruns, err)
	}
}

// TestRetryBranchCheckNeverTwice checks that a retry-branch-check key sends at
// most once: after a success, after a failed send and after a send without
// result that took effect, the same key sends nothing again. The branch is
// not recorded as a target branch.
func TestRetryBranchCheckNeverTwice(t *testing.T) {
	t.Run("succeeded", func(t *testing.T) {
		r := newRig(t)
		r.failRetryably(tipHead)
		if err := r.retryTip("k1"); err != nil {
			t.Fatal(err)
		}
		n := r.mark()
		if err := r.retryTip("k1"); err != nil {
			t.Errorf("resubmission = %v, want nil", err)
		}
		r.wantMethods(t, n)
		if c := r.tipReruns(); c != 1 {
			t.Errorf("re-runs = %d, want 1", c)
		}
		if got := r.store.TargetBranches(r.ctx, r.project); len(got) != 0 {
			t.Errorf("target branches = %v, want none", got)
		}
	})

	t.Run("failed", func(t *testing.T) {
		r := newRig(t)
		r.failRetryably(tipHead)
		r.forge.FailNext(forgetest.MethodApply, fmt.Errorf("%w: connection reset", external.ErrUnreachable))
		if err := r.retryTip("k1"); !errors.Is(err, external.ErrUnreachable) {
			t.Fatalf("RetryBranchCheck = %v, want ErrUnreachable", err)
		}
		n := r.mark()
		if err := r.retryTip("k1"); !errors.Is(err, external.ErrNotApplied) {
			t.Errorf("resubmission = %v, want ErrNotApplied", err)
		}
		r.wantMethods(t, n)
		if c := r.applies(forge.OpRetryBranchCheck); c != 1 {
			t.Errorf("retry-branch-check sends = %d, want 1", c)
		}
	})

	t.Run("sent and took effect", func(t *testing.T) {
		r := newRig(t)
		r.failRetryably(tipHead)
		r.hook.setBefore(func() {
			if _, err := r.forge.Apply(r.ctx, r.repo, tipOp()); err != nil {
				t.Error(err)
			}
			r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
		})
		if err := r.retryTip("k1"); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("RetryBranchCheck = %v, want ErrUnknown", err)
		}
		r.hook.setBefore(nil)
		n := r.mark()
		if err := r.retryTip("k1"); err != nil {
			t.Fatalf("resubmission = %v, want nil", err)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		n = r.mark()
		if err := r.retryTip("k1"); err != nil {
			t.Errorf("third submission = %v, want nil", err)
		}
		r.wantMethods(t, n)
		if c := r.tipReruns(); c != 1 {
			t.Errorf("re-runs = %d, want 1", c)
		}
	})
}

// TestRetryBranchCheckRecordsRerunsBeforeSend checks that the re-run count
// read before the first send is committed with the sent record and kept after
// the success.
func TestRetryBranchCheckRecordsRerunsBeforeSend(t *testing.T) {
	r := newRig(t)
	for range 2 {
		r.failRetryably(tipHead)
		if _, err := r.forge.Apply(r.ctx, r.repo, tipOp()); err != nil {
			t.Fatal(err)
		}
	}
	r.failRetryably(tipHead)
	var atSend writes.Record
	r.hook.setBefore(func() { atSend = r.record(t, "k1") })
	n := r.mark()
	if err := r.retryTip("k1"); err != nil {
		t.Fatal(err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
	if sent := r.verifySent(t, n); sent != nil {
		t.Errorf("Verify before the first send got sent %+v, want nil", sent)
	}
	if atSend.State != writes.StateSent || atSend.Sent.Reruns != 2 || !atSend.Sent.At.Equal(start) {
		t.Errorf("record at the send = %+v, want sent at %v with 2 re-runs", atSend, start)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Sent.Reruns != 2 || r.tipReruns() != 3 {
		t.Errorf("record = %+v with %d re-runs on the forge, want succeeded with 2 recorded and 3 on the forge", rec, r.tipReruns())
	}
}

// TestRetryBranchCheckNotApplied checks that a resubmission whose send without
// result left the re-run count as it was gives ErrNotApplied without a second
// send, for good, while a new key sends.
func TestRetryBranchCheckNotApplied(t *testing.T) {
	r := newRig(t)
	r.failRetryably(tipHead)
	r.forge.FailNext(forgetest.MethodApply, unknownErr("no reply"))
	if err := r.retryTip("k1"); !errors.Is(err, external.ErrUnknown) {
		t.Fatalf("RetryBranchCheck = %v, want ErrUnknown", err)
	}
	n := r.mark()
	err := r.retryTip("k1")
	if !errors.Is(err, external.ErrNotApplied) || external.CauseOf(err) != external.CauseNotApplied {
		t.Fatalf("resubmission = %v, want ErrNotApplied", err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify)
	if sent := r.verifySent(t, n); sent == nil || sent.Reruns != 0 {
		t.Errorf("Verify got sent %+v, want the send with 0 re-runs", sent)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseNotApplied {
		t.Errorf("record = %+v, want failed as not applied", rec)
	}
	n = r.mark()
	if err := r.retryTip("k1"); !errors.Is(err, external.ErrNotApplied) {
		t.Errorf("third submission = %v, want ErrNotApplied", err)
	}
	r.wantMethods(t, n)
	if err := r.retryTip("k2"); err != nil {
		t.Fatalf("RetryBranchCheck under a new key = %v", err)
	}
	if c := r.tipReruns(); c != 1 {
		t.Errorf("re-runs = %d, want 1 (the new key's)", c)
	}
}

// TestRetryBranchCheckRejectedSpendsKey checks that a refused send gives
// ErrRejected with the forge's words and spends the key: the same key then
// gives ErrNotApplied without any request.
func TestRetryBranchCheckRejectedSpendsKey(t *testing.T) {
	r := newRig(t)
	r.failRetryably(tipHead)
	const words = "This workflow run cannot be retried"
	r.forge.FailNext(forgetest.MethodApply, &external.RejectedError{Text: words})
	var re *external.RejectedError
	if err := r.retryTip("k1"); !errors.As(err, &re) || re.Text != words || !errors.Is(err, external.ErrRejected) {
		t.Fatalf("RetryBranchCheck = %v, want ErrRejected with the forge's words", err)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseRejected {
		t.Errorf("record = %+v, want failed as rejected", rec)
	}
	n := r.mark()
	if err := r.retryTip("k1"); !errors.Is(err, external.ErrNotApplied) {
		t.Errorf("resubmission = %v, want ErrNotApplied", err)
	}
	r.wantMethods(t, n)
}

// TestRetryBranchCheckDuringPause checks that a retry while the gate is paused
// gives a *RateLimitError with nothing read or recorded, and that the same key
// sends once after the pause.
func TestRetryBranchCheckDuringPause(t *testing.T) {
	r := newRig(t)
	r.failRetryably(tipHead)
	resume := start.Add(time.Hour)
	r.gate.SetState(forgeURL, forge.GateState{Mode: forge.GatePaused, ResumeAt: resume})
	n := r.mark()
	var rl *external.RateLimitError
	if err := r.retryTip("k1"); !errors.As(err, &rl) || !rl.ResumeAt.Equal(resume) {
		t.Fatalf("RetryBranchCheck during the pause = %v, want a *RateLimitError until %v", err, resume)
	}
	r.wantMethods(t, n)
	r.noRecord(t)
	r.gate.SetState(forgeURL, forge.GateState{Mode: forge.GateAvailable})
	if err := r.retryTip("k1"); err != nil {
		t.Fatalf("RetryBranchCheck after the pause = %v", err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify, forgetest.MethodApply)
	if c := r.tipReruns(); c != 1 {
		t.Errorf("re-runs = %d, want 1", c)
	}
}

// TestRetryBranchCheckInvalid checks that an empty branch or head gives
// ErrInvalid, and an unknown project or a first registration not yet
// confirmed gives ErrProjectNotFound, each with nothing read or recorded.
func TestRetryBranchCheckInvalid(t *testing.T) {
	r := newRig(t)
	pending := ids.New[ids.ProjectID]()
	r.projects.SetRegistration("/srv/pending", external.PendingRegistration{
		Project: pending, Name: "pending", RemoteURL: remote, DefaultBranch: "main", New: true,
	}, nil)
	if _, err := r.projects.Register(r.ctx, "/srv/pending"); err != nil {
		t.Fatal(err)
	}
	n := r.mark()
	for _, c := range []struct {
		name         string
		project      ids.ProjectID
		branch, head string
		want         error
	}{
		{"empty branch", r.project, "", tipHead, external.ErrInvalid},
		{"empty head", r.project, tipBranch, "", external.ErrInvalid},
		{"unknown project", ids.New[ids.ProjectID](), tipBranch, tipHead, external.ErrProjectNotFound},
		{"pending first registration", pending, tipBranch, tipHead, external.ErrProjectNotFound},
	} {
		if err := r.svc.RetryBranchCheck(r.ctx, "k1", c.project, c.branch, c.head); !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want %v", c.name, err, c.want)
		}
	}
	r.wantMethods(t, n)
	r.noRecord(t)
}

// TestCancelAndCloseRequestAlreadyInState checks that cancelling checks and
// closing a request send nothing when the request is already in the required
// state.
func TestCancelAndCloseRequestAlreadyInState(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	for _, k := range []ids.IdempotencyKey{"k1", "k2"} {
		if err := r.svc.CancelCheck(r.ctx, k, r.project, req); err != nil {
			t.Fatal(err)
		}
	}
	if c := r.applies(forge.OpCancelCheck); c != 1 {
		t.Errorf("cancel sends = %d, want 1", c)
	}
	if rec := r.record(t, "k2"); rec.State != writes.StateSucceeded || !rec.Sent.At.IsZero() {
		t.Errorf("record k2 = %+v, want succeeded and never sent", rec)
	}

	r.forge.SetRequestOpen(r.repo, req, false)
	n := r.mark()
	if err := r.svc.CloseCheckRequest(r.ctx, "k3", r.project, req); err != nil {
		t.Fatal(err)
	}
	r.wantMethods(t, n, forgetest.MethodVerify)
	if rec := r.record(t, "k3"); rec.State != writes.StateSucceeded || !rec.Sent.At.IsZero() {
		t.Errorf("record k3 = %+v, want succeeded and never sent", rec)
	}
	r.forge.SetRequestOpen(r.repo, req, true)
	for _, k := range []ids.IdempotencyKey{"k4", "k5"} {
		if err := r.svc.CloseCheckRequest(r.ctx, k, r.project, req); err != nil {
			t.Fatal(err)
		}
	}
	if c := r.applies(forge.OpCloseCheckRequest); c != 1 {
		t.Errorf("close-request sends = %d, want 1", c)
	}
}
