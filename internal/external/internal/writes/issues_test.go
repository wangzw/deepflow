package writes_test

import (
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
)

func (r *rig) applies(kind forge.OpKind) int {
	n := 0
	for _, c := range r.forge.Calls() {
		if c.Method != forgetest.MethodApply || len(c.Args) == 0 {
			continue
		}
		if op, ok := c.Args[0].(forge.Op); ok && op.Kind == kind {
			n++
		}
	}
	return n
}

// openWithLostReply makes the next open-issue under key take effect on the
// forge while its reply is lost, and returns the issue the forge opened.
func (r *rig) openWithLostReply(t *testing.T, key ids.IdempotencyKey, item ids.ItemID) external.IssueRef {
	t.Helper()
	var opened external.IssueRef
	r.hook.setBefore(func() {
		out, err := r.forge.Apply(r.ctx, r.repo, forge.Op{Kind: forge.OpOpenIssue, Item: item, Title: "t"})
		if err != nil {
			t.Error(err)
		}
		opened = out.Issue
		r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
	})
	defer r.hook.setBefore(nil)
	if _, err := r.svc.OpenIssue(r.ctx, key, r.project, item, "t", ""); !errors.Is(err, external.ErrUnknown) {
		t.Fatalf("OpenIssue = %v, want ErrUnknown", err)
	}
	return opened
}

// TestOpenIssueSameItemNewKey checks that the same item yields the same issue
// under a new key, without a request.
func TestOpenIssueSameItemNewKey(t *testing.T) {
	r := newRig(t)
	first, err := r.svc.OpenIssue(r.ctx, "k1", r.project, "item-1", "t", "b")
	if err != nil {
		t.Fatal(err)
	}
	n := r.mark()
	second, err := r.svc.OpenIssue(r.ctx, "k2", r.project, "item-1", "other title", "b")
	if err != nil || second != first {
		t.Fatalf("OpenIssue under k2 = %+v, %v, want %+v", second, err, first)
	}
	r.wantMethods(t, n)
	if rec := r.record(t, "k2"); rec.State != writes.StateSucceeded || rec.Outcome.Issue != first {
		t.Errorf("record k2 = %+v, want succeeded with %+v", rec, first)
	}
	other, err := r.svc.OpenIssue(r.ctx, "k3", r.project, "item-2", "t", "")
	if err != nil || other == first {
		t.Errorf("OpenIssue of another item = %+v, %v, want a new issue", other, err)
	}
}

// TestOpenIssueRecordsIssueRow checks that a succeeded open-issue records the
// item's issue row as open.
func TestOpenIssueRecordsIssueRow(t *testing.T) {
	r := newRig(t)
	ref, err := r.svc.OpenIssue(r.ctx, "k1", r.project, "item-1", "t", "")
	if err != nil {
		t.Fatal(err)
	}
	rows := r.store.Issues(r.ctx, r.project)
	if len(rows) != 1 || rows[0].Item != "item-1" || rows[0].Issue != ref || !rows[0].Open {
		t.Errorf("issue rows = %+v, want one open row of item-1 with %+v", rows, ref)
	}
}

// TestWalkthroughOpenIssueAfterRestart checks design walkthrough rows 1 to 3:
// the forge opened the issue, the reply was lost, and after a restart the same
// key finds the issue by its marker and records it.
func TestWalkthroughOpenIssueAfterRestart(t *testing.T) {
	r := newRig(t)
	opened := r.openWithLostReply(t, "k1", "item-1")
	if rec := r.record(t, "k1"); rec.State != writes.StateSent {
		t.Fatalf("record = %+v, want sent", rec)
	}
	restarted, err := writes.New(r.options())
	if err != nil {
		t.Fatal(err)
	}
	r.clock.Advance(time.Minute)
	n := r.mark()
	got, err := restarted.OpenIssue(r.ctx, "k1", r.project, "item-1", "t", "")
	if err != nil || got != opened {
		t.Fatalf("OpenIssue after restart = %+v, %v, want %+v", got, err, opened)
	}
	r.wantMethods(t, n, forgetest.MethodVerify)
	if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Outcome.Issue != opened {
		t.Errorf("record = %+v, want succeeded with %+v", rec, opened)
	}
	if rows := r.store.Issues(r.ctx, r.project); len(rows) != 1 || rows[0].Issue != opened || !rows[0].Open {
		t.Errorf("issue rows = %+v, want one open row with %+v", rows, opened)
	}
}

// TestOpenIssueNewKeyVerifiesPendingKey checks that an open-issue under a new
// key first verifies an earlier key of the item that was sent without result.
func TestOpenIssueNewKeyVerifiesPendingKey(t *testing.T) {
	t.Run("applied", func(t *testing.T) {
		r := newRig(t)
		opened := r.openWithLostReply(t, "k1", "item-1")
		r.clock.Advance(time.Minute)
		n := r.mark()
		got, err := r.svc.OpenIssue(r.ctx, "k2", r.project, "item-1", "t", "")
		if err != nil || got != opened {
			t.Fatalf("OpenIssue under k2 = %+v, %v, want %+v", got, err, opened)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
		if sent := r.verifySent(t, n); sent == nil || sent.At != start {
			t.Errorf("Verify got sent %+v, want the send of k1 at %v", sent, start)
		}
		for _, k := range []ids.IdempotencyKey{"k1", "k2"} {
			if rec := r.record(t, k); rec.State != writes.StateSucceeded || rec.Outcome.Issue != opened {
				t.Errorf("record %s = %+v, want succeeded with %+v", k, rec, opened)
			}
		}
		if rows := r.store.Issues(r.ctx, r.project); len(rows) != 1 || rows[0].Issue != opened {
			t.Errorf("issue rows = %+v, want one with %+v", rows, opened)
		}
	})

	t.Run("not applied", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodApply, unknownErr("no reply"))
		if _, err := r.svc.OpenIssue(r.ctx, "k1", r.project, "item-1", "t", ""); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("OpenIssue under k1 = %v, want ErrUnknown", err)
		}
		r.clock.Advance(time.Minute)
		got, err := r.svc.OpenIssue(r.ctx, "k2", r.project, "item-1", "t", "")
		if err != nil || got == (external.IssueRef{}) {
			t.Fatalf("OpenIssue under k2 = %+v, %v, want a new issue", got, err)
		}
		if rec := r.record(t, "k1"); rec.State != writes.StateFailed || rec.Failure != external.CauseNotApplied {
			t.Errorf("record k1 = %+v, want failed as not applied", rec)
		}
		if rec := r.record(t, "k2"); rec.State != writes.StateSucceeded || rec.Outcome.Issue != got {
			t.Errorf("record k2 = %+v, want succeeded with %+v", rec, got)
		}
		if n := r.applies(forge.OpOpenIssue); n != 2 {
			t.Errorf("open-issue sends = %d, want 2", n)
		}
	})

	t.Run("verify error", func(t *testing.T) {
		r := newRig(t)
		r.forge.FailNext(forgetest.MethodApply, unknownErr("no reply"))
		if _, err := r.svc.OpenIssue(r.ctx, "k1", r.project, "item-1", "t", ""); !errors.Is(err, external.ErrUnknown) {
			t.Fatalf("OpenIssue under k1 = %v, want ErrUnknown", err)
		}
		r.clock.Advance(time.Minute)
		r.forge.FailNext(forgetest.MethodVerify, fmt.Errorf("%w: down", external.ErrUnreachable))
		n := r.mark()
		_, err := r.svc.OpenIssue(r.ctx, "k2", r.project, "item-1", "t", "")
		if !errors.Is(err, external.ErrUnknown) || errors.Is(err, external.ErrUnreachable) {
			t.Fatalf("OpenIssue under k2 = %v, want only ErrUnknown", err)
		}
		if _, ok, _ := r.store.Record(r.ctx, "k2"); ok {
			t.Error("k2 has a record, want none")
		}
		if rec := r.record(t, "k1"); rec.State != writes.StateSent {
			t.Errorf("record k1 = %+v, want still sent", rec)
		}
		r.wantMethods(t, n, forgetest.MethodVerify)
	})
}

// TestOpenIssueSecondIssueWhenListLags checks that an issue still missing from
// the forge's list after the lookup wait leads to a second issue, and that the
// second one is recorded.
func TestOpenIssueSecondIssueWhenListLags(t *testing.T) {
	r := newRig(t)
	r.forge.SetListDelay(time.Hour)
	first := r.openWithLostReply(t, "k1", "item-1")
	r.clock.Advance(time.Minute)
	got, err := r.svc.OpenIssue(r.ctx, "k1", r.project, "item-1", "t", "")
	if err != nil {
		t.Fatal(err)
	}
	if got == first || got == (external.IssueRef{}) {
		t.Fatalf("OpenIssue = %+v, want a second issue other than %+v", got, first)
	}
	if n := r.applies(forge.OpOpenIssue); n != 3 {
		t.Errorf("open-issue sends = %d, want 3 (one outside, two by the service)", n)
	}
	if rows := r.store.Issues(r.ctx, r.project); len(rows) != 1 || rows[0].Issue != got {
		t.Errorf("issue rows = %+v, want one with the second issue %+v", rows, got)
	}
	if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Outcome.Issue != got {
		t.Errorf("record = %+v, want succeeded with %+v", rec, got)
	}
}

// TestConcurrentOpenIssueSerialized checks that concurrent open-issue calls
// for one item under different keys send once and return one issue.
func TestConcurrentOpenIssueSerialized(t *testing.T) {
	r := newRig(t)
	const n = 8
	got := make([]external.IssueRef, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i], errs[i] = r.svc.OpenIssue(r.ctx, ids.IdempotencyKey(fmt.Sprintf("k%d", i)), r.project, "item-1", "t", "")
		}()
	}
	wg.Wait()
	for i := range n {
		if errs[i] != nil || got[i] != got[0] {
			t.Errorf("call %d = %+v, %v, want %+v", i, got[i], errs[i], got[0])
		}
	}
	if c := r.applies(forge.OpOpenIssue); c != 1 {
		t.Errorf("open-issue sends = %d, want 1", c)
	}
}

// TestCloseReopenAlreadyInState checks that closing and reopening send
// nothing when the issue is already in the required state.
func TestCloseReopenAlreadyInState(t *testing.T) {
	r := newRig(t)
	issue := r.openIssue()
	if err := r.svc.ReopenIssue(r.ctx, "k1", r.project, issue); err != nil {
		t.Fatal(err)
	}
	if err := r.svc.CloseIssue(r.ctx, "k2", r.project, issue, external.CloseCompleted); err != nil {
		t.Fatal(err)
	}
	if c := r.applies(forge.OpReopenIssue); c != 0 {
		t.Errorf("reopen sends = %d, want 0 for an open issue", c)
	}
	if c := r.applies(forge.OpCloseIssue); c != 1 {
		t.Errorf("close sends = %d, want 1", c)
	}
	if err := r.svc.CloseIssue(r.ctx, "k3", r.project, issue, external.CloseCompleted); err != nil {
		t.Fatal(err)
	}
	if c := r.applies(forge.OpCloseIssue); c != 1 {
		t.Errorf("close sends after a second close = %d, want 1", c)
	}
	if err := r.svc.ReopenIssue(r.ctx, "k4", r.project, issue); err != nil {
		t.Fatal(err)
	}
	if c := r.applies(forge.OpReopenIssue); c != 1 {
		t.Errorf("reopen sends = %d, want 1", c)
	}
	if rec := r.record(t, "k3"); rec.State != writes.StateSucceeded {
		t.Errorf("record k3 = %+v, want succeeded", rec)
	}
}

// TestLinkUnlinkAlreadyInState checks that linking and unlinking send nothing
// when the relation is already as required.
func TestLinkUnlinkAlreadyInState(t *testing.T) {
	r := newRig(t)
	parent, child := r.openIssue(), r.openIssue()
	if err := r.svc.UnlinkSubIssue(r.ctx, "k1", r.project, parent, child); err != nil {
		t.Fatal(err)
	}
	if c := r.applies(forge.OpUnlinkSubIssue); c != 0 {
		t.Errorf("unlink sends = %d, want 0 for an absent relation", c)
	}
	if err := r.svc.LinkSubIssue(r.ctx, "k2", r.project, parent, child); err != nil {
		t.Fatal(err)
	}
	if err := r.svc.LinkSubIssue(r.ctx, "k3", r.project, parent, child); err != nil {
		t.Fatal(err)
	}
	if c := r.applies(forge.OpLinkSubIssue); c != 1 {
		t.Errorf("link sends = %d, want 1", c)
	}
	if err := r.svc.UnlinkSubIssue(r.ctx, "k4", r.project, parent, child); err != nil {
		t.Fatal(err)
	}
	if c := r.applies(forge.OpUnlinkSubIssue); c != 1 {
		t.Errorf("unlink sends = %d, want 1", c)
	}
}

// TestCloseIssueNotFound checks that closing an unknown issue gives
// ErrNotFound with nothing sent or recorded.
func TestCloseIssueNotFound(t *testing.T) {
	r := newRig(t)
	err := r.svc.CloseIssue(r.ctx, "k1", r.project, external.IssueRef{Ref: "missing", URL: "https://forge.test/missing"}, external.CloseCompleted)
	if !errors.Is(err, external.ErrNotFound) {
		t.Fatalf("CloseIssue = %v, want ErrNotFound", err)
	}
	if c := r.applies(forge.OpCloseIssue); c != 0 {
		t.Errorf("close sends = %d, want 0", c)
	}
	r.noRecord(t)
}
