package writes_test

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
)

// fastForward moves main from c1 to c2.
func (r *rig) fastForward(key ids.IdempotencyKey) (external.FastForwardResult, error) {
	return r.svc.FastForward(r.ctx, key, r.project, "main", "c1", "c2")
}

// head returns the head of branch on the forge.
func (r *rig) head(t *testing.T, branch string) external.BranchHead {
	t.Helper()
	h, err := r.forge.Head(r.ctx, r.repo, branch)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// TestFastForwardOutcomes checks that every fast-forward outcome of a send is
// stored and returned with a nil error, and that the same key returns it
// again without a request.
func TestFastForwardOutcomes(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(r *rig)
		want  external.FastForwardResult
		head  string
	}{
		{
			name:  "succeeded",
			setup: func(*rig) {},
			want:  external.FastForwardResult{Outcome: external.FastForwardSucceeded},
			head:  "c2",
		},
		{
			name: "head moved before the send",
			setup: func(r *rig) {
				r.hook.setBefore(func() { r.forge.SetHead(r.repo, "main", "c7") })
			},
			want: external.FastForwardResult{Outcome: external.FastForwardHeadMoved},
			head: "c7",
		},
		{
			name:  "protection rejected",
			setup: func(r *rig) { r.forge.SetFastForwardRefusal(r.repo, "main", "required checks missing") },
			want:  external.FastForwardResult{Outcome: external.FastForwardProtectionRejected, Text: "required checks missing"},
			head:  "c1",
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			r.forge.SetHead(r.repo, "main", "c1")
			c.setup(r)
			got, err := r.fastForward("k1")
			if err != nil || got != c.want {
				t.Fatalf("FastForward = %+v, %v, want %+v", got, err, c.want)
			}
			r.hook.setBefore(nil)
			r.wantMethods(t, 0, forgetest.MethodVerify, forgetest.MethodApply)
			if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Outcome.FastForward != c.want {
				t.Errorf("record = %+v, want succeeded with %+v", rec, c.want)
			}
			n := r.mark()
			if again, err := r.fastForward("k1"); err != nil || again != c.want {
				t.Errorf("resubmission = %+v, %v, want %+v", again, err, c.want)
			}
			r.wantMethods(t, n)
			if h := r.head(t, "main"); h.Head != c.head {
				t.Errorf("head = %s, want %s", h.Head, c.head)
			}
		})
	}
}

// TestFastForwardCheckedBeforeSend checks that the look before the first send
// ends the write when the head is already at next (succeeded) or at neither
// next nor expected (head-moved), and that a missing branch gives ErrNotFound
// with nothing recorded.
func TestFastForwardCheckedBeforeSend(t *testing.T) {
	for _, c := range []struct {
		name, head string
		want       external.FastForwardOutcome
	}{
		{"head at next", "c2", external.FastForwardSucceeded},
		{"head elsewhere", "c7", external.FastForwardHeadMoved},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			r.forge.SetHead(r.repo, "main", c.head)
			got, err := r.fastForward("k1")
			if err != nil || got.Outcome != c.want {
				t.Fatalf("FastForward = %+v, %v, want %s", got, err, c.want)
			}
			r.wantMethods(t, 0, forgetest.MethodVerify)
			if sent := r.verifySent(t, 0); sent != nil {
				t.Errorf("Verify before the first send got sent %+v, want nil", sent)
			}
			if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Outcome.FastForward != got || !rec.Sent.At.IsZero() {
				t.Errorf("record = %+v, want succeeded with %+v and never sent", rec, got)
			}
		})
	}

	t.Run("missing branch", func(t *testing.T) {
		r := newRig(t)
		if _, err := r.fastForward("k1"); !errors.Is(err, external.ErrNotFound) {
			t.Fatalf("FastForward = %v, want ErrNotFound", err)
		}
		r.wantMethods(t, 0, forgetest.MethodVerify)
		r.noRecord(t)
	})
}

// TestFastForwardUnknownThenVerify checks that a fast-forward without a
// definite reply gives ErrUnknown and that the resubmission decides by the
// head: at next it succeeded, at expected it is sent again, elsewhere it is
// head-moved.
func TestFastForwardUnknownThenVerify(t *testing.T) {
	for _, c := range []struct {
		name  string
		moved bool
		after string
		want  external.FastForwardOutcome
		calls []forgetest.Method
	}{
		{"took effect", true, "", external.FastForwardSucceeded, []forgetest.Method{forgetest.MethodVerify}},
		{"did not take effect", false, "", external.FastForwardSucceeded, []forgetest.Method{forgetest.MethodVerify, forgetest.MethodApply}},
		{"head moved since", false, "c7", external.FastForwardHeadMoved, []forgetest.Method{forgetest.MethodVerify}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRig(t)
			r.forge.SetHead(r.repo, "main", "c1")
			r.hook.setBefore(func() {
				if c.moved {
					r.forge.SetHead(r.repo, "main", "c2")
				}
				r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
			})
			if _, err := r.fastForward("k1"); !errors.Is(err, external.ErrUnknown) {
				t.Fatalf("FastForward = %v, want ErrUnknown", err)
			}
			r.hook.setBefore(nil)
			sentRec := r.record(t, "k1")
			if sentRec.State != writes.StateSent {
				t.Fatalf("record = %+v, want sent", sentRec)
			}
			if c.after != "" {
				r.forge.SetHead(r.repo, "main", c.after)
			}
			r.clock.Advance(time.Minute)
			n := r.mark()
			got, err := r.fastForward("k1")
			if err != nil || got.Outcome != c.want {
				t.Fatalf("resubmission = %+v, %v, want %s", got, err, c.want)
			}
			r.wantMethods(t, n, c.calls...)
			if sent := r.verifySent(t, n); sent == nil || *sent != sentRec.Sent {
				t.Errorf("Verify got sent %+v, want %+v", sent, sentRec.Sent)
			}
			if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || rec.Outcome.FastForward != got {
				t.Errorf("record = %+v, want succeeded with %+v", rec, got)
			}
		})
	}
}

// TestFastForwardRecordsTarget checks that FastForward records its branch as a
// target branch before the send, also when the look ends the write or the
// send fails, and records nothing for invalid arguments or an unknown project.
func TestFastForwardRecordsTarget(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	var atSend []string
	r.hook.setBefore(func() { atSend = r.store.TargetBranches(r.ctx, r.project) })
	if _, err := r.fastForward("k1"); err != nil {
		t.Fatal(err)
	}
	r.hook.setBefore(nil)
	if !slices.Equal(atSend, []string{"main"}) {
		t.Errorf("target branches at the send = %v, want [main]", atSend)
	}

	r.forge.SetHead(r.repo, "release", "c5")
	if got, err := r.svc.FastForward(r.ctx, "k2", r.project, "release", "c1", "c2"); err != nil || got.Outcome != external.FastForwardHeadMoved {
		t.Errorf("FastForward of a moved head = %+v, %v, want head-moved", got, err)
	}
	r.forge.SetHead(r.repo, "next", "c1")
	r.forge.FailNext(forgetest.MethodApply, &external.RejectedError{Text: "refused"})
	if _, err := r.svc.FastForward(r.ctx, "k3", r.project, "next", "c1", "c2"); !errors.Is(err, external.ErrRejected) {
		t.Errorf("FastForward refused = %v, want ErrRejected", err)
	}

	if _, err := r.svc.FastForward(r.ctx, "k4", r.project, "invalid", "", "c2"); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("FastForward without an expected head = %v, want ErrInvalid", err)
	}
	unknown := ids.New[ids.ProjectID]()
	if _, err := r.svc.FastForward(r.ctx, "k5", unknown, "main", "c1", "c2"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("FastForward in an unknown project = %v, want ErrProjectNotFound", err)
	}
	if got, want := r.store.TargetBranches(r.ctx, r.project), []string{"main", "next", "release"}; !slices.Equal(got, want) {
		t.Errorf("target branches = %v, want %v", got, want)
	}
	if got := r.store.TargetBranches(r.ctx, unknown); len(got) != 0 {
		t.Errorf("target branches of the unknown project = %v, want none", got)
	}
}

// TestDeleteBranchAbsent checks that deleting a branch already absent returns
// nil without a send, that a send the forge answers with not found succeeds,
// and that a present branch is deleted with one send.
func TestDeleteBranchAbsent(t *testing.T) {
	t.Run("absent before the send", func(t *testing.T) {
		r := newRig(t)
		if err := r.svc.DeleteBranch(r.ctx, "k1", r.project, "task/x"); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, 0, forgetest.MethodVerify)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || !rec.Sent.At.IsZero() {
			t.Errorf("record = %+v, want succeeded and never sent", rec)
		}
	})

	t.Run("absent at the send", func(t *testing.T) {
		r := newRig(t)
		r.forge.SetHead(r.repo, "task/x", "c1")
		op := forge.Op{Kind: forge.OpDeleteBranch, Branch: "task/x"}
		r.hook.setBefore(func() {
			if _, err := r.forge.Apply(r.ctx, r.repo, op); err != nil {
				t.Error(err)
			}
		})
		if err := r.svc.DeleteBranch(r.ctx, "k1", r.project, "task/x"); err != nil {
			t.Fatalf("DeleteBranch = %v, want nil", err)
		}
		r.hook.setBefore(nil)
		if rec := r.record(t, "k1"); rec.State != writes.StateSucceeded || !rec.Sent.At.Equal(start) || rec.Failure != "" {
			t.Errorf("record = %+v, want succeeded, sent at %v", rec, start)
		}
		n := r.mark()
		if err := r.svc.DeleteBranch(r.ctx, "k1", r.project, "task/x"); err != nil {
			t.Errorf("resubmission = %v, want nil", err)
		}
		r.wantMethods(t, n)
	})

	t.Run("present", func(t *testing.T) {
		r := newRig(t)
		r.forge.SetHead(r.repo, "task/x", "c1")
		if err := r.svc.DeleteBranch(r.ctx, "k1", r.project, "task/x"); err != nil {
			t.Fatal(err)
		}
		r.wantMethods(t, 0, forgetest.MethodVerify, forgetest.MethodApply)
		if h := r.head(t, "task/x"); h.Exists {
			t.Errorf("head = %+v, want the branch gone", h)
		}
	})
}
