package writes_test

import (
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge/forgetest"
)

// TestSegmentConclusionRecordsTarget checks that the target is recorded on the
// first read, once, and that the conclusion of the forge is returned.
func TestSegmentConclusionRecordsTarget(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	want := external.Conclusion{State: external.ConclusionPassed}
	r.forge.SetConclusion(r.repo, "c1", want)
	for range 2 {
		got, err := r.svc.SegmentConclusion(r.ctx, r.project, req, "c1", "release")
		if err != nil {
			t.Fatal(err)
		}
		if got.State != want.State || !got.RequestOpen || got.ClosedByService {
			t.Errorf("SegmentConclusion = %+v, want passed, open, not closed by the service", got)
		}
	}
	if got := r.store.TargetBranches(r.ctx, r.project); !slices.Equal(got, []string{"release"}) {
		t.Errorf("target branches = %v, want [release]", got)
	}
	r.noRecord(t)

	n := r.mark()
	if _, err := r.svc.SegmentConclusion(r.ctx, r.project, req, "", "main"); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("empty head: err = %v, want ErrInvalid", err)
	}
	r.wantMethods(t, n)
	if got := r.store.TargetBranches(r.ctx, r.project); !slices.Equal(got, []string{"release"}) {
		t.Errorf("target branches after invalid read = %v, want [release]", got)
	}
}

// checkRequestFor starts a check request for branch against main.
func (r *rig) checkRequestFor(t *testing.T, branch string) external.CheckRequestRef {
	t.Helper()
	req, err := r.svc.StartCheck(r.ctx, "kb-"+ids.IdempotencyKey(branch), r.project, branch, "c1", "main")
	if err != nil {
		t.Fatal(err)
	}
	return req
}

// TestClosedByServiceFlag checks that a request closed through
// CloseCheckRequest reads as closed by the service, and an open one never does.
func TestClosedByServiceFlag(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	if err := r.svc.CloseCheckRequest(r.ctx, "k1", r.project, req); err != nil {
		t.Fatal(err)
	}
	got, err := r.svc.SegmentConclusion(r.ctx, r.project, req, "c1", "main")
	if err != nil {
		t.Fatal(err)
	}
	if got.RequestOpen || !got.ClosedByService {
		t.Errorf("after close: %+v, want closed by the service", got)
	}
	other := r.checkRequestFor(t, "task/y")
	got, err = r.svc.SegmentConclusion(r.ctx, r.project, other, "c1", "main")
	if err != nil || !got.RequestOpen || got.ClosedByService {
		t.Errorf("open request: %+v, %v, want open and not closed by the service", got, err)
	}
}

// TestClosedByServiceAfterUnknownClose checks that a close sent without a
// definite reply counts as the service's when the request is closed.
func TestClosedByServiceAfterUnknownClose(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	r.forge.FailNext(forgetest.MethodApply, unknownErr("reply lost"))
	if err := r.svc.CloseCheckRequest(r.ctx, "k1", r.project, req); !errors.Is(err, external.ErrUnknown) {
		t.Fatalf("CloseCheckRequest = %v, want ErrUnknown", err)
	}
	r.forge.SetRequestOpen(r.repo, req, false)
	got, err := r.svc.SegmentConclusion(r.ctx, r.project, req, "c1", "main")
	if err != nil || got.RequestOpen || !got.ClosedByService {
		t.Errorf("SegmentConclusion = %+v, %v, want closed by the service", got, err)
	}
}

// TestClosedOutsideNotByService checks that a request closed on the forge
// without a close from the service, or after a close that failed, is not
// reported as closed by the service.
func TestClosedOutsideNotByService(t *testing.T) {
	r := newRig(t)
	req := r.checkRequest(t)
	r.forge.SetRequestOpen(r.repo, req, false)
	got, err := r.svc.SegmentConclusion(r.ctx, r.project, req, "c1", "main")
	if err != nil || got.RequestOpen || got.ClosedByService {
		t.Errorf("closed outside: %+v, %v, want closed and not by the service", got, err)
	}

	second := r.checkRequestFor(t, "task/z")
	r.forge.FailNext(forgetest.MethodApply, &external.RejectedError{Text: "no"})
	if err = r.svc.CloseCheckRequest(r.ctx, "k1", r.project, second); !errors.Is(err, external.ErrRejected) {
		t.Fatalf("CloseCheckRequest = %v, want ErrRejected", err)
	}
	r.forge.SetRequestOpen(r.repo, second, false)
	got, err = r.svc.SegmentConclusion(r.ctx, r.project, second, "c1", "main")
	if err != nil || got.RequestOpen || got.ClosedByService {
		t.Errorf("after a failed close: %+v, %v, want closed and not by the service", got, err)
	}
}

// TestBranchConclusionAtHead checks that the conclusion is the one at the head
// that is read and returned, and that the branch is recorded.
func TestBranchConclusionAtHead(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	r.forge.SetConclusion(r.repo, "c1", external.Conclusion{State: external.ConclusionPassed})
	r.forge.SetConclusion(r.repo, "c2", external.Conclusion{State: external.ConclusionFailed})
	got, err := r.svc.BranchConclusion(r.ctx, r.project, "main")
	if err != nil || got.Head != "c1" || got.State != external.ConclusionPassed {
		t.Fatalf("BranchConclusion = %+v, %v, want passed at c1", got, err)
	}
	r.forge.SetHead(r.repo, "main", "c2")
	got, err = r.svc.BranchConclusion(r.ctx, r.project, "main")
	if err != nil || got.Head != "c2" || got.State != external.ConclusionFailed {
		t.Errorf("after the head moved = %+v, %v, want failed at c2", got, err)
	}
	if got := r.store.TargetBranches(r.ctx, r.project); !slices.Equal(got, []string{"main"}) {
		t.Errorf("target branches = %v, want [main]", got)
	}
}

// TestBranchConclusionMissingBranch checks that a branch the forge does not
// have gives ErrNotFound without a conclusion read.
func TestBranchConclusionMissingBranch(t *testing.T) {
	r := newRig(t)
	if _, err := r.svc.BranchConclusion(r.ctx, r.project, "gone"); !errors.Is(err, external.ErrNotFound) {
		t.Fatalf("BranchConclusion = %v, want ErrNotFound", err)
	}
	r.wantMethods(t, 0, forgetest.MethodHead)
}

// sameError reports whether err is want itself, not a wrapped or rewritten one.
func sameError(err, want error) bool {
	return errors.Is(err, want) && err.Error() == want.Error()
}

// TestReadsPassForgeRefusal checks that forge errors reach the caller
// unchanged, a refusal to show the required checks included.
func TestReadsPassForgeRefusal(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	req := r.checkRequest(t)
	refusal := &external.RejectedError{Text: "admin required"}
	r.forge.FailNext(forgetest.MethodBranchConclusion, refusal)
	if _, err := r.svc.BranchConclusion(r.ctx, r.project, "main"); !sameError(err, refusal) {
		t.Errorf("BranchConclusion err = %v, want the refusal itself", err)
	}
	r.forge.FailNext(forgetest.MethodSegmentConclusion, refusal)
	if _, err := r.svc.SegmentConclusion(r.ctx, r.project, req, "c1", "main"); !sameError(err, refusal) {
		t.Errorf("SegmentConclusion err = %v, want the refusal itself", err)
	}
	limited := &external.RateLimitError{}
	r.forge.FailNext(forgetest.MethodHead, limited)
	if _, err := r.svc.Head(r.ctx, r.project, "main"); !sameError(err, limited) {
		t.Errorf("Head err = %v, want the rate limit error itself", err)
	}
}

// TestHeadContainsCapacity checks the pass-through reads and their arguments.
func TestHeadContainsCapacity(t *testing.T) {
	r := newRig(t)
	r.forge.SetHead(r.repo, "main", "c1")
	r.forge.SetCapacity(r.repo, external.Capacity{Provided: true, Available: 3})
	if h, err := r.svc.Head(r.ctx, r.project, "main"); err != nil || h != (external.BranchHead{Head: "c1", Exists: true}) {
		t.Errorf("Head = %+v, %v", h, err)
	}
	if h, err := r.svc.Head(r.ctx, r.project, "none"); err != nil || h.Exists {
		t.Errorf("Head of a missing branch = %+v, %v, want not existing", h, err)
	}
	for commit, want := range map[string]bool{"c1": true, "c9": false} {
		if got, err := r.svc.Contains(r.ctx, r.project, "main", commit); err != nil || got != want {
			t.Errorf("Contains(%s) = %v, %v, want %v", commit, got, err, want)
		}
	}
	if c, err := r.svc.Capacity(r.ctx, r.project); err != nil || c != (external.Capacity{Provided: true, Available: 3}) {
		t.Errorf("Capacity = %+v, %v", c, err)
	}
	if _, err := r.svc.Head(r.ctx, r.project, ""); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("Head with an empty branch: err = %v, want ErrInvalid", err)
	}
	if _, err := r.svc.Contains(r.ctx, r.project, "main", ""); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("Contains with an empty commit: err = %v, want ErrInvalid", err)
	}
	if got := r.store.TargetBranches(r.ctx, r.project); len(got) != 0 {
		t.Errorf("target branches = %v, want none: these reads record nothing", got)
	}
}

// TestReadsUnknownProject checks that an unknown project gives
// ErrProjectNotFound and a context without a tenant an error that matches no
// sentinel, with nothing sent to the forge or recorded.
func TestReadsUnknownProject(t *testing.T) {
	r := newRig(t)
	unknown := ids.New[ids.ProjectID]()
	req := external.CheckRequestRef{Ref: "r1"}
	calls := map[string]func() error{
		"SegmentConclusion": func() error { _, err := r.svc.SegmentConclusion(r.ctx, unknown, req, "c1", "main"); return err },
		"BranchConclusion":  func() error { _, err := r.svc.BranchConclusion(r.ctx, unknown, "main"); return err },
		"Capacity":          func() error { _, err := r.svc.Capacity(r.ctx, unknown); return err },
		"Head":              func() error { _, err := r.svc.Head(r.ctx, unknown, "main"); return err },
		"Contains":          func() error { _, err := r.svc.Contains(r.ctx, unknown, "main", "c1"); return err },
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, external.ErrProjectNotFound) {
			t.Errorf("%s: err = %v, want ErrProjectNotFound", name, err)
		}
	}
	r.wantMethods(t, 0)
	if got := r.store.TargetBranches(r.ctx, unknown); len(got) != 0 {
		t.Errorf("target branches = %v, want none", got)
	}

	_, err := r.svc.Head(t.Context(), r.project, "main")
	if err == nil || errors.Is(err, external.ErrProjectNotFound) || errors.Is(err, external.ErrInvalid) {
		t.Errorf("Head without a tenant: err = %v, want a non-nil error matching no sentinel", err)
	}
}
