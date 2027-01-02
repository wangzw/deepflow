package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/port"
)

type externalRig struct {
	fake    *externaltest.Fake
	adapter *externalAdapter
	project ids.ProjectID
	ctx     context.Context
}

func newExternalRig(t *testing.T) *externalRig {
	t.Helper()
	f := externaltest.New()
	p := ids.New[ids.ProjectID]()
	f.AddProject(external.Project{ID: p, Name: "repo", Root: "/projects/repo", DefaultBranch: "main"}, "https://forge.example/o/repo.git")
	return &externalRig{
		fake: f, adapter: newExternalAdapter(f, f, f, f), project: p,
		ctx: tenanttest.Enter(t, context.Background(), "tenant-a"),
	}
}

// pending adds a first registration of a new project that is not confirmed and returns the project.
func (r *externalRig) pending(t *testing.T) ids.ProjectID {
	t.Helper()
	p := ids.New[ids.ProjectID]()
	r.fake.SetRegistration("/projects/new", external.PendingRegistration{
		Project: p, Name: "new", RemoteURL: "https://forge.example/o/new.git", DefaultBranch: "main", New: true,
	}, nil)
	if _, err := r.fake.Register(r.ctx, "/projects/new"); err != nil {
		t.Fatalf("register: %v", err)
	}
	return p
}

// lastCall returns the double's last call, failing t unless it is a call of m.
func (r *externalRig) lastCall(t *testing.T, m externaltest.Method) externaltest.Call {
	t.Helper()
	calls := r.fake.Calls()
	if len(calls) == 0 || calls[len(calls)-1].Method != m {
		t.Fatalf("calls = %+v, want the last one of %s", calls, m)
	}
	return calls[len(calls)-1]
}

// wantFixedText fails t unless err is the fixed text of op and matches none of the port's errors.
func wantFixedText(t *testing.T, err error, op string) {
	t.Helper()
	if err == nil || err.Error() != "train external: "+op+": failed" {
		t.Fatalf("error = %v, want the fixed text of %q", err, op)
	}
	for _, s := range []error{
		port.ErrTokenInvalid, port.ErrRateLimited, port.ErrUnreachable, port.ErrUnknownResult, port.ErrNotFound,
		port.ErrRejected, port.ErrMismatch, port.ErrNotApplied, context.Canceled, context.DeadlineExceeded,
	} {
		if errors.Is(err, s) {
			t.Errorf("error %v matches %v", err, s)
		}
	}
}

// TestProjectAdapter checks that a confirmed project gives its root and remote, read in the caller's transaction,
// and that a pending first registration, an unknown project and other failures give the port's errors.
func TestProjectAdapter(t *testing.T) {
	t.Run("found", func(t *testing.T) {
		r := newExternalRig(t)
		tx := &gorm.DB{}
		info, err := r.adapter.Project(r.ctx, tx, r.project)
		if err != nil || info != (port.ProjectInfo{MainClone: "/projects/repo", Remote: "https://forge.example/o/repo.git"}) {
			t.Fatalf("Project = %+v, %v", info, err)
		}
		for _, c := range r.fake.Calls() {
			if c.Tx != tx || c.Project != r.project {
				t.Errorf("call %s with tx %p and project %s, want the caller's", c.Method, c.Tx, c.Project)
			}
		}
	})
	t.Run("pending first registration", func(t *testing.T) {
		r := newExternalRig(t)
		if info, err := r.adapter.Project(r.ctx, nil, r.pending(t)); !errors.Is(err, port.ErrNotFound) {
			t.Fatalf("Project = %+v, %v; want ErrNotFound", info, err)
		}
	})
	t.Run("unknown", func(t *testing.T) {
		r := newExternalRig(t)
		if info, err := r.adapter.Project(r.ctx, nil, ids.New[ids.ProjectID]()); !errors.Is(err, port.ErrNotFound) {
			t.Fatalf("Project = %+v, %v; want ErrNotFound", info, err)
		}
	})
	t.Run("other error", func(t *testing.T) {
		r := newExternalRig(t)
		for m, op := range map[externaltest.Method]string{
			externaltest.MethodProject: "look up the project", externaltest.MethodRemoteURL: "read the remote",
		} {
			r.fake.FailNext(m, errors.New("sqlite: zork at /var/lib/deepflow"))
			_, err := r.adapter.Project(r.ctx, nil, r.project)
			wantFixedText(t, err, op)
		}
	})
}

// TestBranchLinkAdapter checks that a branch link is external's branch URL read in the caller's transaction and
// nothing else, a pending first registration included, and that an unknown project is not found.
func TestBranchLinkAdapter(t *testing.T) {
	r := newExternalRig(t)
	tx := &gorm.DB{}
	link, err := r.adapter.BranchLink(r.ctx, tx, r.project, "train/u1")
	if want := fmt.Sprintf("https://forge.example/%s/branches/train/u1", r.project); err != nil || link != want {
		t.Fatalf("BranchLink = %q, %v; want %q", link, err, want)
	}
	if calls := r.fake.Calls(); len(calls) != 1 || calls[0].Method != externaltest.MethodBranchURL ||
		calls[0].Project != r.project || calls[0].Tx != tx || !reflect.DeepEqual(calls[0].Args, []any{"train/u1"}) {
		t.Errorf("calls = %+v, want one BranchURL of train/u1 in the caller's transaction", calls)
	}
	if link, err := r.adapter.BranchLink(r.ctx, nil, r.pending(t), "train/u1"); err != nil || link == "" {
		t.Errorf("BranchLink of a pending first registration = %q, %v; want its link", link, err)
	}
	if _, err := r.adapter.BranchLink(r.ctx, nil, ids.New[ids.ProjectID](), "train/u1"); !errors.Is(err, port.ErrNotFound) {
		t.Errorf("BranchLink of an unknown project: %v, want ErrNotFound", err)
	}
}

// TestExternalAdapterChecks checks the arguments each check method passes to external and the results it returns.
func TestExternalAdapterChecks(t *testing.T) {
	r := newExternalRig(t)
	ref, err := r.adapter.StartCheck(r.ctx, port.StartCheckRequest{
		Project: r.project, Branch: "train/u1", Tip: "u1", Target: "main", Key: "k-start",
	})
	if err != nil {
		t.Fatal(err)
	}
	if c := r.lastCall(t, externaltest.MethodStartCheck); c.Project != r.project || c.Key != "k-start" ||
		!reflect.DeepEqual(c.Args, []any{"train/u1", "u1", "main"}) {
		t.Errorf("call = %+v", c)
	}
	got, err := r.fake.StartCheck(r.ctx, "k-start", r.project, "train/u1", "u1", "main")
	if err != nil || ref != (train.CheckRequestRef{Ref: got.Ref, Link: got.URL}) || ref.Ref == "" || ref.Link == "" {
		t.Errorf("StartCheck = %+v, want external's request %+v", ref, got)
	}
	req := external.CheckRequestRef{Ref: ref.Ref, URL: ref.Link}
	for _, tc := range []struct {
		key    ids.IdempotencyKey
		call   func(key ids.IdempotencyKey) error
		method externaltest.Method
		args   []any
	}{
		{
			"k-retry", func(k ids.IdempotencyKey) error { return r.adapter.RetryCheck(r.ctx, r.project, ref, k) },
			externaltest.MethodRetryCheck,
			[]any{req},
		},
		{
			"k-retry-tip", func(k ids.IdempotencyKey) error { return r.adapter.RetryTipCheck(r.ctx, r.project, "main", "t0", k) },
			externaltest.MethodRetryBranchCheck,
			[]any{"main", "t0"},
		},
		{
			"k-cancel", func(k ids.IdempotencyKey) error { return r.adapter.CancelCheck(r.ctx, r.project, ref, k) },
			externaltest.MethodCancelCheck,
			[]any{req},
		},
		{
			"k-close", func(k ids.IdempotencyKey) error { return r.adapter.CloseCheckRequest(r.ctx, r.project, ref, k) },
			externaltest.MethodCloseCheckRequest,
			[]any{req},
		},
	} {
		t.Run(string(tc.method), func(t *testing.T) {
			if err := tc.call(tc.key); err != nil {
				t.Fatal(err)
			}
			if c := r.lastCall(t, tc.method); c.Project != r.project || c.Key != tc.key || !reflect.DeepEqual(c.Args, tc.args) {
				t.Errorf("call = %+v, want args %v", c, tc.args)
			}
		})
	}
	t.Run("capacity", func(t *testing.T) {
		for _, c := range []external.Capacity{{Provided: true, Available: 3}, {}} {
			r.fake.SetCapacity(r.project, c)
			if got, err := r.adapter.CheckCapacity(r.ctx, r.project); err != nil || got != (port.Capacity{Provided: c.Provided, Available: c.Available}) {
				t.Errorf("CheckCapacity = %+v, %v; want %+v", got, err, c)
			}
		}
	})
}

// TestExternalAdapterConclusions checks the conclusions of segments and of target-branch tips: runs, every failure
// class, files and whether they are known, the request's state, a head other than the tip read as pending, and an
// unknown class or state refused.
func TestExternalAdapterConclusions(t *testing.T) {
	started := time.Date(2027, 1, 2, 10, 0, 0, 0, time.UTC)
	ended := started.Add(time.Minute)
	failed := external.Conclusion{
		State: external.ConclusionFailed,
		Runs:  []external.Run{{Name: "build", URL: "https://ci/1", Started: started, Ended: ended}, {Name: "lint", URL: "https://ci/2", Started: started}},
		Evidence: []external.Evidence{
			{Check: "build", LogURL: "https://ci/1/log", Retryable: true, Class: external.FailureCode, Locations: []external.Location{
				{Path: "a.go", Line: 3, Message: "boom"}, {Path: "b.go"}, {Path: "a.go", Line: 9}, {Line: 1},
			}},
			{Check: "unit", LogURL: "https://ci/3/log", Class: external.FailureCode, LocationsUnreadable: true},
			{Check: "e2e", Class: external.FailureCancelled},
			{Check: "slow", Class: external.FailureTimedOut, Retryable: true},
			{Check: "queue", Class: external.FailureNotStarted},
		},
	}
	wantFailed := port.Conclusion{
		State: port.ConclusionFailed,
		Runs: []train.CheckRun{
			{Name: "build", Link: "https://ci/1", StartedAt: started, EndedAt: ended}, {Name: "lint", Link: "https://ci/2", StartedAt: started},
		},
		Failures: []train.FailedCheck{
			{Name: "build", Link: "https://ci/1/log", Class: train.FailureTestOrCode, Retryable: true, Files: []string{"a.go", "b.go"}, FilesKnown: true},
			{Name: "unit", Link: "https://ci/3/log", Class: train.FailureTestOrCode},
			{Name: "e2e", Class: train.FailureCancelled, FilesKnown: true},
			{Name: "slow", Class: train.FailureTimeout, Retryable: true, FilesKnown: true},
			{Name: "queue", Class: train.FailureNotStarted, FilesKnown: true},
		},
	}
	ref := train.CheckRequestRef{Ref: "request-9", Link: "https://forge.example/requests/9"}
	req := external.CheckRequestRef{Ref: ref.Ref, URL: ref.Link}
	t.Run("segment", func(t *testing.T) {
		r := newExternalRig(t)
		for _, tc := range []struct {
			given        external.SegmentConclusion
			open, closed bool
		}{
			{external.SegmentConclusion{Conclusion: failed, ClosedByService: true}, false, true},
			{external.SegmentConclusion{Conclusion: failed, RequestOpen: true}, true, false},
		} {
			r.fake.SetSegmentConclusion(r.project, req, "u1", tc.given)
			got, err := r.adapter.SegmentConclusion(r.ctx, r.project, ref, "u1", "main")
			want := wantFailed
			want.RequestOpen, want.ClosedByTrain = tc.open, tc.closed
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("SegmentConclusion = %+v, %v; want %+v", got, err, want)
			}
			if c := r.lastCall(t, externaltest.MethodSegmentConclusion); c.Project != r.project ||
				!reflect.DeepEqual(c.Args, []any{req, "u1", "main"}) {
				t.Errorf("call = %+v", c)
			}
		}
	})
	t.Run("tip", func(t *testing.T) {
		r := newExternalRig(t)
		passed := external.Conclusion{State: external.ConclusionPassed, Runs: failed.Runs}
		for _, tc := range []struct {
			name  string
			given external.BranchConclusion
			want  port.Conclusion
		}{
			{"failed at the tip", external.BranchConclusion{Head: "t0", Conclusion: failed}, wantFailed},
			{
				"passed at the tip",
				external.BranchConclusion{Head: "t0", Conclusion: passed},
				port.Conclusion{State: port.ConclusionPassed, Runs: wantFailed.Runs},
			},
			{
				"head other than the tip",
				external.BranchConclusion{Head: "t9", Conclusion: passed},
				port.Conclusion{State: port.ConclusionPending},
			},
		} {
			r.fake.SetBranchConclusion(r.project, "main", tc.given)
			got, err := r.adapter.TipConclusion(r.ctx, r.project, "main", "t0")
			if err != nil || !reflect.DeepEqual(got, tc.want) {
				t.Errorf("%s: TipConclusion = %+v, %v; want %+v", tc.name, got, err, tc.want)
			}
			if c := r.lastCall(t, externaltest.MethodBranchConclusion); c.Project != r.project || !reflect.DeepEqual(c.Args, []any{"main"}) {
				t.Errorf("%s: call = %+v", tc.name, c)
			}
		}
	})
	t.Run("unknown class or state", func(t *testing.T) {
		r := newExternalRig(t)
		for _, c := range []external.Conclusion{
			{State: external.ConclusionFailed, Evidence: []external.Evidence{{Check: "build", Class: "zork"}}},
			{State: "zork"},
		} {
			r.fake.SetSegmentConclusion(r.project, req, "u1", external.SegmentConclusion{Conclusion: c, RequestOpen: true})
			got, err := r.adapter.SegmentConclusion(r.ctx, r.project, ref, "u1", "main")
			wantFixedText(t, err, "read a segment conclusion")
			if !reflect.DeepEqual(got, port.Conclusion{}) {
				t.Errorf("SegmentConclusion = %+v with the error, want a zero conclusion", got)
			}
			r.fake.SetBranchConclusion(r.project, "main", external.BranchConclusion{Head: "t0", Conclusion: c})
			_, err = r.adapter.TipConclusion(r.ctx, r.project, "main", "t0")
			wantFixedText(t, err, "read a tip conclusion")
		}
	})
}

// outcomeBranches answers every fast-forward with result, which the double itself never gives.
type outcomeBranches struct {
	*externaltest.Fake
	result external.FastForwardResult
}

func (b outcomeBranches) FastForward(context.Context, ids.IdempotencyKey, ids.ProjectID, string, string, string) (external.FastForwardResult, error) {
	return b.result, nil
}

// TestExternalAdapterFastForward checks each fast-forward outcome, an unknown result and a missing target branch.
func TestExternalAdapterFastForward(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(r *externalRig)
		want  port.FastForwardResult
	}{
		{"succeeded", func(r *externalRig) { r.fake.SetHead(r.project, "main", external.BranchHead{Head: "t0", Exists: true}) }, port.FastForwardDone},
		{"head moved", func(r *externalRig) { r.fake.SetHead(r.project, "main", external.BranchHead{Head: "t5", Exists: true}) }, port.FastForwardTipMoved},
		{"protection rejected", func(r *externalRig) {
			r.adapter.branches = outcomeBranches{r.fake, external.FastForwardResult{Outcome: external.FastForwardProtectionRejected, Text: "protected"}}
		}, port.FastForwardProtected},
		{"unknown", func(r *externalRig) {
			r.fake.FailNext(externaltest.MethodFastForward, fmt.Errorf("%w: zork", external.ErrUnknown))
		}, port.FastForwardUnknown},
		{"missing branch", func(r *externalRig) {
			r.fake.FailNext(externaltest.MethodFastForward, fmt.Errorf("%w: zork", external.ErrNotFound))
		}, port.FastForwardTipMoved},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newExternalRig(t)
			tc.setup(r)
			got, err := r.adapter.FastForward(r.ctx, port.FastForwardRequest{Project: r.project, Target: "main", From: "t0", To: "u1", Key: "k-ff"})
			if err != nil || got != tc.want {
				t.Fatalf("FastForward = %q, %v; want %q", got, err, tc.want)
			}
			if r.adapter.branches == external.Branches(r.fake) {
				if c := r.lastCall(t, externaltest.MethodFastForward); c.Project != r.project || c.Key != "k-ff" ||
					!reflect.DeepEqual(c.Args, []any{"main", "t0", "u1"}) {
					t.Errorf("call = %+v", c)
				}
			}
		})
	}
	t.Run("unknown outcome", func(t *testing.T) {
		r := newExternalRig(t)
		r.adapter.branches = outcomeBranches{r.fake, external.FastForwardResult{Outcome: "zork"}}
		_, err := r.adapter.FastForward(r.ctx, port.FastForwardRequest{Project: r.project, Target: "main", From: "t0", To: "u1", Key: "k-ff"})
		wantFixedText(t, err, "fast-forward")
	})
}

// TestExternalAdapterBranches checks that a branch tip is external's head of that branch, whether the branch exists
// included, and that the search for a commit asks external about that commit on that branch and gives its answer.
func TestExternalAdapterBranches(t *testing.T) {
	r := newExternalRig(t)
	r.fake.SetHead(r.project, "main", external.BranchHead{Head: "t7", Exists: true})
	for branch, want := range map[string]port.Tip{"main": {Commit: "t7", Exists: true}, "gone": {}} {
		tip, err := r.adapter.BranchTip(r.ctx, r.project, branch)
		if err != nil || tip != want {
			t.Errorf("BranchTip of %s = %+v, %v; want %+v", branch, tip, err, want)
		}
		if c := r.lastCall(t, externaltest.MethodHead); c.Project != r.project || !reflect.DeepEqual(c.Args, []any{branch}) {
			t.Errorf("call = %+v, want Head of %s", c, branch)
		}
	}

	r.fake.SetContains(r.project, "main", "u1", true)
	for _, tc := range []struct {
		branch, commit string
		want           bool
	}{
		{"main", "u1", true},
		{"main", "v1", false},
		{"u1", "main", false},
	} {
		on, err := r.adapter.ContainsCommit(r.ctx, r.project, tc.branch, train.Commit(tc.commit))
		if err != nil || on != tc.want {
			t.Errorf("ContainsCommit(%s, %s) = %v, %v; want %v", tc.branch, tc.commit, on, err, tc.want)
		}
		if c := r.lastCall(t, externaltest.MethodContains); c.Project != r.project ||
			!reflect.DeepEqual(c.Args, []any{tc.branch, tc.commit}) {
			t.Errorf("call = %+v, want Contains of %s on %s", c, tc.commit, tc.branch)
		}
	}
}

type adapterCall struct {
	method externaltest.Method
	op     string
	run    func(r *externalRig) error
}

// adapterCalls returns a call of every adapter method with the double's method it calls and the operation its
// errors name.
func adapterCalls() []adapterCall {
	ref := train.CheckRequestRef{Ref: "request-1", Link: "https://forge.example/requests/1"}
	project := func(r *externalRig) error { _, err := r.adapter.Project(r.ctx, nil, r.project); return err }
	return []adapterCall{
		{externaltest.MethodProject, "look up the project", project},
		{externaltest.MethodRemoteURL, "read the remote", project},
		{externaltest.MethodBranchURL, "read the branch link", func(r *externalRig) error {
			_, err := r.adapter.BranchLink(r.ctx, nil, r.project, "train/u1")
			return err
		}},
		{externaltest.MethodStartCheck, "start a check", func(r *externalRig) error {
			_, err := r.adapter.StartCheck(r.ctx, port.StartCheckRequest{Project: r.project, Branch: "train/u1", Tip: "u1", Target: "main", Key: "k"})
			return err
		}},
		{externaltest.MethodSegmentConclusion, "read a segment conclusion", func(r *externalRig) error {
			_, err := r.adapter.SegmentConclusion(r.ctx, r.project, ref, "u1", "main")
			return err
		}},
		{externaltest.MethodBranchConclusion, "read a tip conclusion", func(r *externalRig) error {
			_, err := r.adapter.TipConclusion(r.ctx, r.project, "main", "t0")
			return err
		}},
		{externaltest.MethodRetryCheck, "retry a check", func(r *externalRig) error {
			return r.adapter.RetryCheck(r.ctx, r.project, ref, "k")
		}},
		{externaltest.MethodRetryBranchCheck, "retry the checks of a tip", func(r *externalRig) error {
			return r.adapter.RetryTipCheck(r.ctx, r.project, "main", "t0", "k")
		}},
		{externaltest.MethodCancelCheck, "cancel a check", func(r *externalRig) error {
			return r.adapter.CancelCheck(r.ctx, r.project, ref, "k")
		}},
		{externaltest.MethodCloseCheckRequest, "close a check request", func(r *externalRig) error {
			return r.adapter.CloseCheckRequest(r.ctx, r.project, ref, "k")
		}},
		{externaltest.MethodCapacity, "read the check capacity", func(r *externalRig) error {
			_, err := r.adapter.CheckCapacity(r.ctx, r.project)
			return err
		}},
		{externaltest.MethodHead, "read a branch tip", func(r *externalRig) error {
			_, err := r.adapter.BranchTip(r.ctx, r.project, "main")
			return err
		}},
		{externaltest.MethodContains, "look for a commit on a branch", func(r *externalRig) error {
			_, err := r.adapter.ContainsCommit(r.ctx, r.project, "main", "u1")
			return err
		}},
		{externaltest.MethodFastForward, "fast-forward", func(r *externalRig) error {
			_, err := r.adapter.FastForward(r.ctx, port.FastForwardRequest{Project: r.project, Target: "main", From: "t0", To: "u1", Key: "k"})
			return err
		}},
		{externaltest.MethodDeleteBranch, "delete a branch", func(r *externalRig) error {
			return r.adapter.DeleteBranch(r.ctx, r.project, "train/u1", "k")
		}},
	}
}

// sameError reports whether got matches want, with the same fields for the port's error types, and has the same
// text, so that it carries nothing more.
func sameError(got, want error) bool {
	if got == nil || got.Error() != want.Error() {
		return false
	}
	var gl, wl *port.RateLimitedError
	var gr, wr *port.RejectedError
	switch {
	case errors.As(want, &wl):
		return errors.As(got, &gl) && gl.RetryAt.Equal(wl.RetryAt)
	case errors.As(want, &wr):
		return errors.As(got, &gr) && *gr == *wr
	}
	return errors.Is(got, want)
}

// TestExternalAdapterErrors checks that every method turns each listed error of external into the port's and any
// other error into a fixed text naming the operation, with none of external's words, that unwraps to the error.
func TestExternalAdapterErrors(t *testing.T) {
	resume := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	listed := []struct {
		name        string
		cause, want error
	}{
		{"token invalid", &external.TokenError{Failure: external.TokenRejected, Text: "zork"}, port.ErrTokenInvalid},
		{"rate limited until a time", &external.RateLimitError{ResumeAt: resume}, &port.RateLimitedError{RetryAt: resume}},
		{"rate limited", external.ErrRateLimited, &port.RateLimitedError{}},
		{"unreachable", fmt.Errorf("%w: zork", external.ErrUnreachable), port.ErrUnreachable},
		{"unknown", fmt.Errorf("%w: zork", external.ErrUnknown), port.ErrUnknownResult},
		{"not found", fmt.Errorf("%w: zork", external.ErrNotFound), port.ErrNotFound},
		{"project not found", fmt.Errorf("%w: zork", external.ErrProjectNotFound), port.ErrNotFound},
		{"rejected", &external.RejectedError{Text: "no permission"}, &port.RejectedError{Text: "no permission"}},
		{"rejected without words", fmt.Errorf("%w: zork", external.ErrRejected), port.ErrRejected},
		{"mismatch", fmt.Errorf("%w: zork", external.ErrMismatch), port.ErrMismatch},
		{"not applied", external.ErrNotApplied, port.ErrNotApplied},
		{"canceled", fmt.Errorf("zork: %w", context.Canceled), context.Canceled},
		{"deadline", fmt.Errorf("zork: %w", context.DeadlineExceeded), context.DeadlineExceeded},
	}
	unlisted := []error{
		fmt.Errorf("%w: branch zork at /var/lib/deepflow", external.ErrInvalid),
		&external.RegistrationError{Reason: external.RefusedNoOrigin, Text: "zork at /var/lib/deepflow"},
		errors.New("sqlite: zork at /var/lib/deepflow"),
	}
	for _, call := range adapterCalls() {
		t.Run(string(call.method), func(t *testing.T) {
			r := newExternalRig(t)
			for _, tc := range listed {
				if call.method == externaltest.MethodFastForward && (tc.name == "unknown" || tc.name == "not found") {
					continue
				}
				r.fake.FailNext(call.method, tc.cause)
				if err := call.run(r); !sameError(err, tc.want) {
					t.Errorf("%s: error = %#v, want %#v", tc.name, err, tc.want)
				}
			}
			for _, cause := range unlisted {
				r.fake.FailNext(call.method, cause)
				err := call.run(r)
				wantFixedText(t, err, call.op)
				if !errors.Is(err, cause) {
					t.Errorf("error %v does not unwrap to its cause %v", err, cause)
				}
			}
			r.fake.FailNext(call.method, unlisted[1])
			var reg *external.RegistrationError
			if err := call.run(r); !errors.As(err, &reg) || reg.Reason != external.RefusedNoOrigin {
				t.Errorf("error %v does not unwrap to external's registration error", err)
			}
		})
	}
}
