package externaltest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
)

var (
	_ external.Projects     = (*externaltest.Fake)(nil)
	_ external.Observations = (*externaltest.Fake)(nil)
	_ external.Issues       = (*externaltest.Fake)(nil)
	_ external.Checks       = (*externaltest.Fake)(nil)
	_ external.Branches     = (*externaltest.Fake)(nil)
	_ external.Materials    = (*externaltest.Fake)(nil)
)

var sentinels = []error{
	external.ErrInvalid, external.ErrProjectNotFound, external.ErrRegistrationRefused,
	external.ErrUnknownForge, external.ErrTokenInvalid, external.ErrRateLimited,
	external.ErrUnreachable, external.ErrUnknown, external.ErrNotFound,
	external.ErrRejected, external.ErrMismatch, external.ErrNotApplied,
}

func TestFakeRequiresTenant(t *testing.T) {
	f := externaltest.New()
	ctx := context.Background()
	p := ids.ProjectID("p")
	key := ids.IdempotencyKey("k")
	ref := external.IssueRef{Ref: "r"}
	req := external.CheckRequestRef{Ref: "q"}

	calls := map[string]func() error{
		"Register":          func() error { _, err := f.Register(ctx, "/x"); return err },
		"Confirm":           func() error { return f.Confirm(ctx, p) },
		"Withdraw":          func() error { return f.Withdraw(ctx, p) },
		"SetObservation":    func() error { return f.SetObservation(ctx, p, time.Minute) },
		"Project":           func() error { _, err := f.Project(ctx, nil, p); return err },
		"ProjectByName":     func() error { _, err := f.ProjectByName(ctx, nil, "n"); return err },
		"ListProjects":      func() error { _, err := f.ListProjects(ctx, nil); return err },
		"Changes":           func() error { _, err := f.Changes(ctx, nil, p, 0, 1); return err },
		"State":             func() error { _, err := f.State(ctx, nil, p); return err },
		"OpenIssue":         func() error { _, err := f.OpenIssue(ctx, key, p, "i", "t", "b"); return err },
		"CloseIssue":        func() error { return f.CloseIssue(ctx, key, p, ref, external.CloseCompleted) },
		"ReopenIssue":       func() error { return f.ReopenIssue(ctx, key, p, ref) },
		"LinkSubIssue":      func() error { return f.LinkSubIssue(ctx, key, p, ref, ref) },
		"UnlinkSubIssue":    func() error { return f.UnlinkSubIssue(ctx, key, p, ref, ref) },
		"StartCheck":        func() error { _, err := f.StartCheck(ctx, key, p, "b", "h", "t"); return err },
		"RetryCheck":        func() error { return f.RetryCheck(ctx, key, p, req) },
		"CancelCheck":       func() error { return f.CancelCheck(ctx, key, p, req) },
		"CloseCheckRequest": func() error { return f.CloseCheckRequest(ctx, key, p, req) },
		"SegmentConclusion": func() error { _, err := f.SegmentConclusion(ctx, p, req, "h", "t"); return err },
		"BranchConclusion":  func() error { _, err := f.BranchConclusion(ctx, p, "b"); return err },
		"Capacity":          func() error { _, err := f.Capacity(ctx, p); return err },
		"Head":              func() error { _, err := f.Head(ctx, p, "b"); return err },
		"Contains":          func() error { _, err := f.Contains(ctx, p, "b", "c"); return err },
		"FastForward":       func() error { _, err := f.FastForward(ctx, key, p, "b", "e", "n"); return err },
		"DeleteBranch":      func() error { return f.DeleteBranch(ctx, key, p, "b") },
		"RemoteURL":         func() error { _, err := f.RemoteURL(ctx, nil, p); return err },
		"ForgeGuide":        func() error { _, err := f.ForgeGuide(ctx, nil, p); return err },
		"Forges":            func() error { _, err := f.Forges(ctx); return err },
		"ForgeTokenCredential": func() error {
			_, err := f.ForgeTokenCredential(ctx, "https://forge.example")
			return err
		},
	}
	for name, call := range calls {
		err := call()
		if err == nil {
			t.Errorf("%s without a tenant returned nil", name)
			continue
		}
		for _, s := range sentinels {
			if errors.Is(err, s) {
				t.Errorf("%s without a tenant matches %v; want none of the sentinels", name, s)
			}
		}
	}
	if got := len(f.Calls()); got != len(calls) {
		t.Errorf("recorded %d calls, want %d (failed calls are recorded)", got, len(calls))
	}
}
