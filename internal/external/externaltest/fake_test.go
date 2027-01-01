package externaltest_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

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
		"RetryBranchCheck":  func() error { return f.RetryBranchCheck(ctx, key, p, "b", "h") },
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
		"BranchURL":         func() error { _, err := f.BranchURL(ctx, nil, p, "b"); return err },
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

const testTenant tenant.ID = "tenant-a"

func tenantCtx(t *testing.T) context.Context {
	t.Helper()
	return tenanttest.Enter(t, context.Background(), testTenant)
}

func registration(project ids.ProjectID, name string) external.PendingRegistration {
	return external.PendingRegistration{
		Project:       project,
		Name:          name,
		RemoteURL:     "https://forge.example/o/" + name,
		DefaultBranch: "main",
		New:           true,
	}
}

// confirmed returns a Fake with one confirmed project.
func confirmed(t *testing.T, ctx context.Context, project ids.ProjectID) *externaltest.Fake {
	t.Helper()
	f := externaltest.New()
	f.AddProject(external.Project{ID: project, Name: string(project), Root: "/repo/" + string(project), DefaultBranch: "main"}, "https://forge.example/o/"+string(project))
	return f
}

func key(s string) ids.IdempotencyKey { return ids.IdempotencyKey(s) }

func TestInterfacesSatisfied(t *testing.T) {
	ctx := tenantCtx(t)
	f := externaltest.New()
	const p ids.ProjectID = "p1"
	f.SetRegistration("/repo", registration(p, "repo"), nil)

	if _, err := f.Register(ctx, "/repo"); err != nil {
		t.Fatalf("Register: %v", err)
	}
	if err := f.Confirm(ctx, p); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	if err := f.SetObservation(ctx, p, time.Minute); err != nil {
		t.Fatalf("SetObservation: %v", err)
	}
	if got, err := f.Project(ctx, nil, p); err != nil || got.ID != p {
		t.Errorf("Project = %+v, %v", got, err)
	}
	if got, err := f.ProjectByName(ctx, nil, "repo"); err != nil || got.ID != p {
		t.Errorf("ProjectByName = %+v, %v", got, err)
	}
	if got, err := f.ListProjects(ctx, nil); err != nil || len(got) != 1 {
		t.Errorf("ListProjects = %+v, %v", got, err)
	}
	if seq := f.ChangeSeq(); seq != 1 {
		t.Errorf("ChangeSeq = %d, want 1", seq)
	}
	if n := f.AppendChange(external.Change{Project: p, Kind: external.ChangeIssueClosed}); n != 1 {
		t.Errorf("AppendChange = %d, want 1", n)
	}
	if got, err := f.Changes(ctx, nil, p, 0, 10); err != nil || len(got) != 1 {
		t.Errorf("Changes = %+v, %v", got, err)
	}
	if got, err := f.State(ctx, nil, p); err != nil || got.Project != p {
		t.Errorf("State = %+v, %v", got, err)
	}
	if got := f.ChangesAppended().ChangeSeq(); got != 1 {
		t.Errorf("ChangesAppended().ChangeSeq = %d, want 1", got)
	}

	parent, err := f.OpenIssue(ctx, key("k-open-1"), p, "i1", "parent", "body")
	if err != nil {
		t.Fatalf("OpenIssue: %v", err)
	}
	child, err := f.OpenIssue(ctx, key("k-open-2"), p, "i2", "child", "body")
	if err != nil {
		t.Fatalf("OpenIssue: %v", err)
	}
	if err = f.CloseIssue(ctx, key("k-close"), p, parent, external.CloseCompleted); err != nil {
		t.Errorf("CloseIssue: %v", err)
	}
	if open, reason, ok := f.IssueOpen(parent); !ok || open || reason != external.CloseCompleted {
		t.Errorf("IssueOpen after close = %v %q %v", open, reason, ok)
	}
	if err = f.ReopenIssue(ctx, key("k-reopen"), p, parent); err != nil {
		t.Errorf("ReopenIssue: %v", err)
	}
	if open, _, _ := f.IssueOpen(parent); !open {
		t.Error("issue still closed after ReopenIssue")
	}
	if err = f.LinkSubIssue(ctx, key("k-link"), p, parent, child); err != nil {
		t.Errorf("LinkSubIssue: %v", err)
	}
	if !f.Linked(p, parent, child) {
		t.Error("child not linked after LinkSubIssue")
	}
	if err = f.UnlinkSubIssue(ctx, key("k-unlink"), p, parent, child); err != nil {
		t.Errorf("UnlinkSubIssue: %v", err)
	}
	if f.Linked(p, parent, child) {
		t.Error("child still linked after UnlinkSubIssue")
	}

	req, err := f.StartCheck(ctx, key("k-start"), p, "task/a", "h1", "main")
	if err != nil {
		t.Fatalf("StartCheck: %v", err)
	}
	if err := f.RetryCheck(ctx, key("k-retry"), p, req); err != nil {
		t.Errorf("RetryCheck: %v", err)
	}
	if err := f.CancelCheck(ctx, key("k-cancel"), p, req); err != nil {
		t.Errorf("CancelCheck: %v", err)
	}
	if got, err := f.SegmentConclusion(ctx, p, req, "h1", "main"); err != nil || got.State != external.ConclusionPending || !got.RequestOpen {
		t.Errorf("SegmentConclusion = %+v, %v", got, err)
	}
	if err := f.CloseCheckRequest(ctx, key("k-close-req"), p, req); err != nil {
		t.Errorf("CloseCheckRequest: %v", err)
	}
	if got, err := f.SegmentConclusion(ctx, p, req, "h1", "main"); err != nil || got.RequestOpen || !got.ClosedByService {
		t.Errorf("SegmentConclusion after close = %+v, %v", got, err)
	}
	f.SetCapacity(p, external.Capacity{Provided: true, Available: 3})
	if got, err := f.Capacity(ctx, p); err != nil || got.Available != 3 {
		t.Errorf("Capacity = %+v, %v", got, err)
	}

	f.SetHead(p, "task/a", external.BranchHead{Head: "h1", Exists: true})
	f.SetContains(p, "task/a", "c1", true)
	if got, err := f.BranchConclusion(ctx, p, "task/a"); err != nil || got.Head != "h1" {
		t.Errorf("BranchConclusion = %+v, %v", got, err)
	}
	if got, err := f.Head(ctx, p, "task/a"); err != nil || got.Head != "h1" || !got.Exists {
		t.Errorf("Head = %+v, %v", got, err)
	}
	if got, err := f.Contains(ctx, p, "task/a", "c1"); err != nil || !got {
		t.Errorf("Contains = %v, %v", got, err)
	}
	if got, err := f.FastForward(ctx, key("k-ff"), p, "task/a", "h1", "h2"); err != nil || got.Outcome != external.FastForwardSucceeded {
		t.Errorf("FastForward = %+v, %v", got, err)
	}
	if err := f.DeleteBranch(ctx, key("k-del"), p, "task/a"); err != nil {
		t.Errorf("DeleteBranch: %v", err)
	}
	if got, _ := f.Head(ctx, p, "task/a"); got.Exists {
		t.Errorf("branch still exists after DeleteBranch: %+v", got)
	}

	if got, err := f.RemoteURL(ctx, nil, p); err != nil || got != "https://forge.example/o/repo" {
		t.Errorf("RemoteURL = %q, %v", got, err)
	}
	f.SetGuide(p, "guide text")
	if got, err := f.ForgeGuide(ctx, nil, p); err != nil || got != "guide text" {
		t.Errorf("ForgeGuide = %q, %v", got, err)
	}
	f.SetForges([]external.Forge{{URL: "https://forge.example"}})
	if got, err := f.Forges(ctx); err != nil || len(got) != 1 {
		t.Errorf("Forges = %+v, %v", got, err)
	}
	if got, err := f.ForgeTokenCredential(ctx, "https://forge.example"); err != nil || got == "" {
		t.Errorf("ForgeTokenCredential = %q, %v", got, err)
	}
}

func TestFakeRejectsInvalidArguments(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)
	f.SetForges([]external.Forge{{URL: "https://forge.example"}})
	issue := external.IssueRef{Ref: "r"}
	req := external.CheckRequestRef{Ref: "q"}
	good := key("k-good")

	cases := map[string]func() error{
		"Register relative directory":   func() error { _, err := f.Register(ctx, "relative/dir"); return err },
		"SetObservation zero":           func() error { return f.SetObservation(ctx, p, 0) },
		"SetObservation negative":       func() error { return f.SetObservation(ctx, p, -time.Second) },
		"ProjectByName empty":           func() error { _, err := f.ProjectByName(ctx, nil, ""); return err },
		"Changes zero limit":            func() error { _, err := f.Changes(ctx, nil, p, 0, 0); return err },
		"Changes negative limit":        func() error { _, err := f.Changes(ctx, nil, p, 0, -1); return err },
		"OpenIssue empty key":           func() error { _, err := f.OpenIssue(ctx, "", p, "i", "t", "b"); return err },
		"OpenIssue blank key":           func() error { _, err := f.OpenIssue(ctx, " ", p, "i", "t", "b"); return err },
		"OpenIssue empty item":          func() error { _, err := f.OpenIssue(ctx, good, p, "", "t", "b"); return err },
		"OpenIssue empty title":         func() error { _, err := f.OpenIssue(ctx, good, p, "i", "", "b"); return err },
		"CloseIssue unknown reason":     func() error { return f.CloseIssue(ctx, good, p, issue, "other") },
		"CloseIssue empty reference":    func() error { return f.CloseIssue(ctx, good, p, external.IssueRef{}, external.CloseCompleted) },
		"ReopenIssue empty key":         func() error { return f.ReopenIssue(ctx, "", p, issue) },
		"LinkSubIssue empty key":        func() error { return f.LinkSubIssue(ctx, "", p, issue, issue) },
		"UnlinkSubIssue empty key":      func() error { return f.UnlinkSubIssue(ctx, "", p, issue, issue) },
		"StartCheck empty branch":       func() error { _, err := f.StartCheck(ctx, good, p, "", "h", "t"); return err },
		"StartCheck empty head":         func() error { _, err := f.StartCheck(ctx, good, p, "b", "", "t"); return err },
		"StartCheck empty target":       func() error { _, err := f.StartCheck(ctx, good, p, "b", "h", ""); return err },
		"RetryCheck empty reference":    func() error { return f.RetryCheck(ctx, good, p, external.CheckRequestRef{}) },
		"RetryBranchCheck empty branch": func() error { return f.RetryBranchCheck(ctx, good, p, "", "h") },
		"RetryBranchCheck empty head":   func() error { return f.RetryBranchCheck(ctx, good, p, "b", "") },
		"RetryBranchCheck empty key":    func() error { return f.RetryBranchCheck(ctx, "", p, "b", "h") },
		"BranchURL empty branch":        func() error { _, err := f.BranchURL(ctx, nil, p, ""); return err },
		"CancelCheck empty key":         func() error { return f.CancelCheck(ctx, "", p, req) },
		"CloseCheckRequest empty key":   func() error { return f.CloseCheckRequest(ctx, "", p, req) },
		"SegmentConclusion empty":       func() error { _, err := f.SegmentConclusion(ctx, p, external.CheckRequestRef{}, "h", "t"); return err },
		"SegmentConclusion empty head":  func() error { _, err := f.SegmentConclusion(ctx, p, req, "", "t"); return err },
		"BranchConclusion empty":        func() error { _, err := f.BranchConclusion(ctx, p, ""); return err },
		"Head empty":                    func() error { _, err := f.Head(ctx, p, ""); return err },
		"Contains empty branch":         func() error { _, err := f.Contains(ctx, p, "", "c"); return err },
		"Contains empty commit":         func() error { _, err := f.Contains(ctx, p, "b", ""); return err },
		"FastForward empty expected":    func() error { _, err := f.FastForward(ctx, good, p, "b", "", "n"); return err },
		"FastForward empty next":        func() error { _, err := f.FastForward(ctx, good, p, "b", "e", ""); return err },
		"FastForward empty key":         func() error { _, err := f.FastForward(ctx, "", p, "b", "e", "n"); return err },
		"DeleteBranch empty":            func() error { return f.DeleteBranch(ctx, good, p, "") },
		"ForgeTokenCredential empty":    func() error { _, err := f.ForgeTokenCredential(ctx, ""); return err },
	}
	for name, call := range cases {
		if err := call(); !errors.Is(err, external.ErrInvalid) {
			t.Errorf("%s = %v, want ErrInvalid", name, err)
		}
	}
}

func TestFakeRegistrationLifecycle(t *testing.T) {
	ctx := tenantCtx(t)
	f := externaltest.New()
	const p ids.ProjectID = "p1"
	f.SetRegistration("/repo", registration(p, "repo"), nil)

	var re *external.RegistrationError
	if _, err := f.Register(ctx, "/unknown"); !errors.As(err, &re) || !errors.Is(err, external.ErrRegistrationRefused) {
		t.Errorf("Register of an unset directory = %v, want a RegistrationError", err)
	}
	refusal := &external.RegistrationError{Reason: external.RefusedNotRepositoryRoot, Text: "no"}
	f.SetRegistration("/refused", registration("p2", "refused"), refusal)
	if _, err := f.Register(ctx, "/refused"); !errors.Is(err, external.ErrRegistrationRefused) {
		t.Errorf("Register with a configured failure = %v", err)
	}
	if _, err := f.Project(ctx, nil, "p2"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("a refused registration left project p2 visible: %v", err)
	}

	reg, err := f.Register(ctx, "/repo")
	if err != nil || reg.Project != p {
		t.Fatalf("Register = %+v, %v", reg, err)
	}
	got, err := f.Project(ctx, nil, p)
	if err != nil || !got.Pending || got.Name != "repo" {
		t.Errorf("pending Project = %+v, %v; want Pending", got, err)
	}
	if list, lerr := f.ListProjects(ctx, nil); lerr != nil || len(list) != 0 {
		t.Errorf("ListProjects before Confirm = %+v, %v; want none", list, lerr)
	}
	if _, lerr := f.ProjectByName(ctx, nil, "repo"); !errors.Is(lerr, external.ErrProjectNotFound) {
		t.Errorf("ProjectByName of a pending project = %v, want ErrProjectNotFound", lerr)
	}
	if url, lerr := f.RemoteURL(ctx, nil, p); lerr != nil || url != reg.RemoteURL {
		t.Errorf("RemoteURL of a pending project = %q, %v", url, lerr)
	}

	if err = f.Confirm(ctx, p); err != nil {
		t.Fatalf("Confirm: %v", err)
	}
	got, err = f.Project(ctx, nil, p)
	if err != nil || got.Pending || got.DefaultBranch != "main" {
		t.Errorf("confirmed Project = %+v, %v", got, err)
	}
	if list, err := f.ListProjects(ctx, nil); err != nil || len(list) != 1 || list[0].ID != p {
		t.Errorf("ListProjects after Confirm = %+v, %v", list, err)
	}
	if byName, err := f.ProjectByName(ctx, nil, "repo"); err != nil || byName.ID != p {
		t.Errorf("ProjectByName after Confirm = %+v, %v", byName, err)
	}
	if err := f.Confirm(ctx, p); err != nil {
		t.Errorf("repeated Confirm = %v, want nil", err)
	}
	if err := f.Confirm(ctx, "nobody"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Confirm of an unknown project = %v, want ErrProjectNotFound", err)
	}

	if err := f.SetObservation(ctx, p, 30*time.Second); err != nil {
		t.Errorf("SetObservation: %v", err)
	}
	if d, ok := f.Observation(p); !ok || d != 30*time.Second {
		t.Errorf("Observation = %v, %v", d, ok)
	}
	if err := f.SetObservation(ctx, "nobody", time.Minute); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("SetObservation of an unknown project = %v", err)
	}
}

func TestFakeRegistrationWithdraw(t *testing.T) {
	ctx := tenantCtx(t)
	f := externaltest.New()
	const p ids.ProjectID = "p1"
	f.SetRegistration("/repo", registration(p, "repo"), nil)
	if _, err := f.Register(ctx, "/repo"); err != nil {
		t.Fatal(err)
	}
	if err := f.Withdraw(ctx, p); err != nil {
		t.Errorf("Withdraw of a pending registration = %v", err)
	}
	if _, err := f.Project(ctx, nil, p); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Project after Withdraw = %v, want ErrProjectNotFound", err)
	}
	if err := f.Confirm(ctx, p); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Confirm after Withdraw = %v, want ErrProjectNotFound", err)
	}
	if err := f.Withdraw(ctx, p); err != nil {
		t.Errorf("Withdraw of nothing = %v, want nil", err)
	}
	if err := f.Withdraw(ctx, "never-registered"); err != nil {
		t.Errorf("Withdraw of an unknown project = %v, want nil", err)
	}
}

func TestFakeWaitChange(t *testing.T) {
	ctx := tenantCtx(t)
	f := externaltest.New()
	f.SetRegistration("/a", registration("pa", "a"), nil)
	f.SetRegistration("/b", registration("pb", "b"), nil)
	for _, dir := range []string{"/a", "/b"} {
		if _, err := f.Register(ctx, dir); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.ChangeSeq(); got != 0 {
		t.Fatalf("ChangeSeq before Confirm = %d, want 0", got)
	}

	if err := f.SetObservation(ctx, "pa", time.Minute); err != nil {
		t.Fatal(err)
	}
	f.AppendChange(external.Change{Project: "pa", Kind: external.ChangeIssueClosed})
	if got := f.ChangeSeq(); got != 0 {
		t.Errorf("ChangeSeq after observation and an appended change = %d, want 0", got)
	}

	waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	woke := make(chan uint64, 1)
	go func() {
		n, err := f.WaitChange(waitCtx, 0)
		if err != nil {
			t.Errorf("WaitChange: %v", err)
		}
		woke <- n
	}()
	if err := f.Confirm(ctx, "pa"); err != nil {
		t.Fatal(err)
	}
	if n := <-woke; n != 1 {
		t.Errorf("WaitChange woke with %d, want 1", n)
	}
	if n, err := f.WaitChange(waitCtx, 0); err != nil || n != 1 {
		t.Errorf("WaitChange(0) with sequence 1 = %d, %v; want 1 at once", n, err)
	}

	if err := f.Confirm(ctx, "pa"); err != nil {
		t.Fatal(err)
	}
	if got := f.ChangeSeq(); got != 1 {
		t.Errorf("ChangeSeq after a repeated Confirm = %d, want 1", got)
	}
	if err := f.Withdraw(ctx, "pb"); err != nil {
		t.Fatal(err)
	}
	if got := f.ChangeSeq(); got != 1 {
		t.Errorf("ChangeSeq after Withdraw = %d, want 1", got)
	}

	cancelCtx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := f.WaitChange(cancelCtx, 1); !errors.Is(err, context.Canceled) {
		t.Errorf("WaitChange on a canceled context = %v, want context.Canceled", err)
	}
}

func TestFakeChangesAppended(t *testing.T) {
	ctx := tenantCtx(t)
	f := confirmed(t, ctx, "pa")
	f.AddProject(external.Project{ID: "pb", Name: "pb"}, "")
	w := f.ChangesAppended()
	if got := w.ChangeSeq(); got != 0 {
		t.Fatalf("ChangeSeq = %d, want 0", got)
	}

	if n := f.AppendChange(external.Change{Project: "pa", Kind: external.ChangeIssueClosed}); n != 1 {
		t.Errorf("first number = %d, want 1", n)
	}
	if n := f.AppendChange(external.Change{Project: "pb", Kind: external.ChangeBranchMoved}); n != 2 {
		t.Errorf("second number = %d, want 2 (one global sequence)", n)
	}
	if n := f.AppendChange(external.Change{Project: "pa", Kind: external.ChangeIssueReopened}); n != 3 {
		t.Errorf("third number = %d, want 3", n)
	}
	if got := w.ChangeSeq(); got != 3 {
		t.Errorf("ChangeSeq = %d, want 3", got)
	}
	waitCtx, stop := context.WithTimeout(ctx, 10*time.Second)
	defer stop()
	if n, err := w.WaitChange(waitCtx, 1); err != nil || n != 3 {
		t.Errorf("WaitChange(1) = %d, %v; want 3 at once", n, err)
	}
	woke := make(chan uint64, 1)
	go func() {
		n, err := w.WaitChange(waitCtx, 3)
		if err != nil {
			t.Errorf("WaitChange: %v", err)
		}
		woke <- n
	}()
	f.AppendChange(external.Change{Project: "pa", Kind: external.ChangeIssueCommented})
	if n := <-woke; n != 4 {
		t.Errorf("WaitChange woke with %d, want 4", n)
	}

	numbers := func(after int64, limit int, project ids.ProjectID) []int64 {
		t.Helper()
		got, err := f.Changes(ctx, nil, project, after, limit)
		if err != nil {
			t.Fatalf("Changes(%d, %d): %v", after, limit, err)
		}
		var out []int64
		for _, c := range got {
			out = append(out, c.Number)
		}
		return out
	}
	if got := numbers(0, 10, "pa"); !slices.Equal(got, []int64{1, 3, 4}) {
		t.Errorf("Changes of pa = %v, want [1 3 4]", got)
	}
	if got := numbers(1, 10, "pa"); !slices.Equal(got, []int64{3, 4}) {
		t.Errorf("Changes after 1 = %v, want [3 4]", got)
	}
	if got := numbers(0, 2, "pa"); !slices.Equal(got, []int64{1, 3}) {
		t.Errorf("Changes with limit 2 = %v, want [1 3]", got)
	}
	if got := numbers(0, 10, "pb"); !slices.Equal(got, []int64{2}) {
		t.Errorf("Changes of pb = %v, want [2]", got)
	}
	if got := numbers(4, 10, "pa"); len(got) != 0 {
		t.Errorf("Changes after the last = %v, want none", got)
	}
	if _, err := f.Changes(ctx, nil, "nobody", 0, 1); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("Changes of an unknown project = %v, want ErrProjectNotFound", err)
	}
}

func TestFakeWriteIdempotency(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)

	first, err := f.OpenIssue(ctx, key("k1"), p, "i1", "title", "body")
	if err != nil {
		t.Fatal(err)
	}
	again, err := f.OpenIssue(ctx, key("k1"), p, "i1", "title", "body")
	if err != nil || again != first {
		t.Errorf("same key and content = %+v, %v; want %+v", again, err, first)
	}
	if _, err = f.OpenIssue(ctx, key("k1"), p, "i1", "other title", "body"); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key, other title = %v, want ErrMismatch", err)
	}
	if _, err = f.OpenIssue(ctx, key("k1"), p, "i2", "title", "body"); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key, other item = %v, want ErrMismatch", err)
	}

	if err = f.CloseIssue(ctx, key("k2"), p, first, external.CloseCompleted); err != nil {
		t.Fatal(err)
	}
	if err = f.CloseIssue(ctx, key("k2"), p, first, external.CloseCompleted); err != nil {
		t.Errorf("replayed CloseIssue = %v, want nil", err)
	}
	if err = f.CloseIssue(ctx, key("k2"), p, first, external.CloseNotPlanned); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key, other reason = %v, want ErrMismatch", err)
	}
	if err = f.ReopenIssue(ctx, key("k2"), p, first); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key on another operation = %v, want ErrMismatch", err)
	}
	if open, reason, _ := f.IssueOpen(first); open || reason != external.CloseCompleted {
		t.Errorf("state after a rejected reuse = open %v reason %q", open, reason)
	}

	f.SetHead(p, "b", external.BranchHead{Head: "e", Exists: true})
	ff, err := f.FastForward(ctx, key("k3"), p, "b", "e", "n")
	if err != nil || ff.Outcome != external.FastForwardSucceeded {
		t.Fatalf("FastForward = %+v, %v", ff, err)
	}
	f.SetHead(p, "b", external.BranchHead{Head: "elsewhere", Exists: true})
	ff, err = f.FastForward(ctx, key("k3"), p, "b", "e", "n")
	if err != nil || ff.Outcome != external.FastForwardSucceeded {
		t.Errorf("replayed FastForward = %+v, %v; want the first result", ff, err)
	}
	if h, _ := f.Head(ctx, p, "b"); h.Head != "elsewhere" {
		t.Errorf("a replay moved the branch to %q", h.Head)
	}
	if _, err := f.FastForward(ctx, key("k3"), p, "b", "e", "other"); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key, other next = %v, want ErrMismatch", err)
	}

	if _, err := f.OpenIssue(ctx, key("k4"), "nobody", "i", "t", "b"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("write on an unknown project = %v, want ErrProjectNotFound", err)
	}
}

func TestFakeOpenIssueSameItem(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)

	a, err := f.OpenIssue(ctx, key("k1"), p, "i1", "title", "body")
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.OpenIssue(ctx, key("k2"), p, "i1", "another title", "another body")
	if err != nil || b != a {
		t.Errorf("second key, same item = %+v, %v; want %+v", b, err, a)
	}
	c, err := f.OpenIssue(ctx, key("k3"), p, "i2", "title", "body")
	if err != nil || c == a || c.Ref == "" {
		t.Errorf("other item = %+v, %v; want a new issue", c, err)
	}
	f.AddProject(external.Project{ID: "p2", Name: "p2"}, "")
	d, err := f.OpenIssue(ctx, key("k4"), "p2", "i1", "title", "body")
	if err != nil || d == a {
		t.Errorf("same item in another project = %+v, %v; want a new issue", d, err)
	}
	if a.Ref == "" || a.URL == "" {
		t.Errorf("issue reference %+v has empty parts", a)
	}
}

func TestFakeStartCheckSameBranch(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)

	a, err := f.StartCheck(ctx, key("k1"), p, "task/a", "h1", "main")
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.StartCheck(ctx, key("k2"), p, "task/a", "h1", "main")
	if err != nil || b != a {
		t.Errorf("second key, same branch and head = %+v, %v; want %+v", b, err, a)
	}
	if _, err = f.StartCheck(ctx, key("k3"), p, "task/a", "h2", "main"); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same branch, other head = %v, want ErrMismatch", err)
	}
	c, err := f.StartCheck(ctx, key("k4"), p, "task/b", "h1", "main")
	if err != nil || c == a {
		t.Errorf("other branch = %+v, %v; want a new request", c, err)
	}
	if a.Ref == "" || a.URL == "" {
		t.Errorf("request reference %+v has empty parts", a)
	}
}

func TestFakeFastForward(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)
	f.SetHead(p, "b", external.BranchHead{Head: "e", Exists: true})

	head := func() string {
		t.Helper()
		h, err := f.Head(ctx, p, "b")
		if err != nil {
			t.Fatal(err)
		}
		return h.Head
	}

	res, err := f.FastForward(ctx, key("k1"), p, "b", "e", "n")
	if err != nil || res.Outcome != external.FastForwardSucceeded {
		t.Fatalf("from expected = %+v, %v; want succeeded", res, err)
	}
	if got := head(); got != "n" {
		t.Errorf("head after success = %q, want n", got)
	}

	res, err = f.FastForward(ctx, key("k2"), p, "b", "e", "n")
	if err != nil || res.Outcome != external.FastForwardSucceeded {
		t.Errorf("already at next = %+v, %v; want succeeded", res, err)
	}
	if got := head(); got != "n" {
		t.Errorf("head after an idempotent success = %q, want n", got)
	}

	res, err = f.FastForward(ctx, key("k3"), p, "b", "x", "y")
	if err != nil || res.Outcome != external.FastForwardHeadMoved {
		t.Errorf("elsewhere = %+v, %v; want head-moved", res, err)
	}
	if got := head(); got != "n" {
		t.Errorf("head after head-moved = %q, want n", got)
	}

	res, err = f.FastForward(ctx, key("k4"), p, "missing", "x", "y")
	if err != nil || res.Outcome != external.FastForwardHeadMoved {
		t.Errorf("missing branch = %+v, %v; want head-moved", res, err)
	}
}

func TestFakeInjectsErrors(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)
	f.SetHead(p, "b", external.BranchHead{Head: "h", Exists: true})
	boom := errors.New("boom")

	f.FailNext(externaltest.MethodHead, boom)
	if _, err := f.Head(ctx, p, "b"); !errors.Is(err, boom) {
		t.Errorf("first Head after FailNext = %v, want boom", err)
	}
	if _, err := f.Head(ctx, p, "b"); err != nil {
		t.Errorf("second Head after FailNext = %v, want nil", err)
	}

	f.FailAlways(externaltest.MethodHead, boom)
	for i := range 3 {
		if _, err := f.Head(ctx, p, "b"); !errors.Is(err, boom) {
			t.Errorf("Head %d under FailAlways = %v, want boom", i, err)
		}
	}
	if _, err := f.Contains(ctx, p, "b", "c"); err != nil {
		t.Errorf("another method under FailAlways of Head = %v", err)
	}
	f.FailAlways(externaltest.MethodHead, nil)
	if _, err := f.Head(ctx, p, "b"); err != nil {
		t.Errorf("Head after clearing FailAlways = %v", err)
	}

	f.FailNext(externaltest.MethodHead, boom)
	f.FailNext(externaltest.MethodHead, nil)
	if _, err := f.Head(ctx, p, "b"); err != nil {
		t.Errorf("Head after clearing FailNext = %v", err)
	}

	f.FailNext(externaltest.MethodOpenIssue, external.ErrRateLimited)
	if _, err := f.OpenIssue(ctx, key("k1"), p, "i1", "t", "b"); !errors.Is(err, external.ErrRateLimited) {
		t.Errorf("injected OpenIssue = %v, want ErrRateLimited", err)
	}
	ref, err := f.OpenIssue(ctx, key("k1"), p, "i1", "t", "b")
	if err != nil {
		t.Fatalf("retry with the same key after an injected failure = %v; a failed call must leave no trace", err)
	}
	if _, _, ok := f.IssueOpen(ref); !ok {
		t.Error("retry did not create the issue")
	}

	f.FailNext(externaltest.MethodFastForward, boom)
	if _, err := f.FastForward(ctx, key("k2"), p, "b", "h", "n"); !errors.Is(err, boom) {
		t.Fatalf("injected FastForward = %v", err)
	}
	if h, _ := f.Head(ctx, p, "b"); h.Head != "h" {
		t.Errorf("an injected failure moved the branch to %q", h.Head)
	}
}

func TestFakeRecordsCalls(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)
	tx := &gorm.DB{}

	if _, err := f.Project(ctx, tx, p); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Project(ctx, nil, "nobody"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Fatal(err)
	}
	if _, err := f.Changes(ctx, tx, p, 5, 7); err != nil {
		t.Fatal(err)
	}
	if _, err := f.OpenIssue(ctx, key("k1"), p, "i1", "title", "body"); err != nil {
		t.Fatal(err)
	}
	f.FailNext(externaltest.MethodHead, errors.New("boom"))
	_, _ = f.Head(ctx, p, "b")

	calls := f.Calls()
	if len(calls) != 5 {
		t.Fatalf("recorded %d calls, want 5: %+v", len(calls), calls)
	}
	if c := calls[0]; c.Method != externaltest.MethodProject || c.Tx != tx || c.Project != p {
		t.Errorf("call 0 = %+v; want Project with the tx pointer passed through", c)
	}
	if c := calls[1]; c.Method != externaltest.MethodProject || c.Tx != nil || c.Project != "nobody" {
		t.Errorf("call 1 (failed) = %+v; want Project of nobody with a nil tx", c)
	}
	if c := calls[2]; c.Method != externaltest.MethodChanges || c.Tx != tx || !slices.Equal(c.Args, []any{int64(5), 7}) {
		t.Errorf("call 2 = %+v; want Changes with args 5 and 7", c)
	}
	if c := calls[3]; c.Method != externaltest.MethodOpenIssue || c.Key != "k1" || c.Project != p ||
		!slices.Equal(c.Args, []any{ids.ItemID("i1"), "title", "body"}) {
		t.Errorf("call 3 = %+v; want OpenIssue with key, project and arguments", c)
	}
	if c := calls[4]; c.Method != externaltest.MethodHead {
		t.Errorf("call 4 (injected failure) = %+v; want Head", c)
	}

	calls[0].Method = "changed"
	if got := f.Calls()[0].Method; got != externaltest.MethodProject {
		t.Errorf("mutating the returned slice changed the record: %q", got)
	}
}

func TestFakeConcurrentUse(t *testing.T) {
	ctx := tenantCtx(t)
	const workers, rounds = 8, 20
	f := externaltest.New()
	for w := range workers {
		f.SetRegistration(fmt.Sprintf("/repo/%d", w), registration(ids.ProjectID(fmt.Sprintf("r%d", w)), fmt.Sprintf("repo-%d", w)), nil)
	}
	f.SetForges([]external.Forge{{URL: "https://forge.example"}})

	const callsPerRound = 25
	var wg sync.WaitGroup
	waitCtx, stop := context.WithTimeout(ctx, 30*time.Second)
	defer stop()
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			p := ids.ProjectID(fmt.Sprintf("r%d", w))
			check := func(name string, err error) {
				if err != nil {
					t.Errorf("worker %d %s: %v", w, name, err)
				}
			}
			_, err := f.Register(ctx, fmt.Sprintf("/repo/%d", w))
			check("Register", err)
			check("Confirm", f.Confirm(ctx, p))
			f.SetHead(p, "b", external.BranchHead{Head: "h0", Exists: true})
			for i := range rounds {
				k := func(op string) ids.IdempotencyKey { return key(fmt.Sprintf("w%d-r%d-%s", w, i, op)) }
				check("SetObservation", f.SetObservation(ctx, p, time.Minute))
				_, err := f.Project(ctx, nil, p)
				check("Project", err)
				_, err = f.ProjectByName(ctx, nil, fmt.Sprintf("repo-%d", w))
				check("ProjectByName", err)
				_, err = f.ListProjects(ctx, nil)
				check("ListProjects", err)
				f.AppendChange(external.Change{Project: p, Kind: external.ChangeIssueClosed})
				_, err = f.Changes(ctx, nil, p, 0, 5)
				check("Changes", err)
				_, err = f.State(ctx, nil, p)
				check("State", err)
				issue, err := f.OpenIssue(ctx, k("open"), p, ids.ItemID(fmt.Sprintf("i%d", i)), "t", "b")
				check("OpenIssue", err)
				check("CloseIssue", f.CloseIssue(ctx, k("close"), p, issue, external.CloseCompleted))
				check("ReopenIssue", f.ReopenIssue(ctx, k("reopen"), p, issue))
				check("LinkSubIssue", f.LinkSubIssue(ctx, k("link"), p, issue, issue))
				check("UnlinkSubIssue", f.UnlinkSubIssue(ctx, k("unlink"), p, issue, issue))
				req, err := f.StartCheck(ctx, k("start"), p, fmt.Sprintf("task/%d", i), "h", "main")
				check("StartCheck", err)
				check("RetryCheck", f.RetryCheck(ctx, k("retry"), p, req))
				check("CancelCheck", f.CancelCheck(ctx, k("cancel"), p, req))
				check("CloseCheckRequest", f.CloseCheckRequest(ctx, k("closereq"), p, req))
				_, err = f.SegmentConclusion(ctx, p, req, "h", "main")
				check("SegmentConclusion", err)
				_, err = f.BranchConclusion(ctx, p, "b")
				check("BranchConclusion", err)
				_, err = f.Capacity(ctx, p)
				check("Capacity", err)
				_, err = f.Head(ctx, p, "b")
				check("Head", err)
				_, err = f.Contains(ctx, p, "b", "c")
				check("Contains", err)
				head := fmt.Sprintf("h%d", i)
				next := fmt.Sprintf("h%d", i+1)
				_, err = f.FastForward(ctx, k("ff"), p, "b", head, next)
				check("FastForward", err)
				_, err = f.RemoteURL(ctx, nil, p)
				check("RemoteURL", err)
				_, err = f.ForgeGuide(ctx, nil, p)
				check("ForgeGuide", err)
				_, err = f.Forges(ctx)
				check("Forges", err)
				_, err = f.ForgeTokenCredential(ctx, "https://forge.example")
				check("ForgeTokenCredential", err)
				_ = f.Calls()
				_ = f.ChangeSeq()
			}
			check("DeleteBranch", f.DeleteBranch(ctx, key(fmt.Sprintf("w%d-del", w)), p, "b"))
			if _, err := f.WaitChange(waitCtx, 0); err != nil {
				t.Errorf("worker %d WaitChange: %v", w, err)
			}
			if _, err := f.ChangesAppended().WaitChange(waitCtx, 0); err != nil {
				t.Errorf("worker %d ChangesAppended.WaitChange: %v", w, err)
			}
		}()
	}
	wg.Wait()

	want := workers * (2 + rounds*callsPerRound + 1)
	if got := len(f.Calls()); got != want {
		t.Errorf("recorded %d calls, want %d", got, want)
	}
	if got := f.ChangesAppended().ChangeSeq(); got != workers*rounds {
		t.Errorf("ChangesAppended sequence = %d, want %d", got, workers*rounds)
	}
	if got := f.ChangeSeq(); got != workers {
		t.Errorf("dashboard sequence = %d, want %d", got, workers)
	}
}

func TestFakeRetryCheck(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)
	req, err := f.StartCheck(ctx, key("k-start"), p, "task/a", "h1", "main")
	if err != nil {
		t.Fatalf("StartCheck: %v", err)
	}

	if err = f.RetryCheck(ctx, key("k0"), p, req); err != nil {
		t.Fatalf("nothing to re-run = %v, want nil", err)
	}
	if got := f.Reruns(req); got != 0 {
		t.Errorf("nothing to re-run counted %d", got)
	}

	failed := external.SegmentConclusion{
		Conclusion:  external.Conclusion{State: external.ConclusionFailed, Evidence: []external.Evidence{{Check: "build", Retryable: true}}},
		RequestOpen: true,
	}
	f.SetSegmentConclusion(p, req, "h1", failed)
	if err = f.RetryCheck(ctx, key("k1"), p, req); err != nil {
		t.Fatal(err)
	}
	if got := f.Reruns(req); got != 1 {
		t.Errorf("count = %d, want 1", got)
	}
	c, err := f.SegmentConclusion(ctx, p, req, "h1", "main")
	if err != nil || c.State != external.ConclusionPending || len(c.Runs) != 0 || len(c.Evidence) != 0 || !c.RequestOpen {
		t.Errorf("conclusion after the re-run = %+v, %v; want pending without runs or evidence, request open", c, err)
	}
	if err = f.RetryCheck(ctx, key("k1"), p, req); err != nil || f.Reruns(req) != 1 {
		t.Errorf("same key again = %v, count %d; want nil and 1", err, f.Reruns(req))
	}
	if err = f.RetryCheck(ctx, key("k2"), p, req); err != nil || f.Reruns(req) != 1 {
		t.Errorf("new key after the re-run = %v, count %d; want nil and 1", err, f.Reruns(req))
	}

	f.SetSegmentConclusion(p, req, "h1", external.SegmentConclusion{Conclusion: external.Conclusion{
		State:    external.ConclusionFailed,
		Evidence: []external.Evidence{{Check: "build"}},
	}})
	if err = f.RetryCheck(ctx, key("k3"), p, req); err != nil || f.Reruns(req) != 1 {
		t.Errorf("failed without a retryable check = %v, count %d; want nil and 1", err, f.Reruns(req))
	}
}

func TestFakeRetryBranchCheck(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)
	failed := external.BranchConclusion{Head: "h1", Conclusion: external.Conclusion{
		State:    external.ConclusionFailed,
		Evidence: []external.Evidence{{Check: "build", Retryable: true}},
	}}

	if err := f.RetryBranchCheck(ctx, key("k0"), p, "main", "h1"); err != nil {
		t.Fatalf("nothing to re-run = %v, want nil", err)
	}
	if got := f.BranchReruns(p, "main", "h1"); got != 0 {
		t.Errorf("nothing to re-run counted %d", got)
	}

	f.SetBranchConclusion(p, "main", failed)
	if err := f.RetryBranchCheck(ctx, key("k1"), p, "main", "other"); err != nil || f.BranchReruns(p, "main", "other") != 0 {
		t.Errorf("another head = %v, count %d; want nil and 0", err, f.BranchReruns(p, "main", "other"))
	}
	if err := f.RetryBranchCheck(ctx, key("k2"), p, "main", "h1"); err != nil {
		t.Fatal(err)
	}
	if got := f.BranchReruns(p, "main", "h1"); got != 1 {
		t.Errorf("count = %d, want 1", got)
	}
	if err := f.RetryBranchCheck(ctx, key("k2"), p, "main", "h1"); err != nil || f.BranchReruns(p, "main", "h1") != 1 {
		t.Errorf("same key again = %v, count %d; want nil and 1", err, f.BranchReruns(p, "main", "h1"))
	}
	c, err := f.BranchConclusion(ctx, p, "main")
	if err != nil || c.Head != "h1" || c.State != external.ConclusionPending || len(c.Runs) != 0 || len(c.Evidence) != 0 {
		t.Errorf("conclusion after the re-run = %+v, %v; want pending without runs or evidence", c, err)
	}
	if err := f.RetryBranchCheck(ctx, key("k3"), p, "main", "h1"); err != nil || f.BranchReruns(p, "main", "h1") != 1 {
		t.Errorf("new key after the re-run = %v, count %d; want nil and 1", err, f.BranchReruns(p, "main", "h1"))
	}

	f.SetBranchConclusion(p, "main", external.BranchConclusion{Head: "h1", Conclusion: external.Conclusion{
		State:    external.ConclusionFailed,
		Evidence: []external.Evidence{{Check: "build"}},
	}})
	if err := f.RetryBranchCheck(ctx, key("k4"), p, "main", "h1"); err != nil || f.BranchReruns(p, "main", "h1") != 1 {
		t.Errorf("failed without a retryable check = %v, count %d; want nil and 1", err, f.BranchReruns(p, "main", "h1"))
	}

	if err := f.RetryBranchCheck(ctx, key("k2"), p, "main", "h2"); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key, other head = %v, want ErrMismatch", err)
	}
	if err := f.RetryBranchCheck(ctx, key("k2"), p, "dev", "h1"); !errors.Is(err, external.ErrMismatch) {
		t.Errorf("same key, other branch = %v, want ErrMismatch", err)
	}
	if err := f.RetryBranchCheck(ctx, key("k5"), "nope", "main", "h1"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("unknown project = %v, want ErrProjectNotFound", err)
	}

	f.SetBranchConclusion(p, "main", failed)
	f.FailNext(externaltest.MethodRetryBranchCheck, external.ErrRateLimited)
	if err := f.RetryBranchCheck(ctx, key("k6"), p, "main", "h1"); !errors.Is(err, external.ErrRateLimited) {
		t.Errorf("injected error = %v, want ErrRateLimited", err)
	}
	if got := f.BranchReruns(p, "main", "h1"); got != 1 {
		t.Errorf("an injected error counted: %d", got)
	}
	last := f.Calls()[len(f.Calls())-1]
	if last.Method != externaltest.MethodRetryBranchCheck || last.Project != p || last.Key != key("k6") || len(last.Args) != 2 || last.Args[0] != "main" || last.Args[1] != "h1" {
		t.Errorf("recorded call = %+v", last)
	}
	if err := f.RetryBranchCheck(ctx, key("k6"), p, "main", "h1"); err != nil || f.BranchReruns(p, "main", "h1") != 2 {
		t.Errorf("the key after an injected error = %v, count %d; want nil and 2", err, f.BranchReruns(p, "main", "h1"))
	}
}

func TestFakeBranchURL(t *testing.T) {
	ctx := tenantCtx(t)
	const p ids.ProjectID = "p1"
	f := confirmed(t, ctx, p)

	tx := &gorm.DB{}
	got, err := f.BranchURL(ctx, tx, p, "feature/x")
	if want := "https://forge.example/p1/branches/feature/x"; err != nil || got != want {
		t.Errorf("BranchURL = %q, %v; want %q", got, err, want)
	}
	last := f.Calls()[len(f.Calls())-1]
	if last.Method != externaltest.MethodBranchURL || last.Tx != tx || last.Project != p {
		t.Errorf("recorded call = %+v", last)
	}

	const q ids.ProjectID = "p2"
	f.SetRegistration("/repo2", registration(q, "repo2"), nil)
	if _, err := f.Register(ctx, "/repo2"); err != nil {
		t.Fatal(err)
	}
	if got, err := f.BranchURL(ctx, nil, q, "main"); err != nil || got != "https://forge.example/p2/branches/main" {
		t.Errorf("pending first registration = %q, %v", got, err)
	}
	if _, err := f.BranchURL(ctx, nil, p, ""); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("empty branch = %v, want ErrInvalid", err)
	}
	if _, err := f.BranchURL(ctx, nil, "nope", "main"); !errors.Is(err, external.ErrProjectNotFound) {
		t.Errorf("unknown project = %v, want ErrProjectNotFound", err)
	}
	f.FailNext(externaltest.MethodBranchURL, external.ErrUnreachable)
	if _, err := f.BranchURL(ctx, nil, p, "main"); !errors.Is(err, external.ErrUnreachable) {
		t.Errorf("injected error = %v, want ErrUnreachable", err)
	}
}
