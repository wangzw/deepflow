package writestest

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/internal/writes"
)

// Fixture is a store under test. Enter returns a context carrying tenant id;
// the caller builds it with speed's tenanttest.Enter, which this package may
// not import.
type Fixture struct {
	Store writes.Store
	Enter func(t *testing.T, id tenant.ID) context.Context
}

const (
	tenantA tenant.ID     = "contract-tenant-a"
	tenantB tenant.ID     = "contract-tenant-b"
	proj    ids.ProjectID = "project-1"
)

var epoch = time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

var sentinels = []error{
	external.ErrInvalid, external.ErrProjectNotFound, external.ErrUnknownForge,
	external.ErrTokenInvalid, external.ErrRateLimited, external.ErrUnreachable,
	external.ErrUnknown, external.ErrNotFound, external.ErrRejected,
	external.ErrMismatch, external.ErrNotApplied,
}

func openRecord(key string, item ids.ItemID, state writes.State, at time.Time) writes.Record {
	return writes.Record{
		Key:     ids.IdempotencyKey(key),
		Project: proj,
		Op:      forge.Op{Kind: forge.OpOpenIssue, Item: item, Title: "title", Body: "body"},
		Digest:  "digest-" + key,
		State:   state,
		Sent:    forge.Sent{At: at},
	}
}

func closeRequestRecord(key, ref string, state writes.State) writes.Record {
	return writes.Record{
		Key:     ids.IdempotencyKey(key),
		Project: proj,
		Op:      forge.Op{Kind: forge.OpCloseCheckRequest, Request: external.CheckRequestRef{Ref: ref}},
		Digest:  "digest-" + key,
		State:   state,
		Sent:    forge.Sent{At: epoch},
	}
}

func sameRecord(a, b writes.Record) bool {
	return a.Key == b.Key && a.Project == b.Project && a.Op == b.Op && a.Digest == b.Digest &&
		a.State == b.State && a.Sent.At.Equal(b.Sent.At) && a.Sent.Reruns == b.Sent.Reruns &&
		a.Outcome == b.Outcome && a.Failure == b.Failure && a.Text == b.Text
}

// RunStoreContract runs the subtests every writes.Store satisfies. open is
// called once per subtest and returns a fresh, empty store.
func RunStoreContract(t *testing.T, open func(t *testing.T) Fixture) {
	t.Helper()
	cases := []struct {
		name string
		run  func(t *testing.T, f Fixture)
	}{
		{"TenantRequired", contractTenantRequired},
		{"TenantIsolation", contractTenantIsolation},
		{"PutInsertsAndReplaces", contractPutReplaces},
		{"SucceededIsFinal", contractSucceededFinal},
		{"PutInvalidRecord", contractPutInvalid},
		{"PutRecordsIssueRow", contractPutIssue},
		{"FailingPutWritesNeither", contractFailingPut},
		{"MappedItemKeepsIssue", contractMappedKeeps},
		{"PendingOpens", contractPendingOpens},
		{"ClosedByService", contractClosedByService},
		{"AddTargetBranchIdempotent", contractTargetBranch},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { c.run(t, open(t)) })
	}
}

func contractTenantRequired(t *testing.T, f Fixture) {
	ctx := context.Background()
	check := func(name string, err error) {
		t.Helper()
		if err == nil {
			t.Errorf("%s without a tenant returned nil", name)
			return
		}
		for _, s := range sentinels {
			if errors.Is(err, s) {
				t.Errorf("%s without a tenant matches %v; want none of the sentinels", name, s)
			}
		}
	}
	_, _, err := f.Store.Record(ctx, "k")
	check("Record", err)
	check("Put", f.Store.Put(ctx, openRecord("k", "item", writes.StateSent, epoch), nil))
	_, _, err = f.Store.IssueOf(ctx, proj, "item")
	check("IssueOf", err)
	_, err = f.Store.PendingOpens(ctx, proj, "item")
	check("PendingOpens", err)
	_, err = f.Store.ClosedByService(ctx, proj, external.CheckRequestRef{Ref: "r"})
	check("ClosedByService", err)
	check("AddTargetBranch", f.Store.AddTargetBranch(ctx, proj, "main"))
}

func contractTenantIsolation(t *testing.T, f Fixture) {
	a, b := f.Enter(t, tenantA), f.Enter(t, tenantB)
	issue := external.IssueState{Item: "item", Issue: external.IssueRef{Ref: "i1"}, Open: true}
	put(t, f, a, openRecord("k1", "item", writes.StateSucceeded, epoch), &issue)
	put(t, f, a, closeRequestRecord("k2", "req", writes.StateSent), nil)
	put(t, f, a, openRecord("k3", "item", writes.StateSent, epoch), nil)
	if _, ok, err := f.Store.Record(b, "k1"); err != nil || ok {
		t.Errorf("Record from the other tenant = %v, %v; want no record", ok, err)
	}
	if _, ok, err := f.Store.IssueOf(b, proj, "item"); err != nil || ok {
		t.Errorf("IssueOf from the other tenant = %v, %v; want none", ok, err)
	}
	if got, err := f.Store.PendingOpens(b, proj, "item"); err != nil || len(got) != 0 {
		t.Errorf("PendingOpens from the other tenant = %v, %v; want none", got, err)
	}
	if got, err := f.Store.ClosedByService(b, proj, external.CheckRequestRef{Ref: "req"}); err != nil || got {
		t.Errorf("ClosedByService from the other tenant = %v, %v; want false", got, err)
	}
	put(t, f, b, openRecord("k1", "item", writes.StateFailed, epoch), nil)
	got, _, _ := f.Store.Record(a, "k1")
	if got.State != writes.StateSucceeded {
		t.Errorf("a put in the other tenant changed this tenant's record to %q", got.State)
	}
}

func contractPutReplaces(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	if _, ok, err := f.Store.Record(ctx, "k1"); err != nil || ok {
		t.Fatalf("Record of an unknown key = %v, %v; want no record", ok, err)
	}
	r := openRecord("k1", "item", writes.StateSent, epoch)
	r.Sent.Reruns = 3
	put(t, f, ctx, r, nil)
	got := record(t, f, ctx, "k1")
	if !sameRecord(got, r) {
		t.Errorf("Record = %+v, want %+v", got, r)
	}
	r.State = writes.StateFailed
	r.Failure = external.CauseRejected
	r.Text = "refused"
	put(t, f, ctx, r, nil)
	if got := record(t, f, ctx, "k1"); !sameRecord(got, r) {
		t.Errorf("replaced Record = %+v, want %+v", got, r)
	}
	r.State = writes.StateSucceeded
	r.Failure, r.Text = "", ""
	r.Outcome = forge.Outcome{Issue: external.IssueRef{Ref: "i1", URL: "u1"}}
	put(t, f, ctx, r, nil)
	if got := record(t, f, ctx, "k1"); !sameRecord(got, r) {
		t.Errorf("succeeded Record = %+v, want %+v", got, r)
	}
}

func contractSucceededFinal(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	r := openRecord("k1", "item", writes.StateSucceeded, epoch)
	r.Outcome = forge.Outcome{Issue: external.IssueRef{Ref: "i1"}}
	put(t, f, ctx, r, nil)
	for _, state := range []writes.State{writes.StateSent, writes.StateFailed, writes.StateSucceeded} {
		later := r
		later.State = state
		later.Outcome = forge.Outcome{Issue: external.IssueRef{Ref: "other"}}
		issue := external.IssueState{Item: "item2", Issue: external.IssueRef{Ref: "other"}, Open: true}
		if err := f.Store.Put(ctx, later, &issue); err == nil {
			t.Errorf("Put over a succeeded record as %q returned nil", state)
		}
	}
	if got := record(t, f, ctx, "k1"); !sameRecord(got, r) {
		t.Errorf("Record after refused puts = %+v, want %+v", got, r)
	}
	if _, ok, _ := f.Store.IssueOf(ctx, proj, "item2"); ok {
		t.Error("a refused Put recorded an issue row")
	}
}

func contractPutInvalid(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	issue := external.IssueState{Item: "item", Issue: external.IssueRef{Ref: "i1"}, Open: true}
	if err := f.Store.Put(ctx, openRecord("", "item", writes.StateSent, epoch), &issue); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("Put with an empty key = %v, want ErrInvalid", err)
	}
	if err := f.Store.Put(ctx, openRecord("k1", "item", "bogus", epoch), &issue); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("Put with an invalid state = %v, want ErrInvalid", err)
	}
	if _, ok, _ := f.Store.Record(ctx, "k1"); ok {
		t.Error("an invalid Put left a record")
	}
	if _, ok, _ := f.Store.IssueOf(ctx, proj, "item"); ok {
		t.Error("an invalid Put left an issue row")
	}
}

func contractPutIssue(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	if _, ok, err := f.Store.IssueOf(ctx, proj, "item"); err != nil || ok {
		t.Fatalf("IssueOf before any put = %v, %v; want none", ok, err)
	}
	ref := external.IssueRef{Ref: "i1", URL: "u1"}
	put(t, f, ctx, openRecord("k1", "item", writes.StateSucceeded, epoch), &external.IssueState{Item: "item", Issue: ref, Open: true})
	got, ok, err := f.Store.IssueOf(ctx, proj, "item")
	if err != nil || !ok || got != ref {
		t.Errorf("IssueOf = %+v, %v, %v; want %+v", got, ok, err, ref)
	}
	if _, ok, _ := f.Store.IssueOf(ctx, "project-2", "item"); ok {
		t.Error("IssueOf found the issue under another project")
	}
}

func contractFailingPut(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	issue := external.IssueState{Item: "item", Issue: external.IssueRef{Ref: "i1"}, Open: true}
	bad := openRecord("k1", "item", writes.StateSucceeded, epoch)
	bad.State = "bogus"
	if err := f.Store.Put(ctx, bad, &issue); err == nil {
		t.Fatal("Put with an invalid state returned nil")
	}
	if _, ok, _ := f.Store.IssueOf(ctx, proj, "item"); ok {
		t.Error("a failing Put recorded the issue row")
	}
	if _, ok, _ := f.Store.Record(ctx, "k1"); ok {
		t.Error("a failing Put recorded the record")
	}
}

func contractMappedKeeps(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	first := external.IssueRef{Ref: "i1"}
	put(t, f, ctx, openRecord("k1", "item", writes.StateSucceeded, epoch), &external.IssueState{Item: "item", Issue: first, Open: true})
	put(t, f, ctx, openRecord("k2", "item", writes.StateSucceeded, epoch), &external.IssueState{Item: "item", Issue: external.IssueRef{Ref: "i2"}, Open: true})
	if got, _, _ := f.Store.IssueOf(ctx, proj, "item"); got != first {
		t.Errorf("IssueOf = %+v, want the first issue %+v", got, first)
	}
	if got := record(t, f, ctx, "k2"); got.State != writes.StateSucceeded {
		t.Errorf("the second record is %q, want it stored as put", got.State)
	}
}

func contractPendingOpens(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	put(t, f, ctx, openRecord("late", "item", writes.StateSent, epoch.Add(2*time.Minute)), nil)
	put(t, f, ctx, openRecord("early", "item", writes.StateSent, epoch), nil)
	put(t, f, ctx, openRecord("done", "item", writes.StateSucceeded, epoch), nil)
	put(t, f, ctx, openRecord("failed", "item", writes.StateFailed, epoch), nil)
	put(t, f, ctx, openRecord("other-item", "item2", writes.StateSent, epoch), nil)
	put(t, f, ctx, closeRequestRecord("close", "req", writes.StateSent), nil)
	elsewhere := openRecord("other-project", "item", writes.StateSent, epoch)
	elsewhere.Project = "project-2"
	put(t, f, ctx, elsewhere, nil)
	got, err := f.Store.PendingOpens(ctx, proj, "item")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Key != "early" || got[1].Key != "late" {
		t.Errorf("PendingOpens = %+v, want early then late", got)
	}
	if got, err := f.Store.PendingOpens(ctx, proj, "none"); err != nil || len(got) != 0 {
		t.Errorf("PendingOpens of an unknown item = %v, %v; want none", got, err)
	}
}

func contractClosedByService(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	req := external.CheckRequestRef{Ref: "req", URL: "differs"}
	closed := func() bool {
		t.Helper()
		got, err := f.Store.ClosedByService(ctx, proj, req)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if closed() {
		t.Error("ClosedByService is true with no record")
	}
	put(t, f, ctx, closeRequestRecord("k-other", "other-req", writes.StateSucceeded), nil)
	cancel := closeRequestRecord("k-cancel", "req", writes.StateSucceeded)
	cancel.Op = forge.Op{Kind: forge.OpCancelCheck, Request: external.CheckRequestRef{Ref: "req"}}
	put(t, f, ctx, cancel, nil)
	put(t, f, ctx, closeRequestRecord("k1", "req", writes.StateFailed), nil)
	if closed() {
		t.Error("ClosedByService is true for another request, another kind or a failed close")
	}
	put(t, f, ctx, closeRequestRecord("k1", "req", writes.StateSent), nil)
	if !closed() {
		t.Error("ClosedByService is false for a sent close")
	}
	put(t, f, ctx, closeRequestRecord("k1", "req", writes.StateSucceeded), nil)
	if !closed() {
		t.Error("ClosedByService is false for a succeeded close")
	}
	if got, _ := f.Store.ClosedByService(ctx, "project-2", req); got {
		t.Error("ClosedByService is true under another project")
	}
}

func contractTargetBranch(t *testing.T, f Fixture) {
	ctx := f.Enter(t, tenantA)
	for range 2 {
		if err := f.Store.AddTargetBranch(ctx, proj, "main"); err != nil {
			t.Fatalf("AddTargetBranch: %v", err)
		}
	}
	if err := f.Store.AddTargetBranch(ctx, proj, ""); !errors.Is(err, external.ErrInvalid) {
		t.Errorf("AddTargetBranch with an empty branch = %v, want ErrInvalid", err)
	}
}

func put(t *testing.T, f Fixture, ctx context.Context, r writes.Record, issue *external.IssueState) {
	t.Helper()
	if err := f.Store.Put(ctx, r, issue); err != nil {
		t.Fatalf("Put %q: %v", r.Key, err)
	}
}

func record(t *testing.T, f Fixture, ctx context.Context, key ids.IdempotencyKey) writes.Record {
	t.Helper()
	r, ok, err := f.Store.Record(ctx, key)
	if err != nil || !ok {
		t.Fatalf("Record %q = %v, %v; want a record", key, ok, err)
	}
	return r
}
