package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/externaltest"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	externalRoot   = "/work/project-a"
	externalRemote = "https://forge.example/acme/repo.git"
)

var externalPortErrors = []error{
	port.ErrProjectNotFound, port.ErrRegistrationRefused, port.ErrTokenInvalid, port.ErrRateLimited,
	port.ErrUnreachable, port.ErrUnknownResult, port.ErrIssueNotFound, port.ErrRejected,
	port.ErrMismatch, port.ErrInvalidRequest,
}

var externalAt = time.Date(2027, 1, 2, 9, 30, 0, 0, time.UTC)

type externalRig struct {
	fake    *externaltest.Fake
	adapter port.External
	project ids.ProjectID
	ctx     context.Context
}

func newExternalRig(t *testing.T) *externalRig {
	t.Helper()
	fake := externaltest.New()
	project := ids.New[ids.ProjectID]()
	fake.AddProject(external.Project{
		ID: project, Name: "repo", Root: externalRoot, MemoryDir: externalRoot + "/memory", DefaultBranch: "main",
	}, externalRemote)
	return &externalRig{
		fake:    fake,
		adapter: NewExternal(fake, fake, fake, fake),
		project: project,
		ctx:     tenanttest.Enter(t, context.Background(), "tenant-a"),
	}
}

func checkExternalEnum[P, E ~string](t *testing.T, e externalEnum[P, E], ports []P, externals []E) {
	t.Helper()
	if len(ports) != len(externals) || len(e.toExternal) != len(ports) || len(e.toPort) != len(externals) {
		t.Errorf("%s: %d port values, %d external values, table %d and %d entries",
			e.name, len(ports), len(externals), len(e.toExternal), len(e.toPort))
	}
	for _, p := range ports {
		if v, ok := e.toExternal[p]; !ok || string(v) != string(p) {
			t.Errorf("%s: port %q maps to external %q (%v), want the same text", e.name, p, v, ok)
		}
	}
	for _, v := range externals {
		if p, ok := e.toPort[v]; !ok || string(p) != string(v) {
			t.Errorf("%s: external %q maps to port %q (%v), want the same text", e.name, v, p, ok)
		}
	}
}

func checkExternalErr(t *testing.T, what string, err, want error) {
	t.Helper()
	for _, e := range externalPortErrors {
		if errors.Is(err, e) != errors.Is(want, e) {
			t.Errorf("%s: error %v: errors.Is(%v) = %v", what, err, e, errors.Is(err, e))
		}
	}
}

func TestExternalEnumsTotal(t *testing.T) {
	checkExternalEnum(t, externalChangeKinds, port.ExternalChangeKind("").Values(), []external.ChangeKind{
		external.ChangeIssueCommented, external.ChangeIssueClosed, external.ChangeIssueReopened,
		external.ChangeBranchMoved, external.ChangeTokenInvalid, external.ChangeTokenRestored,
	})
	checkExternalEnum(t, externalCloseReasons, port.CloseReason("").Values(),
		[]external.CloseReason{external.CloseCompleted, external.CloseNotPlanned})
	checkExternalEnum(t, externalTokenFailures, port.TokenFailure("").Values(),
		[]external.TokenFailure{external.TokenUnobtainable, external.TokenRejected})
	checkExternalEnum(t, externalRefusals, port.RefusalReason("").Values(), []external.RefusalReason{
		external.RefusedNotRepositoryRoot, external.RefusedNoOrigin, external.RefusedCredentialsInRemote,
		external.RefusedUnsupportedForge, external.RefusedShallowClone, external.RefusedTokenUnobtainable,
		external.RefusedRepositoryUnreadable, external.RefusedDirectoryMismatch, external.RefusedCredentialUpdate,
		external.RefusedDirectoryOverlap, external.RefusedOutsideProjectRoots,
	})
}

func TestExternalProjects(t *testing.T) {
	r := newExternalRig(t)
	tx := &gorm.DB{}
	newProject := ids.New[ids.ProjectID]()
	r.fake.SetRegistration("/work/new", external.PendingRegistration{
		Project: newProject, Name: "fresh", RemoteURL: "https://forge.example/acme/fresh.git", DefaultBranch: "trunk", New: true,
	}, nil)

	reg, err := r.adapter.Register(r.ctx, "/work/new")
	want := port.Registration{
		Project: newProject, Name: "fresh", RemoteURL: "https://forge.example/acme/fresh.git", DefaultBranch: "trunk", New: true,
	}
	if err != nil || reg != want {
		t.Errorf("Register = %+v, %v; want %+v", reg, err, want)
	}
	checkAgentFieldsSet(t, reg)

	url, err := r.adapter.RemoteURL(r.ctx, tx, newProject)
	if err != nil || url != want.RemoteURL {
		t.Errorf("RemoteURL(pending) = %q, %v; want %q", url, err, want.RemoteURL)
	}
	info, err := r.adapter.Project(r.ctx, tx, newProject)
	if err != nil || !info.Pending {
		t.Errorf("Project(pending) = %+v, %v; want Pending", info, err)
	}
	if err = r.adapter.Confirm(r.ctx, newProject); err != nil {
		t.Fatalf("Confirm = %v", err)
	}
	info, err = r.adapter.Project(r.ctx, tx, newProject)
	wantInfo := port.ProjectInfo{
		ID: newProject, Name: "fresh", Root: "/work/new", MemoryDir: "/work/new/memory", DefaultBranch: "trunk",
	}
	if err != nil || info != wantInfo {
		t.Errorf("Project = %+v, %v; want %+v", info, err, wantInfo)
	}
	pending, err := r.adapter.Project(r.ctx, nil, newProject)
	if err != nil {
		t.Fatal(err)
	}
	pending.Pending = true
	checkAgentFieldsSet(t, pending)

	other := ids.New[ids.ProjectID]()
	r.fake.SetRegistration("/work/other", external.PendingRegistration{Project: other, Name: "o", RemoteURL: "u", DefaultBranch: "main", New: true}, nil)
	if _, err = r.adapter.Register(r.ctx, "/work/other"); err != nil {
		t.Fatal(err)
	}
	if err = r.adapter.Withdraw(r.ctx, other); err != nil {
		t.Fatalf("Withdraw = %v", err)
	}
	if err = r.adapter.Confirm(r.ctx, other); !errors.Is(err, port.ErrProjectNotFound) {
		t.Errorf("Confirm(withdrawn) = %v, want port.ErrProjectNotFound", err)
	}

	if err = r.adapter.SetObservation(r.ctx, r.project, 90*time.Second); err != nil {
		t.Fatalf("SetObservation = %v", err)
	}
	if d, ok := r.fake.Observation(r.project); !ok || d != 90*time.Second {
		t.Errorf("observation interval = %v, %v; want 90s", d, ok)
	}

	var gotTx []*gorm.DB
	for _, c := range r.fake.Calls() {
		if c.Method == externaltest.MethodProject || c.Method == externaltest.MethodRemoteURL {
			gotTx = append(gotTx, c.Tx)
		}
	}
	if len(gotTx) != 4 || gotTx[0] != tx || gotTx[1] != tx || gotTx[2] != tx || gotTx[3] != nil {
		t.Errorf("transactions passed on = %v, want the caller's three times, then nil", gotTx)
	}
}

func externalChangeCases() []external.Change {
	ref := external.IssueRef{Ref: "issue-7", URL: "https://forge.example/issues/7"}
	return []external.Change{
		{
			Kind: external.ChangeIssueCommented, At: externalAt, Issue: ref,
			Comment: &external.Comment{ID: "c1", URL: "https://forge.example/issues/7#c1", Author: "alice", At: externalAt.Add(time.Minute)},
		},
		{Kind: external.ChangeIssueClosed, At: externalAt, Issue: ref, CloseReason: external.CloseNotPlanned},
		{Kind: external.ChangeIssueReopened, At: externalAt, Issue: ref},
		{Kind: external.ChangeBranchMoved, At: externalAt, Branch: "main", OldHead: "a1", NewHead: "b2", BranchGone: true},
		{Kind: external.ChangeTokenInvalid, At: externalAt, TokenFailure: external.TokenRejected},
		{Kind: external.ChangeTokenRestored, At: externalAt},
	}
}

func TestExternalChanges(t *testing.T) {
	r := newExternalRig(t)
	tx := &gorm.DB{}
	var numbers []int64
	for _, c := range externalChangeCases() {
		c.Project = r.project
		numbers = append(numbers, r.fake.AppendChange(c))
	}
	r.fake.AppendChange(external.Change{Project: ids.New[ids.ProjectID](), Kind: external.ChangeTokenRestored, At: externalAt})

	ref := port.IssueRef{Ref: "issue-7", URL: "https://forge.example/issues/7"}
	want := []port.ExternalChange{
		{
			Kind: port.ExternalChangeKindIssueCommented, Issue: ref,
			Comment: &port.Comment{ID: "c1", URL: "https://forge.example/issues/7#c1", Author: "alice", At: externalAt.Add(time.Minute)},
		},
		{Kind: port.ExternalChangeKindIssueClosed, Issue: ref, CloseReason: port.CloseReasonNotPlanned},
		{Kind: port.ExternalChangeKindIssueReopened, Issue: ref},
		{Kind: port.ExternalChangeKindBranchMoved, Branch: "main", OldHead: "a1", NewHead: "b2", BranchGone: true},
		{Kind: port.ExternalChangeKindTokenInvalid, TokenFailure: port.TokenFailureRejected},
		{Kind: port.ExternalChangeKindTokenRestored},
	}
	for i := range want {
		want[i].Number, want[i].Project, want[i].At = numbers[i], r.project, externalAt
	}

	got, err := r.adapter.Changes(r.ctx, tx, r.project, 0, 100)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Changes = %+v, %v;\nwant %+v", got, err, want)
	}
	vs := make([]any, len(got))
	for i, c := range got {
		vs[i] = c
	}
	checkAgentFieldsSet(t, vs...)
	checkAgentFieldsSet(t, *got[0].Comment)

	page, err := r.adapter.Changes(r.ctx, nil, r.project, numbers[1], 2)
	if err != nil || len(page) != 2 || page[0].Number != numbers[2] || page[1].Number != numbers[3] {
		t.Errorf("Changes(after %d, limit 2) = %+v, %v; want the 3rd and 4th", numbers[1], page, err)
	}
	var reads []*gorm.DB
	var args [][]any
	for _, c := range r.fake.Calls() {
		if c.Method == externaltest.MethodChanges {
			reads = append(reads, c.Tx)
			args = append(args, c.Args)
		}
	}
	if len(reads) != 2 || reads[0] != tx || reads[1] != nil ||
		!reflect.DeepEqual(args, [][]any{{int64(0), 100}, {numbers[1], 2}}) {
		t.Errorf("Changes reached external with tx %v and arguments %v", reads, args)
	}

	got[0].Comment.Author = "changed"
	again, err := r.adapter.Changes(r.ctx, nil, r.project, 0, 1)
	if err != nil || again[0].Comment.Author != "alice" {
		t.Errorf("a changed result altered a later read: %+v, %v", again, err)
	}

	none, err := r.adapter.Changes(r.ctx, nil, r.project, numbers[5], 10)
	if err != nil || len(none) != 0 {
		t.Errorf("Changes(after the last) = %+v, %v; want none", none, err)
	}
	_, err = r.adapter.Changes(r.ctx, nil, r.project, 0, 0)
	checkExternalErr(t, "Changes(limit 0)", err, port.ErrInvalidRequest)
}

func TestExternalWaiter(t *testing.T) {
	r := newExternalRig(t)
	w := r.adapter.ChangesAppended()
	before := w.ChangeSeq()
	r.fake.AppendChange(external.Change{Project: r.project, Kind: external.ChangeTokenRestored, At: externalAt})
	if after := w.ChangeSeq(); after <= before {
		t.Errorf("ChangeSeq after an appended change = %d, want more than %d", after, before)
	}
	got, err := w.WaitChange(r.ctx, before)
	if err != nil || got <= before {
		t.Errorf("WaitChange(%d) = %d, %v; want a later sequence", before, got, err)
	}
}

func TestExternalIssueStates(t *testing.T) {
	r := newExternalRig(t)
	tx := &gorm.DB{}
	got, err := r.adapter.IssueStates(r.ctx, tx, r.project)
	if err != nil || len(got) != 0 {
		t.Errorf("IssueStates(none) = %+v, %v; want none", got, err)
	}
	r.fake.SetState(r.project, external.State{
		Project: r.project,
		Issues: []external.IssueState{
			{
				Item: "item-1", Issue: external.IssueRef{Ref: "i1", URL: "u1"}, Open: true,
				Comments: []external.Comment{{ID: "c"}},
			},
			{Item: "item-2", Issue: external.IssueRef{Ref: "i2", URL: "u2"}},
		},
		Branches: []external.BranchState{{Branch: "main", Head: "h", Exists: true}},
	})
	got, err = r.adapter.IssueStates(r.ctx, tx, r.project)
	want := []port.IssueState{
		{Item: "item-1", Issue: port.IssueRef{Ref: "i1", URL: "u1"}, Open: true},
		{Item: "item-2", Issue: port.IssueRef{Ref: "i2", URL: "u2"}},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("IssueStates = %+v, %v; want %+v", got, err, want)
	}
	checkAgentFieldsSet(t, got[0], got[1])
	calls := r.fake.Calls()
	if last := calls[len(calls)-1]; last.Method != externaltest.MethodState || last.Tx != tx || last.Project != r.project {
		t.Errorf("last call = %+v, want State with the caller's tx", last)
	}
	_, err = r.adapter.IssueStates(r.ctx, nil, ids.New[ids.ProjectID]())
	checkExternalErr(t, "IssueStates(unknown)", err, port.ErrProjectNotFound)
}

func TestExternalIssueWrites(t *testing.T) {
	r := newExternalRig(t)
	ctx := r.ctx
	ref, err := r.adapter.OpenIssue(ctx, "open-1", r.project, "item-1", "title", "body")
	if err != nil || ref.Ref == "" || ref.URL == "" {
		t.Fatalf("OpenIssue = %+v, %v", ref, err)
	}
	again, err := r.adapter.OpenIssue(ctx, "open-1", r.project, "item-1", "title", "body")
	if err != nil || again != ref {
		t.Errorf("OpenIssue with the same key = %+v, %v; want %+v", again, err, ref)
	}
	_, err = r.adapter.OpenIssue(ctx, "open-1", r.project, "item-1", "other title", "body")
	checkExternalErr(t, "OpenIssue(same key, other content)", err, port.ErrMismatch)
	child, err := r.adapter.OpenIssue(ctx, "open-2", r.project, "item-2", "child", "body")
	if err != nil {
		t.Fatal(err)
	}

	extRef := external.IssueRef{Ref: ref.Ref, URL: ref.URL}
	extChild := external.IssueRef{Ref: child.Ref, URL: child.URL}
	if err = r.adapter.LinkSubIssue(ctx, "link-1", r.project, ref, child); err != nil || !r.fake.Linked(r.project, extRef, extChild) {
		t.Errorf("LinkSubIssue = %v, linked %v", err, r.fake.Linked(r.project, extRef, extChild))
	}
	if err = r.adapter.UnlinkSubIssue(ctx, "unlink-1", r.project, ref, child); err != nil || r.fake.Linked(r.project, extRef, extChild) {
		t.Errorf("UnlinkSubIssue = %v, linked %v", err, r.fake.Linked(r.project, extRef, extChild))
	}

	for _, c := range []struct {
		port port.CloseReason
		ext  external.CloseReason
	}{{port.CloseReasonCompleted, external.CloseCompleted}, {port.CloseReasonNotPlanned, external.CloseNotPlanned}} {
		if err = r.adapter.CloseIssue(ctx, ids.IdempotencyKey("close-"+string(c.port)), r.project, ref, c.port); err != nil {
			t.Fatalf("CloseIssue(%s) = %v", c.port, err)
		}
		open, reason, ok := r.fake.IssueOpen(extRef)
		if !ok || open || reason != c.ext {
			t.Errorf("after CloseIssue(%s): open %v, reason %q; want closed with %q", c.port, open, reason, c.ext)
		}
		if err = r.adapter.ReopenIssue(ctx, ids.IdempotencyKey("reopen-"+string(c.port)), r.project, ref); err != nil {
			t.Fatalf("ReopenIssue = %v", err)
		}
		if open, _, _ = r.fake.IssueOpen(extRef); !open {
			t.Errorf("after ReopenIssue the issue is closed")
		}
	}

	var writes []externaltest.Call
	for _, c := range r.fake.Calls() {
		if c.Method == externaltest.MethodOpenIssue {
			writes = append(writes, c)
		}
	}
	wantArgs := []any{ids.ItemID("item-1"), "title", "body"}
	if len(writes) < 1 || writes[0].Key != "open-1" || writes[0].Project != r.project || !reflect.DeepEqual(writes[0].Args, wantArgs) {
		t.Errorf("first OpenIssue call = %+v, want key open-1, the project and %v", writes, wantArgs)
	}

	missing := port.IssueRef{Ref: "no-such", URL: "u"}
	checkExternalErr(t, "CloseIssue(unknown issue)",
		r.adapter.CloseIssue(ctx, "close-x", r.project, missing, port.CloseReasonCompleted), port.ErrIssueNotFound)
	checkExternalErr(t, "ReopenIssue(unknown issue)",
		r.adapter.ReopenIssue(ctx, "reopen-x", r.project, missing), port.ErrIssueNotFound)
}

func TestExternalInvalidRequests(t *testing.T) {
	r := newExternalRig(t)
	ref := port.IssueRef{Ref: "i", URL: "u"}
	for _, reason := range []port.CloseReason{"", "abandoned"} {
		err := r.adapter.CloseIssue(r.ctx, "close-1", r.project, ref, reason)
		checkExternalErr(t, fmt.Sprintf("CloseIssue(%q)", reason), err, port.ErrInvalidRequest)
	}
	if calls := r.fake.Calls(); len(calls) != 0 {
		t.Errorf("an invalid request reached external: %+v", calls)
	}
	_, err := r.adapter.OpenIssue(r.ctx, "not a key!", r.project, "item-1", "title", "body")
	checkExternalErr(t, "OpenIssue(bad key)", err, port.ErrInvalidRequest)
	err = r.adapter.SetObservation(r.ctx, r.project, 0)
	checkExternalErr(t, "SetObservation(0)", err, port.ErrInvalidRequest)
	_, err = r.adapter.Register(r.ctx, "relative/dir")
	checkExternalErr(t, "Register(relative)", err, port.ErrInvalidRequest)
}

type externalOp struct {
	name   string
	method externaltest.Method
	call   func(r *externalRig) error
}

func externalOps() []externalOp {
	ref := port.IssueRef{Ref: "i", URL: "u"}
	return []externalOp{
		{"register", externaltest.MethodRegister, func(r *externalRig) error {
			_, err := r.adapter.Register(r.ctx, "/work/x")
			return err
		}},
		{"confirm", externaltest.MethodConfirm, func(r *externalRig) error { return r.adapter.Confirm(r.ctx, r.project) }},
		{"withdraw", externaltest.MethodWithdraw, func(r *externalRig) error { return r.adapter.Withdraw(r.ctx, r.project) }},
		{"set observation", externaltest.MethodSetObservation, func(r *externalRig) error {
			return r.adapter.SetObservation(r.ctx, r.project, time.Minute)
		}},
		{"project", externaltest.MethodProject, func(r *externalRig) error {
			_, err := r.adapter.Project(r.ctx, nil, r.project)
			return err
		}},
		{"remote url", externaltest.MethodRemoteURL, func(r *externalRig) error {
			_, err := r.adapter.RemoteURL(r.ctx, nil, r.project)
			return err
		}},
		{"changes", externaltest.MethodChanges, func(r *externalRig) error {
			_, err := r.adapter.Changes(r.ctx, nil, r.project, 0, 10)
			return err
		}},
		{"issue states", externaltest.MethodState, func(r *externalRig) error {
			_, err := r.adapter.IssueStates(r.ctx, nil, r.project)
			return err
		}},
		{"open issue", externaltest.MethodOpenIssue, func(r *externalRig) error {
			_, err := r.adapter.OpenIssue(r.ctx, "k-open", r.project, "item-1", "t", "b")
			return err
		}},
		{"close issue", externaltest.MethodCloseIssue, func(r *externalRig) error {
			return r.adapter.CloseIssue(r.ctx, "k-close", r.project, ref, port.CloseReasonCompleted)
		}},
		{"reopen issue", externaltest.MethodReopenIssue, func(r *externalRig) error {
			return r.adapter.ReopenIssue(r.ctx, "k-reopen", r.project, ref)
		}},
		{"link sub-issue", externaltest.MethodLinkSubIssue, func(r *externalRig) error {
			return r.adapter.LinkSubIssue(r.ctx, "k-link", r.project, ref, ref)
		}},
		{"unlink sub-issue", externaltest.MethodUnlinkSubIssue, func(r *externalRig) error {
			return r.adapter.UnlinkSubIssue(r.ctx, "k-unlink", r.project, ref, ref)
		}},
	}
}

func TestExternalErrorsMap(t *testing.T) {
	t.Run("calls", func(t *testing.T) {
		for _, op := range externalOps() {
			r := newExternalRig(t)
			r.fake.FailNext(op.method, fmt.Errorf("%w: /home/secret/path", external.ErrNotFound))
			err := op.call(r)
			checkExternalErr(t, op.name, err, port.ErrIssueNotFound)
			if !errors.Is(err, external.ErrNotFound) {
				t.Errorf("%s: external's error is not in the chain: %v", op.name, err)
			}
			if want := "external " + op.name + ": " + port.ErrIssueNotFound.Error(); err == nil || err.Error() != want {
				t.Errorf("%s: error text %v, want %q", op.name, err, want)
			}
		}
	})
	t.Run("declared", func(t *testing.T) {
		r := newExternalRig(t)
		for _, c := range []struct{ ext, port error }{
			{external.ErrInvalid, port.ErrInvalidRequest},
			{external.ErrProjectNotFound, port.ErrProjectNotFound},
			{external.ErrRegistrationRefused, port.ErrRegistrationRefused},
			{external.ErrTokenInvalid, port.ErrTokenInvalid},
			{external.ErrRateLimited, port.ErrRateLimited},
			{external.ErrUnreachable, port.ErrUnreachable},
			{external.ErrUnknown, port.ErrUnknownResult},
			{external.ErrNotFound, port.ErrIssueNotFound},
			{external.ErrRejected, port.ErrRejected},
			{external.ErrMismatch, port.ErrMismatch},
		} {
			r.fake.FailNext(externaltest.MethodConfirm, fmt.Errorf("%w: /home/secret/path", c.ext))
			err := r.adapter.Confirm(r.ctx, r.project)
			checkExternalErr(t, c.ext.Error(), err, c.port)
			if !errors.Is(err, c.ext) {
				t.Errorf("%v: external's error is not in the chain", c.ext)
			}
			if strings.Contains(err.Error(), "/home") || strings.Contains(err.Error(), "external: ") {
				t.Errorf("%v: text %q carries external's text", c.ext, err)
			}
		}
		for _, e := range []error{external.ErrUnknownForge, external.ErrNotApplied, errors.New("disk /home/secret/path failed")} {
			r.fake.FailNext(externaltest.MethodConfirm, e)
			err := r.adapter.Confirm(r.ctx, r.project)
			checkExternalErr(t, e.Error(), err, nil)
			if !errors.Is(err, e) || err.Error() != "external confirm failed" {
				t.Errorf("%v: got %q, want the fixed failure text with the error in the chain", e, err)
			}
		}
	})
	t.Run("context", func(t *testing.T) {
		r := newExternalRig(t)
		r.fake.FailNext(externaltest.MethodConfirm, context.Canceled)
		if err := r.adapter.Confirm(r.ctx, r.project); !errors.Is(err, context.Canceled) {
			t.Errorf("Confirm = %v, want context.Canceled in the chain", err)
		}
	})
}

func TestExternalTypedErrors(t *testing.T) {
	r := newExternalRig(t)
	resume := externalAt.Add(time.Hour)

	for _, reason := range port.RefusalReason("").Values() {
		r.fake.FailNext(externaltest.MethodRegister, &external.RegistrationError{
			Reason: external.RefusalReason(reason), Text: "/home/secret/x is registered as /home/secret/y",
			Cause: fmt.Errorf("%w: /home/secret/path", external.ErrTokenInvalid),
		})
		_, err := r.adapter.Register(r.ctx, "/work/x")
		var reg *port.RegistrationError
		if !errors.As(err, &reg) || reg.Reason != reason || reg.Text != "/home/secret/x is registered as /home/secret/y" {
			t.Errorf("Register(%s) = %v, want a RegistrationError with the reason and text", reason, err)
		}
		checkExternalErr(t, "Register("+string(reason)+")", err, errors.Join(port.ErrRegistrationRefused, port.ErrTokenInvalid))
		if want := "port: registration refused: " + string(reason); err.Error() != want {
			t.Errorf("Register(%s): text %q, want %q without external's or the cause's text", reason, err, want)
		}
	}
	for _, c := range []struct {
		reason external.RefusalReason
		cause  error
		want   error
	}{
		{external.RefusedRepositoryUnreadable, &external.RateLimitError{ResumeAt: resume}, errors.Join(port.ErrRegistrationRefused, port.ErrRateLimited)},
		{"other", &external.RateLimitError{ResumeAt: resume}, errors.Join(port.ErrRegistrationRefused, port.ErrRateLimited)},
		{"other", fmt.Errorf("%w: /home/secret/path", external.ErrTokenInvalid), errors.Join(port.ErrRegistrationRefused, port.ErrTokenInvalid)},
		{"other", nil, port.ErrRegistrationRefused},
		{external.RefusedNoOrigin, errors.New("disk /home/secret/path failed"), port.ErrRegistrationRefused},
	} {
		r.fake.FailNext(externaltest.MethodRegister, &external.RegistrationError{Reason: c.reason, Text: "words", Cause: c.cause})
		_, err := r.adapter.Register(r.ctx, "/work/x")
		what := fmt.Sprintf("Register(%s, %v)", c.reason, c.cause)
		checkExternalErr(t, what, err, c.want)
		var reg *port.RegistrationError
		if errors.As(err, &reg) != (c.reason != "other") {
			t.Errorf("%s = %v: want a RegistrationError exactly when the port names the reason", what, err)
		}
		var ext *external.RegistrationError
		if !errors.As(err, &ext) || ext.Reason != c.reason {
			t.Errorf("%s: external's error is not in the chain: %v", what, err)
		}
		if strings.Contains(err.Error(), "/home") || strings.Contains(err.Error(), "words") {
			t.Errorf("%s: text %q carries external's text", what, err)
		}
		var rate *port.RateLimitError
		var limit *external.RateLimitError
		if errors.As(c.cause, &limit) && (!errors.As(err, &rate) || !rate.ResumeAt.Equal(limit.ResumeAt)) {
			t.Errorf("%s = %v, want the cause's RateLimitError", what, err)
		}
	}

	for _, failure := range port.TokenFailure("").Values() {
		r.fake.FailNext(externaltest.MethodConfirm, &external.TokenError{
			Failure: external.TokenFailure(failure), Text: "/home/secret/forge.yaml names no token",
		})
		err := r.adapter.Confirm(r.ctx, r.project)
		var tok *port.TokenError
		if !errors.As(err, &tok) || tok.Failure != failure || tok.Text != "/home/secret/forge.yaml names no token" {
			t.Errorf("Confirm(%s) = %v, want a TokenError", failure, err)
		}
		checkExternalErr(t, "Confirm("+string(failure)+")", err, port.ErrTokenInvalid)
		if want := "port: forge token invalid: " + string(failure); err.Error() != want {
			t.Errorf("Confirm(%s): text %q, want %q", failure, err, want)
		}
	}
	r.fake.FailNext(externaltest.MethodConfirm, &external.TokenError{Failure: "odd"})
	err := r.adapter.Confirm(r.ctx, r.project)
	var tok *port.TokenError
	if errors.As(err, &tok) {
		t.Errorf("Confirm(unknown failure) = %v, want no TokenError", err)
	}
	checkExternalErr(t, "Confirm(unknown failure)", err, port.ErrTokenInvalid)

	r.fake.FailNext(externaltest.MethodConfirm, &external.RateLimitError{ResumeAt: resume})
	err = r.adapter.Confirm(r.ctx, r.project)
	var rate *port.RateLimitError
	if !errors.As(err, &rate) || !rate.ResumeAt.Equal(resume) {
		t.Errorf("Confirm(rate limited) = %v, want a RateLimitError resuming at %v", err, resume)
	}
	checkExternalErr(t, "Confirm(rate limited)", err, port.ErrRateLimited)

	r.fake.FailNext(externaltest.MethodCloseIssue, &external.RejectedError{Text: "no permission on /home/secret/repo"})
	err = r.adapter.CloseIssue(r.ctx, "k-close", r.project, port.IssueRef{Ref: "i"}, port.CloseReasonCompleted)
	var rej *port.RejectedError
	if !errors.As(err, &rej) || rej.Text != "no permission on /home/secret/repo" {
		t.Errorf("CloseIssue(rejected) = %v, want a RejectedError with the forge's words", err)
	}
	checkExternalErr(t, "CloseIssue(rejected)", err, port.ErrRejected)
	if err.Error() != port.ErrRejected.Error() {
		t.Errorf("CloseIssue(rejected): text %q, want %q", err, port.ErrRejected)
	}
}

// externalScripted answers Changes with a fixed list, whatever it holds.
type externalScripted struct {
	*externaltest.Fake
	changes []external.Change
}

func (s externalScripted) Changes(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]external.Change, error) {
	return s.changes, nil
}

func TestExternalUnknownValues(t *testing.T) {
	ok := external.Change{Number: 1, Kind: external.ChangeTokenRestored, At: externalAt}
	categories := map[string]string{
		"kind": "change kind", "empty kind": "change kind", "close reason": "close reason", "token failure": "token failure",
	}
	for name, bad := range map[string]external.Change{
		"kind":          {Number: 2, Kind: "moved-sideways"},
		"empty kind":    {Number: 2},
		"close reason":  {Number: 2, Kind: external.ChangeIssueClosed, CloseReason: "abandoned"},
		"token failure": {Number: 2, Kind: external.ChangeTokenInvalid, TokenFailure: "expired"},
	} {
		fake := externaltest.New()
		a := NewExternal(fake, externalScripted{Fake: fake, changes: []external.Change{ok, bad}}, fake, fake)
		got, err := a.Changes(tenanttest.Enter(t, context.Background(), "tenant-a"), nil, "p", 0, 10)
		if err == nil || got != nil {
			t.Errorf("Changes with an unknown %s = %+v, %v; want no changes and an error", name, got, err)
			continue
		}
		for _, e := range externalPortErrors {
			if errors.Is(err, e) {
				t.Errorf("unknown %s: error %v matches %v", name, err, e)
			}
		}
		if want := "flow external adapter: external returned an unknown " + categories[name]; err.Error() != want {
			t.Errorf("unknown %s: error text %q, want %q naming only the category", name, err, want)
		}
	}
}
