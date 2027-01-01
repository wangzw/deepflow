package forge_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

var (
	item = "11111111-1111-4111-8111-111111111111"
	ref  = external.IssueRef{Ref: "r1", URL: "u1"}
	ref2 = external.IssueRef{Ref: "r2", URL: "u2"}
	req  = external.CheckRequestRef{Ref: "c1", URL: "cu1"}
)

func TestOpValidate(t *testing.T) {
	type mod = func(*forge.Op)
	complete := map[forge.OpKind]forge.Op{
		forge.OpOpenIssue:         {Kind: forge.OpOpenIssue, Title: "t", Body: "b"},
		forge.OpCloseIssue:        {Kind: forge.OpCloseIssue, Issue: ref, Reason: external.CloseCompleted},
		forge.OpReopenIssue:       {Kind: forge.OpReopenIssue, Issue: ref},
		forge.OpLinkSubIssue:      {Kind: forge.OpLinkSubIssue, Parent: ref, Child: ref2},
		forge.OpUnlinkSubIssue:    {Kind: forge.OpUnlinkSubIssue, Parent: ref, Child: ref2},
		forge.OpStartCheck:        {Kind: forge.OpStartCheck, Branch: "b", Target: "t", Head: "h"},
		forge.OpRetryCheck:        {Kind: forge.OpRetryCheck, Request: req},
		forge.OpRetryBranchCheck:  {Kind: forge.OpRetryBranchCheck, Branch: "b", Head: "h"},
		forge.OpCancelCheck:       {Kind: forge.OpCancelCheck, Request: req},
		forge.OpCloseCheckRequest: {Kind: forge.OpCloseCheckRequest, Request: req},
		forge.OpFastForward:       {Kind: forge.OpFastForward, Branch: "b", Expected: "e", Next: "n"},
		forge.OpDeleteBranch:      {Kind: forge.OpDeleteBranch, Branch: "b"},
	}
	o := complete[forge.OpOpenIssue]
	o.Item = ids.ItemID(item)
	complete[forge.OpOpenIssue] = o

	missing := map[forge.OpKind][]struct {
		field string
		mod   mod
	}{
		forge.OpOpenIssue:         {{"Item", func(o *forge.Op) { o.Item = "" }}, {"Title", func(o *forge.Op) { o.Title = "" }}},
		forge.OpCloseIssue:        {{"Issue", func(o *forge.Op) { o.Issue = external.IssueRef{} }}, {"Reason", func(o *forge.Op) { o.Reason = "" }}},
		forge.OpReopenIssue:       {{"Issue", func(o *forge.Op) { o.Issue = external.IssueRef{} }}},
		forge.OpLinkSubIssue:      {{"Parent", func(o *forge.Op) { o.Parent = external.IssueRef{} }}, {"Child", func(o *forge.Op) { o.Child = external.IssueRef{} }}},
		forge.OpUnlinkSubIssue:    {{"Parent", func(o *forge.Op) { o.Parent = external.IssueRef{} }}, {"Child", func(o *forge.Op) { o.Child = external.IssueRef{} }}},
		forge.OpStartCheck:        {{"Branch", func(o *forge.Op) { o.Branch = "" }}, {"Target", func(o *forge.Op) { o.Target = "" }}, {"Head", func(o *forge.Op) { o.Head = "" }}},
		forge.OpRetryCheck:        {{"Request", func(o *forge.Op) { o.Request = external.CheckRequestRef{} }}},
		forge.OpRetryBranchCheck:  {{"Branch", func(o *forge.Op) { o.Branch = "" }}, {"Head", func(o *forge.Op) { o.Head = "" }}},
		forge.OpCancelCheck:       {{"Request", func(o *forge.Op) { o.Request = external.CheckRequestRef{} }}},
		forge.OpCloseCheckRequest: {{"Request", func(o *forge.Op) { o.Request = external.CheckRequestRef{} }}},
		forge.OpFastForward:       {{"Branch", func(o *forge.Op) { o.Branch = "" }}, {"Expected", func(o *forge.Op) { o.Expected = "" }}, {"Next", func(o *forge.Op) { o.Next = "" }}},
		forge.OpDeleteBranch:      {{"Branch", func(o *forge.Op) { o.Branch = "" }}},
	}
	for kind, op := range complete {
		t.Run(string(kind), func(t *testing.T) {
			if err := op.Validate(); err != nil {
				t.Fatalf("complete op: %v", err)
			}
			for _, m := range missing[kind] {
				bad := op
				m.mod(&bad)
				expectInvalid(t, bad, m.field)
			}
			// A field of another kind is set.
			stray := op
			switch kind {
			case forge.OpOpenIssue:
				stray.Branch = "x"
				expectInvalid(t, stray, "Branch")
			case forge.OpRetryBranchCheck:
				stray.Request = req
				expectInvalid(t, stray, "Request")
				stray = op
				stray.Target = "t"
				expectInvalid(t, stray, "Target")
			default:
				stray.Title = "x"
				expectInvalid(t, stray, "Title")
			}
		})
	}
	expectInvalid(t, forge.Op{Kind: "bogus"}, "bogus")
	expectInvalid(t, forge.Op{}, "kind")
}

func expectInvalid(t *testing.T, op forge.Op, name string) {
	t.Helper()
	err := op.Validate()
	if err == nil {
		t.Fatalf("%s: want an error naming %s", op.Kind, name)
	}
	if !errors.Is(err, external.ErrInvalid) {
		t.Fatalf("%s: error %v does not match ErrInvalid", op.Kind, err)
	}
	if !strings.Contains(err.Error(), name) {
		t.Fatalf("%s: error %q does not name %s", op.Kind, err, name)
	}
}

func TestForgeEnumTextValues(t *testing.T) {
	kinds := map[forge.OpKind]string{
		forge.OpOpenIssue: "open-issue", forge.OpCloseIssue: "close-issue",
		forge.OpReopenIssue: "reopen-issue", forge.OpLinkSubIssue: "link-sub-issue",
		forge.OpUnlinkSubIssue: "unlink-sub-issue", forge.OpStartCheck: "start-check",
		forge.OpRetryCheck: "retry-check", forge.OpRetryBranchCheck: "retry-branch-check",
		forge.OpCancelCheck:       "cancel-check",
		forge.OpCloseCheckRequest: "close-check-request", forge.OpFastForward: "fast-forward",
		forge.OpDeleteBranch: "delete-branch",
	}
	for k, want := range kinds {
		if string(k) != want || !k.Valid() {
			t.Errorf("OpKind %q: want text %q and valid", k, want)
		}
	}
	for _, k := range []forge.OpKind{"", "unknown"} {
		if k.Valid() {
			t.Errorf("OpKind %q is valid", k)
		}
	}
	modes := map[forge.GateMode]string{
		forge.GateAvailable: "available", forge.GateTight: "tight",
		forge.GatePaused: "paused", forge.GateTokenInvalid: "token-invalid",
	}
	for m, want := range modes {
		if string(m) != want || !m.Valid() {
			t.Errorf("GateMode %q: want text %q and valid", m, want)
		}
	}
	for _, m := range []forge.GateMode{"", "unknown"} {
		if m.Valid() {
			t.Errorf("GateMode %q is valid", m)
		}
	}
}
