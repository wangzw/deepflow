package projects

import (
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// CheckTerms returns why a grant with the terms t cannot be stored at now,
// empty when it can: it ends at an instant after now, or lasts until it is
// revoked.
func CheckTerms(t flow.GrantTerms, now time.Time) string {
	switch {
	case (t.Until == nil) != t.UntilRevoked:
		return "the grant needs exactly one of an end and lasting until revoked"
	case t.Until != nil && !t.Until.After(now):
		return fmt.Sprintf("the grant ends at %s, which is not in the future", t.Until.UTC().Format(time.RFC3339))
	}
	return ""
}

// StoreGrant returns the write that stores a grant with the terms t and the
// user's words, given by the control whose input in is: its identifier is
// GrantID of that control, which the write also names as the control that
// gave it. pending is the pending item whose answer gives the grant, empty
// for a grant the user gives directly.
func StoreGrant(in core.Input, t flow.GrantTerms, words string, pending ids.PendingID) core.GrantWrite {
	p, _ := in.Payload.(core.ControlInput)
	control := p.Request.ID
	terms := t
	terms.Credentials = slices.Clone(t.Credentials)
	if t.Until != nil {
		until := *t.Until
		terms.Until = &until
	}
	return core.GrantWrite{Grant: GrantID(control), Terms: &terms, Words: words, Pending: pending, Control: control}
}

func giveGrant(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	req, c, ok := request[flow.GiveGrant](in)
	if !ok {
		return unexpected(nameGiveGrant, in)
	}
	if reason := CheckTerms(c.Terms, s.Now); reason != "" {
		return decided(nameGiveGrant, notApplied(req, reason))
	}
	g := StoreGrant(in, c.Terms, req.Words, "")
	return decided(nameGiveGrant, g, applied(req, flow.GiveGrantDetail{Grant: g.Grant}))
}

func revokeGrant(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	req, c, ok := request[flow.RevokeGrant](in)
	if !ok {
		return unexpected(nameRevokeGrant, in)
	}
	i := slices.IndexFunc(s.ProjectView.Grants, func(g core.GrantRecord) bool { return g.ID == c.Grant })
	switch {
	case i < 0:
		return decided(nameRevokeGrant, notApplied(req, fmt.Sprintf("grant %s is not a grant of this project", c.Grant)))
	case s.ProjectView.Grants[i].Revoked:
		return decided(nameRevokeGrant, applied(req, nil))
	}
	return decided(nameRevokeGrant, core.GrantWrite{Grant: c.Grant, Revoked: true, Control: req.ID}, applied(req, nil))
}
