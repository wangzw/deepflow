package credentials

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// CheckAction returns the action that reads the credential directory again
// for the names of the pending item. Its key comes from the pending item, so
// a repeated answer keeps one record; For is the pending item.
func CheckAction(project ids.ProjectID, pending ids.PendingID, list []string) core.Action {
	payload, _ := json.Marshal(core.CredentialsMissing{Names: slices.Clone(list)})
	return core.Action{
		Kind:    core.ActionCheckCredentials,
		Project: project,
		Object:  core.ObjectRef{Kind: core.ObjectProject},
		Key:     ids.IdempotencyKey("check-credentials/" + string(pending)),
		For:     string(pending),
		Payload: payload,
	}
}

// DecodeCheck returns the names a check-credentials action reads, or an
// error wrapping core.ErrInvalid for another kind, a payload that does not
// decode and one that names none.
func DecodeCheck(a core.Action) ([]string, error) {
	var p core.CredentialsMissing
	if a.Kind != core.ActionCheckCredentials {
		return nil, fmt.Errorf("%w: action %s is not %s", core.ErrInvalid, a.Kind, core.ActionCheckCredentials)
	}
	if err := json.Unmarshal(a.Payload, &p); err != nil {
		return nil, fmt.Errorf("%w: payload of action %s does not decode", core.ErrInvalid, a.Kind)
	}
	if len(p.Names) == 0 {
		return nil, fmt.Errorf("%w: payload of action %s names no credential", core.ErrInvalid, a.Kind)
	}
	return p.Names, nil
}

// EncodeCheckResult returns the data of a check-credentials outcome that
// found list missing.
func EncodeCheckResult(list []string) (json.RawMessage, error) {
	return json.Marshal(core.CredentialsMissing{Names: list})
}

// DecodeCheckResult returns the missing names a check-credentials outcome's
// data carries, none for an outcome without data.
func DecodeCheckResult(o core.ActionOutcome) ([]string, error) {
	if len(o.Data) == 0 {
		return nil, nil
	}
	var p core.CredentialsMissing
	if err := json.Unmarshal(o.Data, &p); err != nil {
		return nil, fmt.Errorf("%w: data of the outcome does not decode", core.ErrInvalid)
	}
	return p.Names, nil
}

// holdWaiting returns the unit with an open hold that waits for the pending
// item and the hold, nil when no hold does.
func holdWaiting(s *core.Snapshot, pending ids.PendingID) (*core.UnitView, *port.Hold) {
	for _, u := range s.Units {
		for i, h := range u.Ledger.Holds {
			if isCredentialHold(h) && h.Awaiting.Pending == pending && len(u.Flow.Engine.Holds[h.ID].Credentials) > 0 {
				return u, &u.Ledger.Holds[i]
			}
		}
	}
	return nil, nil
}

// Answered returns the actions the user's answer p leads to. An answer that
// the files are placed gives the check-credentials action for the names the
// pending item waits for: those of the mark of the hold waiting for it, or,
// for the project's build item, the declared build credentials. An answer
// that they are not provided gives none; the general rule for answers sends
// it to the architect. p must be the answered pending item.
func Answered(s *core.Snapshot, p port.PendingValue, placed bool) []core.Action {
	if !placed {
		return nil
	}
	var list []string
	switch {
	case p.Subject.Item != "":
		if u, h := holdWaiting(s, p.ID); h != nil {
			list = u.Flow.Engine.Holds[h.ID].Credentials
		}
	case p.Subject.Credential != "":
		list = s.ProjectView.Policy.BuildCredentials
	}
	if len(list) == 0 {
		return nil
	}
	return []core.Action{CheckAction(s.Project, p.ID, list)}
}

// PolicyChanged returns the ledger writes a change of the policy to next
// leads to: the project's pending item about a build credential, answered or
// not, is withdrawn once its credential is no longer declared, and the
// actions it held back run on their own.
func PolicyChanged(s *core.Snapshot, next flow.Policy) []port.LedgerWrite {
	var out []port.LedgerWrite
	for _, p := range s.ProjectView.Pendings {
		if standingBuild(p) && !slices.Contains(next.BuildCredentials, p.Subject.Credential) {
			out = append(out, port.WithdrawPending{Pending: p.ID, By: engineBy("the credential is no longer declared as a build credential")})
		}
	}
	return out
}

// checkResult handles the result of reading the credential directory again.
// When the pending item waits in a hold marked with the names, finding all
// releases the hold; when it is the project's build item and that is not
// withdrawn, answered or not, finding all withdraws it, so that a later miss
// raises a new one, and the kept starts run on their own retries. Names
// still missing are noted on the pending item. A result at the retry limit
// is a stall.
func checkResult(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	row := rowOf(nameReread)
	p, ok := in.Payload.(core.ActionResultInput)
	if !ok {
		return defect(row, "input is not an action result")
	}
	plan := core.Plan{Row: row, Verdict: core.VerdictApply}
	switch p.Outcome.Status {
	case core.StatusRetryLimit:
		plan.Flow = core.RetryLimitStall(in)
		return plan
	case core.StatusDone:
	default:
		return plan
	}
	view := s.Actions[p.Action.Key]
	missing, err := DecodeCheckResult(p.Outcome)
	if view == nil || view.For == "" || err != nil {
		return defect(row, "the check names no pending item, or its data does not decode")
	}
	pending := ids.PendingID(view.For)
	_, hold := holdWaiting(s, pending)
	build := slices.ContainsFunc(s.ProjectView.Pendings, func(v port.PendingValue) bool { return v.ID == pending && standingBuild(v) })
	switch {
	case hold == nil && !build:
		return core.Plan{Row: row, Verdict: core.VerdictDiscard}
	case len(missing) > 0:
		plan.Ledger = []port.LedgerWrite{port.NotePending{
			Pending: pending,
			Text:    "The credential directory was read again; still missing: " + strings.Join(unique(missing), ", "),
			By:      engineBy("credentials still missing after the second reading"),
		}}
	case hold != nil:
		plan.Ledger = []port.LedgerWrite{port.ReleaseHold{Hold: hold.ID, By: engineBy(foundReason)}}
	default:
		plan.Ledger = []port.LedgerWrite{port.WithdrawPending{Pending: pending, By: engineBy(foundReason)}}
	}
	return plan
}
