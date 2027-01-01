package items

import (
	"fmt"
	"reflect"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// payloadField is the input path of an event's payload.
const payloadField = "EventInput.Payload"

// checkPayload checks the content of p that needs no record, and that by gives
// a reason where the kind needs one.
func checkPayload(p ledger.Payload, by ledger.By) error {
	f := func(name string) string { return payloadField + "." + name }
	switch v := p.(type) {
	case ledger.IssueLinked:
		return requireText(f("Issue.Ref"), v.Issue.Ref)
	case ledger.PlanFailed:
		return firstError(requireValid(f("Failure"), v.Failure), requireText(f("Reason"), v.Reason))
	case ledger.PlanInvalidated:
		return requireValid(f("Invalidation"), v.Invalidation)
	case ledger.Returned:
		return checkReturn(v)
	case ledger.Approved:
		if v.Approval != "" {
			return formError(f("Approval"), "is assigned by the ledger")
		}
	case ledger.Reworked:
		if v.Report < 0 {
			return formError(f("Report"), "%d is negative", v.Report)
		}
		return requireText("By.Reason", by.Reason)
	case ledger.Boarded:
		return firstError(requireText(f("TargetBranch"), v.TargetBranch), requireText(f("Segment"), v.Segment),
			requireText(f("Base"), string(v.Base)), requireText(f("Tip"), string(v.Tip)))
	case ledger.Voided:
		return firstError(requireText(f("Segment"), v.Segment), requireText(f("Reason"), v.Reason))
	case ledger.Unboarded:
		return requireValid(f("Reason"), v.Reason)
	case ledger.Landed:
		return firstError(requireText(f("Base"), string(v.Base)), requireText(f("Tip"), string(v.Tip)), checkSize(v.Size))
	case ledger.VerificationPassed:
		return requireText(f("Grounds"), v.Grounds)
	case ledger.VerificationFailed:
		return requireText(f("Grounds"), v.Grounds)
	case ledger.Cancelled, ledger.Reopened:
		return requireText("By.Reason", by.Reason)
	}
	return nil
}

// checkReturn checks a return's kind and its issues: at least one, each with
// an identifier unique within the return, a valid owner and a text.
func checkReturn(r ledger.Returned) error {
	if err := requireValid(payloadField+".ReturnKind", r.ReturnKind); err != nil {
		return err
	}
	if len(r.Issues) == 0 {
		return formError(payloadField+".Issues", "a return has at least one issue")
	}
	seen := map[string]bool{}
	for i, issue := range r.Issues {
		f := issueField(i)
		if err := requireText(f+".ID", issue.ID); err != nil {
			return err
		}
		if seen[issue.ID] {
			return formError(f+".ID", "%q names an earlier issue of the return", issue.ID)
		}
		seen[issue.ID] = true
		if err := firstError(requireValid(f+".Owner", issue.Owner), requireText(f+".Text", issue.Text)); err != nil {
			return err
		}
	}
	return nil
}

// checkSize refuses a change size with a negative number.
func checkSize(s *ledger.ChangeSize) error {
	if s == nil {
		return nil
	}
	return checkCounts(payloadField+".Size", *s)
}

// checkCounts refuses a negative number among the fields of the struct s, and
// a field that is not an integer.
func checkCounts(path string, s any) error {
	v := reflect.ValueOf(s)
	for i := range v.NumField() {
		f := v.Field(i)
		name := path + "." + v.Type().Field(i).Name
		if !f.CanInt() {
			return formError(name, "is a %s, not a count", f.Kind())
		}
		if n := f.Int(); n < 0 {
			return formError(name, "%d is negative", n)
		}
	}
	return nil
}

// checkPayloadRecords checks the record an event names on its item: a plan
// version the item has, which for plan-activated must still be able to take
// effect; a live dependency of the unit; the unit's latest submission.
func checkPayloadRecords(b *model.Book, d Derivation, item ids.ItemID, p ledger.Payload) error {
	var version int
	switch v := p.(type) {
	case ledger.PlanActivated:
		version = v.Version
	case ledger.PlanFailed:
		version = v.Version
	case ledger.PlanInvalidated:
		version = v.Version
	case ledger.DependencyArranged:
		k := v.Dependency
		if _, live := liveConstraint(b, k); !live || k.Kind != ledger.ConstraintDependency || k.Waiting != item {
			return notFound(ledger.RecordKindConstraint, dependencyID(k))
		}
		return nil
	case ledger.Returned:
		return checkSubmission(b, item, v.Submission)
	case ledger.Approved:
		return checkSubmission(b, item, v.Submission)
	default:
		return nil
	}
	state, ok, err := d.PlanVersionState(b, item, version)
	switch {
	case err != nil:
		return err
	case !ok:
		return notFound(ledger.RecordKindPlanVersion, planVersionID(item, version))
	case p.Kind() == ledger.EventPlanActivated && state == ledger.PlanVersionStateInvalidated:
		return formError(payloadField+".Version", "version %d can no longer take effect", version)
	}
	return nil
}

// requireValid returns a form error naming field when v is not one of the
// values of its type.
func requireValid[T interface {
	~string
	Valid() bool
}](field string, v T) error {
	if !v.Valid() {
		return formError(field, "%q is not a valid value", v)
	}
	return nil
}

// firstError returns the first error of errs that is not nil.
func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

// issueField returns the input path of the returned issue at index i.
func issueField(i int) string { return fmt.Sprintf("%s.Issues[%d]", payloadField, i) }
