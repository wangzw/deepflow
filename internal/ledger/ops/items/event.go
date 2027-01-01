package items

import (
	"cmp"
	"fmt"
	"reflect"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// recordEvent is the mutation of RecordEvent.
type recordEvent struct {
	in         ledger.EventInput
	derivation Derivation
}

// Scope names the item, the submission a return or an approval is about and
// the cause's record, with the closure.
func (m *recordEvent) Scope() model.Scope {
	s := model.Scope{Items: []ids.ItemID{m.in.Item}, Closure: true}
	if sub := submissionOf(m.in.Payload); sub != "" {
		s.Submissions = []ids.SubmissionID{sub}
	}
	return unionScope(s, causeScope(m.in.By.Cause))
}

// Apply checks the call and returns its one event, with the approval
// identifier the ledger assigns to an approval.
func (m *recordEvent) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	kind, err := payloadKind(in.Payload)
	if err != nil {
		return model.Writes{}, err
	}
	rec, ok := b.Items[in.Item]
	if !ok {
		return model.Writes{}, notFound(ledger.RecordKindItem, in.Item)
	}
	if !kind.AppliesTo(rec.Kind) {
		return model.Writes{}, formError(payloadField, "a %s takes no %s event", rec.Kind, kind)
	}
	for _, check := range []func() error{
		func() error { return m.checkEnded(b, rec, kind) },
		func() error { return checkPayload(in.Payload, in.By) },
		func() error { return checkPayloadRecords(b, m.derivation, in.Item, in.Payload) },
		func() error { return checkCause(b, in.By.Cause) },
		func() error { return checkEventTexts(in) },
	} {
		if err = check(); err != nil {
			return model.Writes{}, err
		}
	}
	p := in.Payload
	if a, isApproval := p.(ledger.Approved); isApproval {
		a.Approval = env.IDs.ApprovalID()
		p = a
	}
	return model.Writes{By: in.By, Events: []ledger.EventRecord{newEvent(b, env, in.Item, p, in.By)}}, nil
}

// payloadKind returns the kind of p when p is a payload of the ledger held as
// a value and its kind is registered through RecordEvent.
func payloadKind(p ledger.Payload) (ledger.EventKind, error) {
	t := reflect.TypeOf(p)
	for _, k := range ledger.EventKind("").Values() {
		if t == nil || t != reflect.TypeOf(ledger.PayloadFor(k)) {
			continue
		}
		if !k.Recordable() {
			return "", formError(payloadField, "a %s event is not registered through RecordEvent", k)
		}
		return k, nil
	}
	return "", formError(payloadField, "%T is not an event payload held as a value", p)
}

// checkEnded returns ErrEnded when rec has ended and takes no event of kind.
func (m *recordEvent) checkEnded(b *model.Book, rec ledger.ItemRecord, kind ledger.EventKind) error {
	if rec.Kind == ledger.ItemWorkItem || kind == ledger.EventIssueLinked ||
		(rec.Kind == ledger.ItemTask && kind == ledger.EventReopened) {
		return nil
	}
	ended, err := m.derivation.Ended(b, rec.ID)
	if err != nil {
		return err
	}
	if ended {
		return fmt.Errorf("%w: %s %s takes no %s event", ledger.ErrEnded, rec.Kind, rec.ID, kind)
	}
	return nil
}

// checkSubmission checks that s is a submission of unit whose submitted event
// is not deleted, and the latest such one.
func checkSubmission(b *model.Book, unit ids.ItemID, s ids.SubmissionID) error {
	rec, ok := b.Submissions[s]
	if !ok || !slices.Contains(liveSubmissions(b, rec.Unit), s) {
		return notFound(ledger.RecordKindSubmission, s)
	}
	if rec.Unit != unit {
		return formError(payloadField+".Submission", "%s is a submission of %s", s, rec.Unit)
	}
	if live := liveSubmissions(b, unit); live[len(live)-1] != s {
		return formError(payloadField+".Submission", "%s is not the latest submission of %s, %s is", s, unit, live[len(live)-1])
	}
	return nil
}

// liveSubmissions returns the submissions of the unit's submitted events that
// are not deleted, in the order of their Seq.
func liveSubmissions(b *model.Book, unit ids.ItemID) []ids.SubmissionID {
	var out []ids.SubmissionID
	bySeq := func(x, y ledger.EventRecord) int { return cmp.Compare(x.Seq, y.Seq) }
	for _, e := range slices.SortedFunc(slices.Values(b.Events[unit]), bySeq) {
		if p, ok := e.Payload.(ledger.Submitted); ok && e.Deleted == nil {
			out = append(out, p.Submission)
		}
	}
	return out
}

// submissionOf returns the submission a return or an approval is about, empty
// for other payloads.
func submissionOf(p ledger.Payload) ids.SubmissionID {
	switch v := p.(type) {
	case ledger.Returned:
		return v.Submission
	case ledger.Approved:
		return v.Submission
	}
	return ""
}

// checkEventTexts checks the texts of returned issues and By.Reason against the
// format of the ledger's texts.
func checkEventTexts(in ledger.EventInput) error {
	if r, ok := in.Payload.(ledger.Returned); ok {
		for i, issue := range r.Issues {
			if err := checkText(ledgertext.ReturnIssue, issueField(i)+".Text", issue.Text); err != nil {
				return err
			}
		}
	}
	return checkText(ledgertext.Reason, "By.Reason", in.By.Reason)
}
