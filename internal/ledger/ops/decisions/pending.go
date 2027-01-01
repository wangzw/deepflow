package decisions

import (
	"fmt"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// raisePending is the mutation of RaisePending.
type raisePending struct {
	in ledger.PendingInput
}

// Scope names the subject's item and project and the cause's record.
func (m raisePending) Scope() model.Scope {
	var s model.Scope
	if item := m.in.Subject.Item; item != "" {
		s.Items = []ids.ItemID{item}
	}
	if p := m.in.Subject.Project; p != "" {
		s.Projects = []ids.ProjectID{p}
	}
	return withCause(s, m.in.By.Cause)
}

// Apply checks the pending item and returns its record, whose item subject
// names the item's project.
func (m raisePending) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	subject, err := checkSubject(b, in.Subject)
	if err != nil {
		return model.Writes{}, err
	}
	for _, check := range []func() error{
		func() error { return checkPendingContent(in) },
		func() error { return checkBy("By", in.By) },
		func() error { return checkCause(b, in.By.Cause) },
		func() error { return checkPendingTexts(in) },
	} {
		if err := check(); err != nil {
			return model.Writes{}, err
		}
	}
	p := ledger.PendingRecord{
		ID: env.IDs.PendingID(), Subject: subject, Kind: in.Kind, Raiser: in.Raiser, Stops: in.Stops,
		Question: in.Question, Background: in.Background, Options: in.Options, Recommendation: in.Recommendation,
		RaisedAt: env.Now, By: in.By,
	}
	return model.Writes{By: in.By, Pendings: []ledger.PendingRecord{p}}, nil
}

// checkSubject returns s as it is stored: an item b holds, without a
// description, with the item's project; or a registered project with at most
// one of a target branch, a credential and a report.
func checkSubject(b *model.Book, s ledger.PendingSubject) (ledger.PendingSubject, error) {
	described := 0
	for _, set := range []bool{s.TargetBranch != "", s.Credential != "", s.Report != ""} {
		if set {
			described++
		}
	}
	if s.Item != "" {
		item, err := lookupItem(b, s.Item)
		if err != nil {
			return ledger.PendingSubject{}, err
		}
		if described > 0 {
			return ledger.PendingSubject{}, formError("PendingInput.Subject", "an item has no target branch, credential or report")
		}
		if s.Project != "" && s.Project != item.Project {
			return ledger.PendingSubject{}, formError("PendingInput.Subject.Project", "is %s, but item %s belongs to %s", s.Project, s.Item, item.Project)
		}
		return ledger.PendingSubject{Project: item.Project, Item: s.Item}, nil
	}
	if err := requireText("PendingInput.Subject.Project", string(s.Project)); err != nil {
		return ledger.PendingSubject{}, err
	}
	if err := checkProject(b, s.Project); err != nil {
		return ledger.PendingSubject{}, err
	}
	if described > 1 {
		return ledger.PendingSubject{}, formError("PendingInput.Subject", "names at most one of a target branch, a credential and a report")
	}
	return s, nil
}

// checkPendingContent returns a form error unless in has a known kind and
// stops, a question, a background and options, none of them blank.
func checkPendingContent(in ledger.PendingInput) error {
	if !in.Kind.Valid() {
		return formError("PendingInput.Kind", "%q is not a pending kind", in.Kind)
	}
	if !in.Stops.Valid() {
		return formError("PendingInput.Stops", "%q is not what a pending item stops", in.Stops)
	}
	if err := requireText("PendingInput.Question", in.Question); err != nil {
		return err
	}
	if err := requireText("PendingInput.Background", in.Background); err != nil {
		return err
	}
	if len(in.Options) == 0 {
		return formError("PendingInput.Options", "is required")
	}
	for i, o := range in.Options {
		if err := requireText(fmt.Sprintf("PendingInput.Options[%d]", i), o); err != nil {
			return err
		}
	}
	return nil
}

// checkPendingTexts checks in's question, background, options, recommendation
// and By.Reason against the format of the ledger's texts.
func checkPendingTexts(in ledger.PendingInput) error {
	type text struct {
		spec        ledgertext.Spec
		field, text string
	}
	texts := []text{
		{ledgertext.Question, "PendingInput.Question", in.Question},
		{ledgertext.PendingContext, "PendingInput.Background", in.Background},
	}
	for i, o := range in.Options {
		texts = append(texts, text{ledgertext.Option, fmt.Sprintf("PendingInput.Options[%d]", i), o})
	}
	texts = append(texts,
		text{ledgertext.PendingRecommendation, "PendingInput.Recommendation", in.Recommendation},
		text{ledgertext.Reason, "By.Reason", in.By.Reason})
	for _, t := range texts {
		if err := checkText(t.spec, t.field, t.text); err != nil {
			return err
		}
	}
	return nil
}

// pendingScope names the pending item id and the cause's record.
func pendingScope(id ids.PendingID, by ledger.By) model.Scope {
	return withCause(model.Scope{Pendings: []ids.PendingID{id}}, by.Cause)
}

// checkPendingCall runs the checks of a call on the pending item id that come
// before its state and returns the item: that b holds it, then required, the
// form error of the call's own input or nil, then the form of by and its
// cause.
func checkPendingCall(b *model.Book, id ids.PendingID, by ledger.By, required error) (ledger.PendingRecord, error) {
	p, err := lookupPending(b, id)
	if err != nil {
		return ledger.PendingRecord{}, err
	}
	if required != nil {
		return ledger.PendingRecord{}, required
	}
	if err := checkBy("By", by); err != nil {
		return ledger.PendingRecord{}, err
	}
	if err := checkCause(b, by.Cause); err != nil {
		return ledger.PendingRecord{}, err
	}
	return p, nil
}

// notePending is the mutation of NotePending.
type notePending struct {
	in ledger.PendingNoteInput
}

// Scope names the pending item and the cause's record.
func (m notePending) Scope() model.Scope { return pendingScope(m.in.Pending, m.in.By) }

// Apply appends the note, on any pending item and each time it is called; the
// note's text is not checked.
func (m notePending) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if _, err := checkPendingCall(b, in.Pending, in.By, requireText("PendingNoteInput.Text", in.Text)); err != nil {
		return model.Writes{}, err
	}
	if err := checkReason(ledgertext.Reason, in.By); err != nil {
		return model.Writes{}, err
	}
	n := model.PendingNoteWrite{Pending: in.Pending, Note: ledger.PendingNote{At: env.Now, Text: in.Text}}
	return model.Writes{By: in.By, PendingNotes: []model.PendingNoteWrite{n}}, nil
}

// answerPending is the mutation of AnswerPending.
type answerPending struct {
	in ledger.PendingAnswerInput
}

// Scope names the pending item and the cause's record.
func (m answerPending) Scope() model.Scope { return pendingScope(m.in.Pending, m.in.By) }

// Apply records the first answer, also of a withdrawn pending item. The answer
// is the user's words and is not checked. The same answer again writes
// nothing; a different one fails with *ledger.AnsweredError.
func (m answerPending) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	p, err := checkPendingCall(b, in.Pending, in.By, requireText("PendingAnswerInput.Text", in.Text))
	if err != nil {
		return model.Writes{}, err
	}
	if p.Answer != nil && p.Answer.Text != in.Text {
		return model.Writes{}, &ledger.AnsweredError{Existing: *p.Answer}
	}
	if err := checkReason(ledgertext.Reason, in.By); err != nil {
		return model.Writes{}, err
	}
	if p.Answer != nil {
		return model.Writes{}, nil
	}
	a := model.PendingAnswerWrite{Pending: in.Pending, Answer: ledger.PendingAnswer{At: env.Now, Text: in.Text, By: in.By.Registrant}}
	return model.Writes{By: in.By, PendingAnswers: []model.PendingAnswerWrite{a}}, nil
}

// withdrawPending is the mutation of WithdrawPending.
type withdrawPending struct {
	in ledger.PendingWithdrawInput
}

// Scope names the pending item and the cause's record.
func (m withdrawPending) Scope() model.Scope { return pendingScope(m.in.Pending, m.in.By) }

// Apply withdraws the pending item, also an answered one, for the reason
// By.Reason, which is required. Withdrawing it again writes nothing and keeps
// the first reason.
func (m withdrawPending) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	p, err := checkPendingCall(b, in.Pending, in.By, requireText("By.Reason", in.By.Reason))
	if err != nil {
		return model.Writes{}, err
	}
	if err := checkReason(ledgertext.Reason, in.By); err != nil {
		return model.Writes{}, err
	}
	if p.Withdrawn != nil {
		return model.Writes{}, nil
	}
	r := model.PendingWithdrawal{Pending: in.Pending, Removal: ledger.Removal{At: env.Now, By: in.By.Registrant, Reason: in.By.Reason}}
	return model.Writes{By: in.By, PendingWithdrawals: []model.PendingWithdrawal{r}}, nil
}
