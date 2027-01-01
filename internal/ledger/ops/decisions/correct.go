package decisions

import (
	"fmt"
	"maps"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// correct is the mutation of Correct.
type correct struct {
	in ledger.CorrectionInput
}

// Scope names the event or the decision, and the records of the new cause,
// the new basis and the input's cause.
func (m correct) Scope() model.Scope {
	in := m.in
	var s model.Scope
	if in.Event != "" {
		s.Events = []ids.EventID{in.Event}
	}
	if in.Decision != "" {
		s.Decisions = []ids.DecisionID{in.Decision}
	}
	if f := in.EventFix; f != nil && f.Cause != nil {
		s = withCause(s, *f.Cause)
	}
	if f := in.DecisionFix; f != nil && f.Basis != nil && f.Basis.Pending != "" {
		s.Pendings = addOnce(s.Pendings, f.Basis.Pending)
	}
	return withCause(s, in.By.Cause)
}

// Apply checks the correction and returns it with the values it replaces.
// Members equal to the current values are left out; when none is left it
// writes nothing.
func (m correct) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if (in.Event == "") == (in.Decision == "") {
		return model.Writes{}, formError("CorrectionInput.Event", "names exactly one of an event and a decision")
	}
	fix := correctEvent
	if in.Decision != "" {
		fix = correctDecision
	}
	w, err := fix(b, in)
	if err != nil || w.NewEvent == nil && w.NewDecision == nil {
		return model.Writes{}, err
	}
	w.Record.At, w.Record.By, w.Record.Reason = env.Now, in.By.Registrant, in.By.Reason
	return model.Writes{By: in.By, Corrections: []model.CorrectionWrite{w}}, nil
}

// correctEvent checks the correction of an event and returns it without its
// time, registrant and reason; NewEvent is nil when nothing changes.
func correctEvent(b *model.Book, in ledger.CorrectionInput) (model.CorrectionWrite, error) {
	e, err := lookupEvent(b, in.Event)
	if err != nil {
		return model.CorrectionWrite{}, err
	}
	f := in.EventFix
	if f == nil || in.DecisionFix != nil {
		return model.CorrectionWrite{}, formError("CorrectionInput.EventFix", "is the only fix set when an event is corrected")
	}
	if f.Reason == nil && f.Cause == nil && f.IssueTexts == nil {
		return model.CorrectionWrite{}, formError("CorrectionInput.EventFix", "sets no field")
	}
	var cause ledger.Cause
	if f.Cause != nil {
		cause = *f.Cause
	}
	var issues map[string]string
	err = firstError(
		func() error { return checkAmendBy(in.By) },
		func() error { return checkNewReason(e, f.Reason) },
		func() error { return checkNewCause(cause) },
		func() error { return checkCauseRegistrant(e, cause) },
		func() (err error) { issues, err = issueTexts(e, f.IssueTexts); return err },
		func() error { return checkCause(b, cause) },
		func() error { return checkCause(b, in.By.Cause) },
		func() error { return checkEventTexts(*f) },
		func() error { return checkReason(ledgertext.CorrectionReason, in.By) },
	)
	if err != nil {
		return model.CorrectionWrite{}, err
	}
	old, now := diffEvent(e, issues, *f)
	return model.CorrectionWrite{Event: e.ID, Record: ledger.CorrectionRecord{Event: old}, NewEvent: now}, nil
}

// reasonRequired lists the kinds of event registered only with a reason.
var reasonRequired = []ledger.EventKind{ledger.EventReworked, ledger.EventCancelled, ledger.EventReopened}

// checkNewReason returns a form error when reason, a new reason of e, is blank
// and e's kind is registered only with a reason.
func checkNewReason(e ledger.EventRecord, reason *string) error {
	if reason == nil || !slices.Contains(reasonRequired, e.Kind) {
		return nil
	}
	return requireText("CorrectionInput.EventFix.Reason", *reason)
}

// checkNewCause returns a form error unless c, an event's new cause, is zero
// or has a known kind with exactly the field of that kind set; the error
// names the field under CorrectionInput.EventFix.Cause.
func checkNewCause(c ledger.Cause) error {
	return checkBy("CorrectionInput.EventFix", ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: c})
}

// checkCauseRegistrant returns a form error when c, an event's new cause, is
// not zero and the engine did not register e: only the engine's events carry
// a cause.
func checkCauseRegistrant(e ledger.EventRecord, c ledger.Cause) error {
	if c == (ledger.Cause{}) || e.By.Registrant.Kind == ledger.RegistrantKindEngine {
		return nil
	}
	return formError("CorrectionInput.EventFix.Cause", "cannot be given to event %s, registered by a %s", e.ID, e.By.Registrant.Kind)
}

// issueTexts returns the current text of each issue texts names, or a form
// error unless e is a return with every one of those issues and no text is
// blank. Issues are checked in the order of their IDs.
func issueTexts(e ledger.EventRecord, texts map[string]string) (map[string]string, error) {
	if len(texts) == 0 {
		return nil, nil
	}
	r, ok := e.Payload.(ledger.Returned)
	if !ok {
		return nil, formError("CorrectionInput.EventFix.IssueTexts", "names review issues, but event %s is %s", e.ID, e.Kind)
	}
	current := make(map[string]string, len(texts))
	for _, id := range slices.Sorted(maps.Keys(texts)) {
		i := slices.IndexFunc(r.Issues, func(x ledger.ReviewIssue) bool { return x.ID == id })
		if i < 0 {
			return nil, formError(issueField(id), "names no issue of event %s", e.ID)
		}
		if err := requireText(issueField(id), texts[id]); err != nil {
			return nil, err
		}
		current[id] = r.Issues[i].Text
	}
	return current, nil
}

func issueField(id string) string { return fmt.Sprintf("CorrectionInput.EventFix.IssueTexts[%s]", id) }

// checkEventTexts checks the new reason and issue texts of f against the
// format of the ledger's texts.
func checkEventTexts(f ledger.EventFix) error {
	if f.Reason != nil {
		if err := checkText(ledgertext.Reason, "CorrectionInput.EventFix.Reason", *f.Reason); err != nil {
			return err
		}
	}
	for _, id := range slices.Sorted(maps.Keys(f.IssueTexts)) {
		if err := checkText(ledgertext.ReturnIssue, issueField(id), f.IssueTexts[id]); err != nil {
			return err
		}
	}
	return nil
}

// diffEvent returns the values of e that f replaces and the values that
// replace them, for the members where they differ; both nil when none does.
// current holds the current text of each issue f names.
func diffEvent(e ledger.EventRecord, current map[string]string, f ledger.EventFix) (old, now *ledger.EventFix) {
	var o, n ledger.EventFix
	if f.Reason != nil && *f.Reason != e.By.Reason {
		o.Reason, n.Reason = new(e.By.Reason), new(*f.Reason)
	}
	if f.Cause != nil && *f.Cause != e.By.Cause {
		o.Cause, n.Cause = new(e.By.Cause), new(*f.Cause)
	}
	for id, text := range f.IssueTexts {
		if text == current[id] {
			continue
		}
		if o.IssueTexts == nil {
			o.IssueTexts, n.IssueTexts = map[string]string{}, map[string]string{}
		}
		o.IssueTexts[id], n.IssueTexts[id] = current[id], text
	}
	if o.Reason == nil && o.Cause == nil && o.IssueTexts == nil {
		return nil, nil
	}
	return &o, &n
}

// correctDecision checks the correction of a decision and returns it without
// its time, registrant and reason; NewDecision is nil when nothing changes.
// The corrected decision must still have the content its source requires.
func correctDecision(b *model.Book, in ledger.CorrectionInput) (model.CorrectionWrite, error) {
	d, err := lookupDecision(b, in.Decision)
	if err != nil {
		return model.CorrectionWrite{}, err
	}
	f := in.DecisionFix
	if f == nil || in.EventFix != nil {
		return model.CorrectionWrite{}, formError("CorrectionInput.DecisionFix", "is the only fix set when a decision is corrected")
	}
	if f.Options == nil && f.Basis == nil && !slices.ContainsFunc(fixTexts(f), func(p **string) bool { return *p != nil }) {
		return model.CorrectionWrite{}, formError("CorrectionInput.DecisionFix", "sets no field")
	}
	const prefix = "CorrectionInput.DecisionFix."
	err = firstError(
		func() error { return checkAmendBy(in.By) },
		func() error { return checkDecisionContent(prefix, fixDecision(d, *f)) },
		func() error { return checkBasis(b, f.Basis) },
		func() error { return checkCause(b, in.By.Cause) },
		func() error {
			return checkDecisionTexts(prefix, fixDecision(ledger.DecisionRecord{Source: d.Source}, *f))
		},
		func() error { return checkReason(ledgertext.CorrectionReason, in.By) },
	)
	if err != nil {
		return model.CorrectionWrite{}, err
	}
	old, now := diffDecision(d, *f)
	return model.CorrectionWrite{Decision: d.ID, Record: ledger.CorrectionRecord{Decision: old}, NewDecision: now}, nil
}

// fixTexts and recordTexts list the text members of a fix and the matching
// fields of a decision, in the same order.
func fixTexts(f *ledger.DecisionFix) []**string {
	return []**string{&f.Question, &f.Choice, &f.Rationale, &f.Undo}
}

func recordTexts(d *ledger.DecisionRecord) []*string {
	return []*string{&d.Question, &d.Choice, &d.Rationale, &d.Undo}
}

// fixDecision returns d with the members f sets; a zero basis clears d's.
func fixDecision(d ledger.DecisionRecord, f ledger.DecisionFix) ledger.DecisionRecord {
	texts := recordTexts(&d)
	for i, p := range fixTexts(&f) {
		if *p != nil {
			*texts[i] = **p
		}
	}
	if f.Options != nil {
		d.Options = f.Options
	}
	if f.Basis != nil {
		d.Basis = nil
		if *f.Basis != (ledger.Basis{}) {
			d.Basis = f.Basis
		}
	}
	return d
}

// diffDecision returns the values of d that f replaces and the values that
// replace them, for the members where they differ; both nil when none does. A
// replaced value that was empty is the empty value, not nil.
func diffDecision(d ledger.DecisionRecord, f ledger.DecisionFix) (old, now *ledger.DecisionFix) {
	var o, n ledger.DecisionFix
	changed := false
	texts, was, is := recordTexts(&d), fixTexts(&o), fixTexts(&n)
	for i, p := range fixTexts(&f) {
		if *p != nil && **p != *texts[i] {
			*was[i], *is[i], changed = new(*texts[i]), new(**p), true
		}
	}
	if f.Options != nil && !slices.Equal(f.Options, d.Options) {
		o.Options, n.Options, changed = append([]string{}, d.Options...), f.Options, true
	}
	if f.Basis != nil && *f.Basis != basisOf(d.Basis) {
		o.Basis, n.Basis, changed = new(basisOf(d.Basis)), new(*f.Basis), true
	}
	if !changed {
		return nil, nil
	}
	return &o, &n
}

// checkAmendBy returns a form error unless by is well formed and gives a
// reason.
func checkAmendBy(by ledger.By) error {
	if err := requireText("By.Reason", by.Reason); err != nil {
		return err
	}
	return checkBy("By", by)
}

// firstError runs checks in order and returns the first error.
func firstError(checks ...func() error) error {
	for _, check := range checks {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}
