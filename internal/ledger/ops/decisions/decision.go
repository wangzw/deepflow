package decisions

import (
	"cmp"
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// recordDecision is the mutation of RecordDecision.
type recordDecision struct {
	in ledger.DecisionInput
}

// Scope names the project, the item, the basis's pending item and the cause's
// record; and, when a run registers the decision, the runs of its session,
// whose decisions are searched for a repeat.
func (m recordDecision) Scope() model.Scope {
	in := m.in
	var s model.Scope
	if in.Project != "" {
		s.Projects = []ids.ProjectID{in.Project}
	}
	if in.Item != "" {
		s.Items = []ids.ItemID{in.Item}
	}
	if in.Basis != nil && in.Basis.Pending != "" {
		s.Pendings = []ids.PendingID{in.Basis.Pending}
	}
	if in.By.Registrant.Kind == ledger.RegistrantKindRun {
		s.SessionRuns = sessionRuns(in)
	}
	return withCause(s, in.By.Cause)
}

// Apply checks the decision and returns its record. When a run registers it
// and a run of the same session registered a decision with the same content
// before, it writes nothing and names that decision as the duplicate.
func (m recordDecision) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	d := ledger.DecisionRecord{
		Project: in.Project, Item: in.Item, Source: in.Source, Question: in.Question, Options: in.Options,
		Choice: in.Choice, Rationale: in.Rationale, Undo: in.Undo, Basis: in.Basis,
		RejectedIssues: in.RejectedIssues, By: in.By,
	}
	if err := checkNewDecision(b, d); err != nil {
		return model.Writes{}, err
	}
	if in.By.Registrant.Kind == ledger.RegistrantKindRun {
		if dup, ok := repeated(b, d, sessionRuns(in)); ok {
			return model.Writes{Duplicate: ledger.RecordRef{Kind: ledger.RecordKindDecision, ID: string(dup)}}, nil
		}
	}
	d.ID, d.RegisteredAt = env.IDs.DecisionID(), env.Now
	return model.Writes{By: in.By, Decisions: []ledger.DecisionRecord{d}}, nil
}

// checkNewDecision runs the registration checks of d in order: the project
// and the item, then the form of the content and of By, then the basis and
// the cause, then the texts.
func checkNewDecision(b *model.Book, d ledger.DecisionRecord) error {
	if err := requireText("DecisionInput.Project", string(d.Project)); err != nil {
		return err
	}
	if err := checkProject(b, d.Project); err != nil {
		return err
	}
	if d.Item != "" {
		item, err := lookupItem(b, d.Item)
		if err != nil {
			return err
		}
		if item.Project != d.Project {
			return formError("DecisionInput.Project", "is %s, but item %s belongs to %s", d.Project, d.Item, item.Project)
		}
	}
	for _, check := range []func() error{
		func() error { return checkDecisionContent("DecisionInput.", d) },
		func() error { return checkBy("By", d.By) },
		func() error { return checkBasis(b, d.Basis) },
		func() error { return checkCause(b, d.By.Cause) },
		func() error { return checkDecisionTexts("DecisionInput.", d) },
		func() error { return checkReason(ledgertext.Reason, d.By) },
	} {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

// checkDecisionContent returns a form error unless d has a known source, a
// question and a choice, and, when a session made it, options, a rationale
// and an undo; no option or rejected issue may be blank, and a basis names
// exactly one of a grant and a pending item. The field a form error names is
// prefixed with prefix.
func checkDecisionContent(prefix string, d ledger.DecisionRecord) error {
	if !d.Source.Valid() {
		return formError(prefix+"Source", "%q is not a decision source", d.Source)
	}
	session := d.Source == ledger.DecisionSourceSession
	if err := requireText(prefix+"Question", d.Question); err != nil {
		return err
	}
	if session && len(d.Options) == 0 {
		return formError(prefix+"Options", "is required when a session decides")
	}
	for i, o := range d.Options {
		if err := requireText(fmt.Sprintf("%sOptions[%d]", prefix, i), o); err != nil {
			return err
		}
	}
	for _, f := range []struct {
		name, text string
		required   bool
	}{{"Choice", d.Choice, true}, {"Rationale", d.Rationale, session}, {"Undo", d.Undo, session}} {
		if f.required {
			if err := requireText(prefix+f.name, f.text); err != nil {
				return err
			}
		}
	}
	if b := d.Basis; b != nil && (b.Grant == "") == (b.Pending == "") {
		return formError(prefix+"Basis", "names exactly one of a grant and a pending item")
	}
	for i, id := range d.RejectedIssues {
		if err := requireText(fmt.Sprintf("%sRejectedIssues[%d]", prefix, i), id); err != nil {
			return err
		}
	}
	return nil
}

// checkBasis returns a *ledger.TargetNotFoundError in the role basis when
// basis names a pending item b does not hold. Whether the item has an answer
// is not checked.
func checkBasis(b *model.Book, basis *ledger.Basis) error {
	if basis == nil || basis.Pending == "" {
		return nil
	}
	_, err := lookupPending(b, basis.Pending)
	return asTarget(err, ledger.TargetRoleBasis)
}

// checkDecisionTexts checks d's question, options, choice, rationale and undo
// against the format of the ledger's texts, with prefix before each field. The
// choice of a decision the user made is the user's words and not checked.
func checkDecisionTexts(prefix string, d ledger.DecisionRecord) error {
	type text struct {
		spec        ledgertext.Spec
		field, text string
	}
	texts := []text{{ledgertext.Question, "Question", d.Question}}
	for i, o := range d.Options {
		texts = append(texts, text{ledgertext.Option, fmt.Sprintf("Options[%d]", i), o})
	}
	if d.Source != ledger.DecisionSourceUser {
		texts = append(texts, text{ledgertext.DecisionChoice, "Choice", d.Choice})
	}
	texts = append(texts, text{ledgertext.DecisionReason, "Rationale", d.Rationale}, text{ledgertext.Undo, "Undo", d.Undo})
	for _, t := range texts {
		if err := checkText(t.spec, prefix+t.field, t.text); err != nil {
			return err
		}
	}
	return nil
}

// sessionRuns returns the runs of the registrant's session, its own run
// included even when SessionRuns leaves it out.
func sessionRuns(in ledger.DecisionInput) []ids.RunID {
	return addOnce(in.SessionRuns, in.By.Registrant.Run)
}

// repeated returns the decision of b that a run of runs registered first,
// among those whose first content equals d's content.
func repeated(b *model.Book, d ledger.DecisionRecord, runs []ids.RunID) (ids.DecisionID, bool) {
	var same []ledger.DecisionRecord
	for _, e := range b.Decisions {
		r := e.By.Registrant
		if r.Kind == ledger.RegistrantKindRun && slices.Contains(runs, r.Run) && sameContent(firstContent(e), d) {
			same = append(same, e)
		}
	}
	if len(same) == 0 {
		return "", false
	}
	first := slices.MinFunc(same, func(x, y ledger.DecisionRecord) int {
		return cmp.Or(x.RegisteredAt.Compare(y.RegisteredAt), cmp.Compare(x.ID, y.ID))
	})
	return first.ID, true
}

// firstContent returns d with each correctable field as first registered: the
// value the earliest correction of the field replaced, else the current one.
func firstContent(d ledger.DecisionRecord) ledger.DecisionRecord {
	for _, c := range slices.Backward(d.Corrections) {
		f := c.Decision
		if f == nil {
			continue
		}
		for _, p := range []struct{ dst, old *string }{
			{&d.Question, f.Question}, {&d.Choice, f.Choice}, {&d.Rationale, f.Rationale}, {&d.Undo, f.Undo},
		} {
			if p.old != nil {
				*p.dst = *p.old
			}
		}
		if f.Options != nil {
			d.Options = f.Options
		}
		if f.Basis != nil {
			d.Basis = f.Basis
		}
	}
	return d
}

// sameContent reports whether x and y have the same content: every field but
// the identifier, the registration and the corrections. No options equals an
// empty list, and no basis equals a zero one.
func sameContent(x, y ledger.DecisionRecord) bool {
	return x.Project == y.Project && x.Item == y.Item && x.Source == y.Source && x.Question == y.Question &&
		slices.Equal(x.Options, y.Options) && x.Choice == y.Choice && x.Rationale == y.Rationale &&
		x.Undo == y.Undo && basisOf(x.Basis) == basisOf(y.Basis) && slices.Equal(x.RejectedIssues, y.RejectedIssues)
}

func basisOf(b *ledger.Basis) ledger.Basis {
	if b == nil {
		return ledger.Basis{}
	}
	return *b
}
