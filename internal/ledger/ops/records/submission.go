package records

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// registerSubmission is the mutation of RegisterSubmission.
type registerSubmission struct {
	in         ledger.SubmissionInput
	derivation Derivation
}

// Scope names the unit, whose events the new one follows, with the closure
// the event needs, and the cause's record.
func (m *registerSubmission) Scope() model.Scope {
	return withCause(model.Scope{Items: []ids.ItemID{m.in.Unit}, Closure: true}, m.in.By.Cause)
}

// Apply registers a submission of the unit and its submitted event; calls are
// not deduplicated. The checks after which the caller must not commit run
// before the recoverable ones.
func (m *registerSubmission) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	unit, err := find(b.Items, ledger.RecordKindItem, in.Unit)
	if err != nil {
		return model.Writes{}, err
	}
	if unit.Kind != ledger.ItemUnit {
		return model.Writes{}, formError("SubmissionInput.Unit", "is a %s; only a unit is submitted", unit.Kind)
	}
	if err := checkSubmissionFields(in); err != nil {
		return model.Writes{}, err
	}
	if err := checkNotEnded(m.derivation, b, in.Unit); err != nil {
		return model.Writes{}, err
	}
	if err := checkPlanVersion(m.derivation, b, in.Unit, in.PlanVersion); err != nil {
		return model.Writes{}, err
	}
	if err := checkWaitReferences(b, in.By); err != nil {
		return model.Writes{}, err
	}
	id := env.IDs.SubmissionID()
	return model.Writes{
		By: in.By,
		Submissions: []ledger.SubmissionRecord{{
			ID: id, Unit: in.Unit, PlanVersion: in.PlanVersion, Commits: in.Commits, Evidence: in.Evidence,
			Report: in.Report, Export: in.Export, Size: in.Size, RegisteredAt: env.Now, RegisteredBy: in.By.Registrant,
		}},
		Events: []ledger.EventRecord{newEvent(b, env, in.Unit, ledger.Submitted{Submission: id}, in.By)},
	}, nil
}

// checkSubmissionFields returns ErrForm unless a commit range names both ends,
// every artifact given names its path and digest, and a size is given, with
// no negative count, exactly when commits are.
func checkSubmissionFields(in ledger.SubmissionInput) error {
	if c := in.Commits; c != nil {
		if err := requireText("SubmissionInput.Commits.Base", string(c.Base)); err != nil {
			return err
		}
		if err := requireText("SubmissionInput.Commits.Tip", string(c.Tip)); err != nil {
			return err
		}
	}
	for _, a := range []struct {
		field    string
		artifact *ledger.Artifact
	}{{"SubmissionInput.Evidence", in.Evidence}, {"SubmissionInput.Report", in.Report}, {"SubmissionInput.Export", in.Export}} {
		if a.artifact == nil {
			continue
		}
		if err := requireText(a.field+".Path", a.artifact.Path); err != nil {
			return err
		}
		if err := requireText(a.field+".Digest", a.artifact.Digest); err != nil {
			return err
		}
	}
	switch {
	case in.Commits != nil && in.Size == nil:
		return formError("SubmissionInput.Size", "must be given with commits")
	case in.Commits == nil && in.Size != nil:
		return formError("SubmissionInput.Size", "must not be given without commits")
	case in.Size != nil:
		return checkSize("SubmissionInput.Size", *in.Size)
	}
	return nil
}

// checkSize returns ErrForm naming the first negative count of s, the value of
// the input field at path field.
func checkSize(field string, s ledger.ChangeSize) error {
	for _, c := range []struct {
		name string
		n    int
	}{
		{"Files", s.Files},
		{"CodeAdded", s.CodeAdded},
		{"CodeDeleted", s.CodeDeleted},
		{"TestAdded", s.TestAdded},
		{"TestDeleted", s.TestDeleted},
		{"DocAdded", s.DocAdded},
		{"DocDeleted", s.DocDeleted},
		{"GeneratedAdded", s.GeneratedAdded},
		{"GeneratedDeleted", s.GeneratedDeleted},
	} {
		if c.n < 0 {
			return formError(field+"."+c.name, "is negative: %d", c.n)
		}
	}
	return nil
}

// repointSubmission is the mutation of RepointSubmission.
type repointSubmission struct {
	in         ledger.RepointInput
	derivation Derivation
}

// Scope names the submission, which brings its unit with the unit's events
// and plan versions, and the cause's record. The write adds no event, item or
// constraint (C-10(2)), so it needs no closure.
func (m *repointSubmission) Scope() model.Scope {
	return withCause(model.Scope{Submissions: []ids.SubmissionID{m.in.Submission}}, m.in.By.Cause)
}

// Apply points the submission at another plan version of its unit, whether or
// not the unit has ended, and writes nothing when it points there already.
// The checks after which the caller must not commit run before the
// recoverable ones.
func (m *repointSubmission) Apply(b *model.Book, _ model.Env) (model.Writes, error) {
	in := m.in
	if err := checkByForm(in.By); err != nil {
		return model.Writes{}, err
	}
	s, err := findSubmission(b, in.Submission)
	if err != nil {
		return model.Writes{}, err
	}
	if err := checkPlanVersion(m.derivation, b, s.Unit, in.PlanVersion); err != nil {
		return model.Writes{}, err
	}
	if err := checkWaitReferences(b, in.By); err != nil {
		return model.Writes{}, err
	}
	if s.PlanVersion == in.PlanVersion {
		return model.Writes{}, nil
	}
	return model.Writes{By: in.By, Repoints: []model.Repoint{{
		Submission: in.Submission, Old: s.PlanVersion, New: in.PlanVersion, Reason: in.By.Reason,
	}}}, nil
}

// findSubmission returns the submission id of b, or a *ledger.NotFoundError
// when b does not hold it or holds no submitted event of it that is not
// deleted.
func findSubmission(b *model.Book, id ids.SubmissionID) (ledger.SubmissionRecord, error) {
	s, err := find(b.Submissions, ledger.RecordKindSubmission, id)
	if err != nil {
		return s, err
	}
	for _, e := range b.Events[s.Unit] {
		if p, ok := e.Payload.(ledger.Submitted); ok && p.Submission == id && e.Deleted == nil {
			return s, nil
		}
	}
	return ledger.SubmissionRecord{}, &ledger.NotFoundError{Kind: ledger.RecordKindSubmission, ID: string(id)}
}
