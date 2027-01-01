package store

import (
	"errors"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

func (w *persistWorld) decision(item ids.ItemID, by ledger.Registrant) ledger.DecisionRecord {
	return ledger.DecisionRecord{
		ID: nextID[ids.DecisionID](&w.ids), Project: w.project, Item: item, Source: ledger.DecisionSourceSession,
		Question: "which?", Options: []string{"a", "b"}, Choice: "a", Rationale: "because", Undo: "switch",
		Basis: &ledger.Basis{Grant: "g1"}, RejectedIssues: []string{"i1", "i2"}, RegisteredAt: w.now(),
		By: ledger.By{Registrant: by, Reason: "decided"},
	}
}

func (w *persistWorld) pending(subject ledger.PendingSubject) ledger.PendingRecord {
	subject.Project = w.project
	return ledger.PendingRecord{
		ID: nextID[ids.PendingID](&w.ids), Subject: subject, Kind: ledger.PendingKindDecision,
		Stops: ledger.PendingStopsAction, Question: "what?", Background: "because", Options: []string{"x", "y"},
		Recommendation: "x", RaisedAt: w.now(), By: engineBy("raised"),
	}
}

func runBy(run ids.RunID) ledger.Registrant {
	return ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: run}
}

func loadWords(t *testing.T, tn loadTenants, scope model.Scope) *model.Book {
	t.Helper()
	return mustLoad(t, tn.store, tn.ctx1, nil, scope)
}

// TestPersistDecisions checks the round trip of decisions, with and without a
// basis, rejected issues and an item, and the lookup by session run.
func TestPersistDecisions(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	mustPersist(t, tn, model.Writes{Items: w.items()})

	viaRun := w.decision(w.u2, runBy("run-1"))
	projectOnly := w.decision("", ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"})
	projectOnly.Basis, projectOnly.RejectedIssues, projectOnly.Options = nil, nil, nil
	projectOnly.Source = ledger.DecisionSourceUser
	other := w.decision(w.u1, runBy("run-2"))
	mustPersist(t, tn, model.Writes{Decisions: []ledger.DecisionRecord{viaRun, projectOnly, other}})

	got := loadWords(t, tn, model.Scope{Decisions: []ids.DecisionID{viaRun.ID, projectOnly.ID}})
	checkEqual(t, "Decisions", got.Decisions, map[ids.DecisionID]ledger.DecisionRecord{
		viaRun.ID: viaRun, projectOnly.ID: projectOnly,
	})
	byRun := loadWords(t, tn, model.Scope{SessionRuns: []ids.RunID{"run-1"}})
	checkEqual(t, "Decisions of run-1", byRun.Decisions, map[ids.DecisionID]ledger.DecisionRecord{viaRun.ID: viaRun})
	if other := mustLoad(t, tn.store, tn.ctx2, nil, model.Scope{Decisions: []ids.DecisionID{viaRun.ID}}); len(other.Decisions) != 0 {
		t.Errorf("tenant two sees a decision of tenant one: %+v", other.Decisions)
	}
}

// TestPersistPendingLifecycle checks pending items of each subject shape, notes
// in order, one answer and one withdrawal.
func TestPersistPendingLifecycle(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	mustPersist(t, tn, model.Writes{Items: w.items()})

	onItem := w.pending(ledger.PendingSubject{Item: w.u2})
	onBranch := w.pending(ledger.PendingSubject{TargetBranch: "main"})
	onCredential := w.pending(ledger.PendingSubject{Credential: "deploy"})
	onReport := w.pending(ledger.PendingSubject{Report: "report-1"})
	onProject := w.pending(ledger.PendingSubject{})
	onProject.Options = nil
	all := []ledger.PendingRecord{onItem, onBranch, onCredential, onReport, onProject}
	mustPersist(t, tn, model.Writes{Pendings: all})

	n1 := ledger.PendingNote{At: w.now(), Text: "first"}
	n2 := ledger.PendingNote{At: w.now(), Text: "second"}
	mustPersist(t, tn, model.Writes{PendingNotes: []model.PendingNoteWrite{
		{Pending: onItem.ID, Note: n1}, {Pending: onBranch.ID, Note: n1},
	}})
	mustPersist(t, tn, model.Writes{PendingNotes: []model.PendingNoteWrite{{Pending: onItem.ID, Note: n2}}})
	answer := ledger.PendingAnswer{At: w.now(), By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}, Text: "x"}
	mustPersist(t, tn, model.Writes{PendingAnswers: []model.PendingAnswerWrite{{Pending: onItem.ID, Answer: answer}}})
	gone := w.removal("not needed")
	mustPersist(t, tn, model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{Pending: onBranch.ID, Removal: gone}}})

	onItem.Notes, onItem.Answer = []ledger.PendingNote{n1, n2}, &answer
	onBranch.Notes, onBranch.Withdrawn = []ledger.PendingNote{n1}, &gone
	want := map[ids.PendingID]ledger.PendingRecord{}
	for _, r := range []ledger.PendingRecord{onItem, onBranch, onCredential, onReport, onProject} {
		want[r.ID] = r
	}
	got := loadWords(t, tn, model.Scope{Pendings: []ids.PendingID{onItem.ID, onBranch.ID, onCredential.ID, onReport.ID, onProject.ID}})
	checkEqual(t, "Pendings", got.Pendings, want)
}

// TestPersistEventCorrection checks that a correction of an event changes its
// reason, cause and issue texts, keeps the rest, stores the replaced values and
// keeps the order of two corrections.
func TestPersistEventCorrection(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	returned := w.event(w.u2, 1, ledger.EventReturned, ledger.Returned{
		Submission: "s1", ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{
			{ID: "i1", Owner: ledger.IssueOwnerImplementation, Text: "old one"},
			{ID: "i2", Owner: ledger.IssueOwnerPlan, Text: "old two"},
		},
	}, ledger.Cause{Kind: ledger.CauseKindRun, Run: "run-1"})
	mustPersist(t, tn, model.Writes{Items: w.items(), Events: []ledger.EventRecord{returned}})

	reason, newCause := "better reason", ledger.Cause{Kind: ledger.CauseKindControl, Control: "c1"}
	oldReason, oldCause := returned.By.Reason, returned.By.Cause
	first := ledger.CorrectionRecord{
		At: w.now(), By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}, Reason: "wrong cause",
		Event: &ledger.EventFix{Reason: &oldReason, Cause: &oldCause, IssueTexts: map[string]string{"i2": "old two"}},
	}
	mustPersist(t, tn, model.Writes{Corrections: []model.CorrectionWrite{{
		Event: returned.ID, Record: first,
		NewEvent: &ledger.EventFix{Reason: &reason, Cause: &newCause, IssueTexts: map[string]string{"i2": "new two"}},
	}}})
	clear := ledger.Cause{}
	second := ledger.CorrectionRecord{
		At: w.now(), By: first.By, Reason: "no cause", Event: &ledger.EventFix{Cause: &newCause},
	}
	mustPersist(t, tn, model.Writes{Corrections: []model.CorrectionWrite{{
		Event: returned.ID, Record: second, NewEvent: &ledger.EventFix{Cause: &clear},
	}}})

	want := returned
	want.By.Reason, want.By.Cause = reason, ledger.Cause{}
	want.Payload = ledger.Returned{
		Submission: "s1", ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{
			{ID: "i1", Owner: ledger.IssueOwnerImplementation, Text: "old one"},
			{ID: "i2", Owner: ledger.IssueOwnerPlan, Text: "new two"},
		},
	}
	want.Corrections = []ledger.CorrectionRecord{first, second}
	got := loadWords(t, tn, model.Scope{Items: []ids.ItemID{w.u2}}).Events[w.u2]
	checkEqual(t, "events after two corrections", got, []ledger.EventRecord{want})

	missing := model.CorrectionWrite{Event: "missing", Record: first, NewEvent: &ledger.EventFix{Reason: &reason}}
	if err := persist(tn, model.Writes{Corrections: []model.CorrectionWrite{missing}}); !errors.Is(err, ErrNotFound) {
		t.Errorf("correction of a missing event: error %v, want ErrNotFound", err)
	}
}

// TestPersistDecisionCorrection checks a correction of a decision, including
// the nil versus empty distinction of options and the clearing of the basis.
func TestPersistDecisionCorrection(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	d := w.decision(w.u2, runBy("run-1"))
	mustPersist(t, tn, model.Writes{Items: w.items(), Decisions: []ledger.DecisionRecord{d}})

	user := ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}
	question, choice := "which one?", "b"
	oldQuestion, oldChoice := d.Question, d.Choice
	first := ledger.CorrectionRecord{
		At: w.now(), By: user, Reason: "typo",
		Decision: &ledger.DecisionFix{Question: &oldQuestion, Choice: &oldChoice, Options: d.Options},
	}
	mustPersist(t, tn, model.Writes{Corrections: []model.CorrectionWrite{{
		Decision: d.ID, Record: first,
		NewDecision: &ledger.DecisionFix{Question: &question, Choice: &choice, Options: []string{}},
	}}})
	got := loadWords(t, tn, model.Scope{Decisions: []ids.DecisionID{d.ID}}).Decisions[d.ID]
	want := d
	want.Question, want.Choice, want.Options = question, choice, []string{}
	want.Corrections = []ledger.CorrectionRecord{first}
	checkEqual(t, "decision after the first correction", got, want)

	second := ledger.CorrectionRecord{
		At: w.now(), By: user, Reason: "basis",
		Decision: &ledger.DecisionFix{Basis: d.Basis, Options: []string{}},
	}
	mustPersist(t, tn, model.Writes{Corrections: []model.CorrectionWrite{{
		Decision: d.ID, Record: second, NewDecision: &ledger.DecisionFix{Basis: &ledger.Basis{}},
	}}})
	got = loadWords(t, tn, model.Scope{Decisions: []ids.DecisionID{d.ID}}).Decisions[d.ID]
	want.Basis, want.Corrections = nil, []ledger.CorrectionRecord{first, second}
	checkEqual(t, "decision after the second correction", got, want)

	rationale := "r"
	third := ledger.CorrectionRecord{At: w.now(), By: user, Reason: "empty", Decision: &ledger.DecisionFix{Rationale: &d.Rationale}}
	mustPersist(t, tn, model.Writes{Corrections: []model.CorrectionWrite{{
		Decision: d.ID, Record: third, NewDecision: &ledger.DecisionFix{Rationale: &rationale},
	}}})
	got = loadWords(t, tn, model.Scope{Decisions: []ids.DecisionID{d.ID}}).Decisions[d.ID]
	if got.Rationale != rationale || got.Options == nil || len(got.Options) != 0 || got.Question != question {
		t.Errorf("a correction of the rationale changed other fields: %+v", got)
	}
	if n := len(got.Corrections); n != 3 {
		t.Errorf("corrections = %d, want 3", n)
	}

	missing := model.CorrectionWrite{Decision: "missing", Record: first, NewDecision: &ledger.DecisionFix{Question: &question}}
	if err := persist(tn, model.Writes{Corrections: []model.CorrectionWrite{missing}}); !errors.Is(err, ErrNotFound) {
		t.Errorf("correction of a missing decision: error %v, want ErrNotFound", err)
	}
}

// TestPersistWordsDefects checks the errors of decisions, pending items and
// corrections, and that a refused write leaves nothing behind.
func TestPersistWordsDefects(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	returned := w.event(w.u1, 1, ledger.EventReturned, ledger.Returned{
		Submission: "s1", ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{{ID: "i1", Owner: ledger.IssueOwnerImplementation, Text: "t"}},
	}, ledger.Cause{})
	started := w.event(w.u1, 2, ledger.EventStarted, ledger.Started{}, ledger.Cause{})
	d := w.decision(w.u1, runBy("run-1"))
	p := w.pending(ledger.PendingSubject{Item: w.u1})
	answered := w.pending(ledger.PendingSubject{})
	withdrawn := w.pending(ledger.PendingSubject{})
	answer := ledger.PendingAnswer{At: w.now(), By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}, Text: "x"}
	mustPersist(t, tn, model.Writes{
		Items: w.items(), Events: []ledger.EventRecord{returned, started}, Decisions: []ledger.DecisionRecord{d},
		Pendings:           []ledger.PendingRecord{p, answered, withdrawn},
		PendingAnswers:     []model.PendingAnswerWrite{{Pending: answered.ID, Answer: answer}},
		PendingWithdrawals: []model.PendingWithdrawal{{Pending: withdrawn.ID, Removal: w.removal("x")}},
	})

	text := "t"
	user := ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}
	record := func() ledger.CorrectionRecord { return ledger.CorrectionRecord{At: w.now(), By: user, Reason: "r"} }
	fix := func(e ledger.EventFix) model.Writes {
		return model.Writes{Corrections: []model.CorrectionWrite{{Event: returned.ID, Record: record(), NewEvent: &e}}}
	}
	badDecision := func(mutate func(*ledger.DecisionRecord)) model.Writes {
		r := w.decision(w.u1, runBy("run-1"))
		mutate(&r)
		return model.Writes{Decisions: []ledger.DecisionRecord{r}}
	}
	badPending := func(mutate func(*ledger.PendingRecord)) model.Writes {
		r := w.pending(ledger.PendingSubject{})
		mutate(&r)
		return model.Writes{Pendings: []ledger.PendingRecord{r}}
	}
	cases := []struct {
		name  string
		write model.Writes
		want  error
		field string
	}{
		{"a decision twice", model.Writes{Decisions: []ledger.DecisionRecord{d}}, ErrConflict, ""},
		{"a decision without an identifier", badDecision(func(r *ledger.DecisionRecord) { r.ID = "" }), ErrInvalid, "ID"},
		{"a decision without a project", badDecision(func(r *ledger.DecisionRecord) { r.Project = "" }), ErrInvalid, "Project"},
		{"a decision of an invalid source", badDecision(func(r *ledger.DecisionRecord) { r.Source = "oracle" }), ErrInvalid, "Source"},
		{"a decision of an invalid registrant", badDecision(func(r *ledger.DecisionRecord) { r.By.Registrant.Kind = "x" }), ErrInvalid, "By.Registrant"},
		{"a pending item twice", model.Writes{Pendings: []ledger.PendingRecord{p}}, ErrConflict, ""},
		{"a pending item of an invalid kind", badPending(func(r *ledger.PendingRecord) { r.Kind = "x" }), ErrInvalid, "Kind"},
		{"a pending item of invalid stops", badPending(func(r *ledger.PendingRecord) { r.Stops = "x" }), ErrInvalid, "Stops"},
		{"a pending item without a project", badPending(func(r *ledger.PendingRecord) { r.Subject.Project = "" }), ErrInvalid, "Project"},
		{"a second answer", model.Writes{PendingAnswers: []model.PendingAnswerWrite{{Pending: answered.ID, Answer: answer}}}, ErrConflict, ""},
		{"an answer of a missing pending item", model.Writes{PendingAnswers: []model.PendingAnswerWrite{{Pending: "missing", Answer: answer}}}, ErrNotFound, ""},
		{"an answer without a time", model.Writes{PendingAnswers: []model.PendingAnswerWrite{{
			Pending: p.ID, Answer: ledger.PendingAnswer{By: user},
		}}}, ErrInvalid, "Answer.At"},
		{"a withdrawal again", model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{Pending: withdrawn.ID, Removal: w.removal("y")}}}, ErrConflict, ""},
		{"a withdrawal of a missing pending item", model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{Pending: "missing", Removal: w.removal("y")}}}, ErrNotFound, ""},
		{"a withdrawal without a time", model.Writes{PendingWithdrawals: []model.PendingWithdrawal{{
			Pending: p.ID, Removal: ledger.Removal{By: user},
		}}}, ErrInvalid, "Removal.At"},
		{"a note of a missing pending item", model.Writes{PendingNotes: []model.PendingNoteWrite{{
			Pending: "missing", Note: ledger.PendingNote{At: w.now(), Text: "n"},
		}}}, ErrNotFound, ""},
		{"a correction of neither", model.Writes{Corrections: []model.CorrectionWrite{{Record: record()}}}, ErrInvalid, "exactly one"},
		{"a correction of both", model.Writes{Corrections: []model.CorrectionWrite{{Event: returned.ID, Decision: d.ID, Record: record()}}}, ErrInvalid, "exactly one"},
		{"an event correction without values", model.Writes{Corrections: []model.CorrectionWrite{{Event: returned.ID, Record: record()}}}, ErrInvalid, "NewEvent"},
		{"an issue the event does not have", fix(ledger.EventFix{IssueTexts: map[string]string{"nope": text}}), ErrInvalid, "nope"},
		{"issue texts of an event that returns nothing", model.Writes{Corrections: []model.CorrectionWrite{{
			Event: started.ID, Record: record(), NewEvent: &ledger.EventFix{IssueTexts: map[string]string{"i1": text}},
		}}}, ErrInvalid, "IssueTexts"},
		{"a cause of an invalid kind", fix(ledger.EventFix{Cause: &ledger.Cause{Kind: "x"}}), ErrInvalid, "Cause.Kind"},
		{"a correction without a time", model.Writes{Corrections: []model.CorrectionWrite{{
			Event: returned.ID, Record: ledger.CorrectionRecord{By: user}, NewEvent: &ledger.EventFix{Reason: &text},
		}}}, ErrInvalid, "Record.At"},
		{"a decision correction with event values", model.Writes{Corrections: []model.CorrectionWrite{{
			Decision: d.ID, Record: record(), NewDecision: &ledger.DecisionFix{Question: &text}, NewEvent: &ledger.EventFix{},
		}}}, ErrInvalid, "event"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := persist(tn, c.write)
			if !errors.Is(err, c.want) {
				t.Fatalf("error %v, want one matching %v", err, c.want)
			}
			if c.field != "" && !strings.Contains(err.Error(), c.field) {
				t.Errorf("error %q does not name %q", err, c.field)
			}
		})
	}
	if n := countWhere[correctionRow](t, tn.first, "1 = 1"); n != 0 {
		t.Errorf("correction rows after the refusals = %d, want 0", n)
	}
	if n := countWhere[pendingNoteRow](t, tn.first, "1 = 1"); n != 0 {
		t.Errorf("note rows after the refusals = %d, want 0", n)
	}
}

// TestPersistEveryGroup persists a Writes of every group of the model at once
// and loads it back.
func TestPersistEveryGroup(t *testing.T) {
	tn := openLoadTenants(t)
	w := newPersistWorld()
	writes := w.structure()
	returned := w.event(w.u2, 2, ledger.EventReturned, ledger.Returned{
		Submission: writes.Submissions[0].ID, ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{{ID: "i1", Owner: ledger.IssueOwnerPlan, Text: "old"}},
	}, ledger.Cause{})
	writes.Events = append(writes.Events, returned)
	d := w.decision(w.u2, runBy("run-1"))
	p := w.pending(ledger.PendingSubject{Item: w.u2})
	note := ledger.PendingNote{At: w.now(), Text: "n"}
	answer := ledger.PendingAnswer{At: w.now(), By: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}, Text: "a"}
	gone := w.removal("not needed")
	user := ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "u"}
	newText, oldText, newQuestion, oldQuestion := "new", "old", "which one?", d.Question
	eventCorrection := ledger.CorrectionRecord{
		At: w.now(), By: user, Reason: "e", Event: &ledger.EventFix{IssueTexts: map[string]string{"i1": oldText}},
	}
	decisionCorrection := ledger.CorrectionRecord{At: w.now(), By: user, Reason: "d", Decision: &ledger.DecisionFix{Question: &oldQuestion}}
	writes.Decisions = []ledger.DecisionRecord{d}
	writes.Pendings = []ledger.PendingRecord{p}
	writes.PendingNotes = []model.PendingNoteWrite{{Pending: p.ID, Note: note}}
	writes.PendingAnswers = []model.PendingAnswerWrite{{Pending: p.ID, Answer: answer}}
	writes.PendingWithdrawals = []model.PendingWithdrawal{{Pending: p.ID, Removal: gone}}
	writes.Corrections = []model.CorrectionWrite{
		{Event: returned.ID, Record: eventCorrection, NewEvent: &ledger.EventFix{IssueTexts: map[string]string{"i1": newText}}},
		{Decision: d.ID, Record: decisionCorrection, NewDecision: &ledger.DecisionFix{Question: &newQuestion}},
	}
	mustPersist(t, tn, writes)

	got := loadWords(t, tn, model.Scope{
		Items: w.all(), Decisions: []ids.DecisionID{d.ID}, Pendings: []ids.PendingID{p.ID},
	})
	wantD := d
	wantD.Question, wantD.Corrections = newQuestion, []ledger.CorrectionRecord{decisionCorrection}
	checkEqual(t, "Decisions", got.Decisions, map[ids.DecisionID]ledger.DecisionRecord{d.ID: wantD})
	wantP := p
	wantP.Notes, wantP.Answer, wantP.Withdrawn = []ledger.PendingNote{note}, &answer, &gone
	checkEqual(t, "Pendings", got.Pendings, map[ids.PendingID]ledger.PendingRecord{p.ID: wantP})
	wantE := returned
	wantE.Payload = ledger.Returned{
		Submission: writes.Submissions[0].ID, ReturnKind: ledger.ReturnKindReview,
		Issues: []ledger.ReviewIssue{{ID: "i1", Owner: ledger.IssueOwnerPlan, Text: newText}},
	}
	wantE.Corrections = []ledger.CorrectionRecord{eventCorrection}
	var gotE ledger.EventRecord
	for _, e := range got.Events[w.u2] {
		if e.ID == returned.ID {
			gotE = e
		}
	}
	checkEqual(t, "the corrected event", gotE, wantE)
	checkKeys(t, "Items", got.Items, w.all()...)
	checkKeys(t, "Holds", got.Holds, writes.Holds[0].ID)
	checkKeys(t, "Submissions", got.Submissions, writes.Submissions[0].ID)
}
