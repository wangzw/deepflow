package records

import (
	"reflect"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

const (
	submissionS ids.SubmissionID = "submission-5"
	submissionD ids.SubmissionID = "submission-6"
)

// submission adds a submission of unit against version v with its submitted
// event, deleted when deleted is set.
func (f *bookBuilder) submission(id ids.SubmissionID, unit ids.ItemID, v int, deleted bool) {
	f.book.Submissions[id] = ledger.SubmissionRecord{
		ID: id, Unit: unit, PlanVersion: v, RegisteredAt: f.tick(), RegisteredBy: testEngine,
	}
	f.event(unit, ledger.Submitted{Submission: id})
	if deleted {
		f.book.Events[unit][len(f.book.Events[unit])-1].Deleted = &ledger.Deletion{}
	}
}

// submissionBook returns a builder of waitBook's Book where unit-9 has plan
// versions 1 and 2 and version 3 with a deleted event, submission-5 against
// version 1 and submission-6 with a deleted event, and unit-10 has version 5.
func submissionBook(add func(*bookBuilder)) func() *model.Book {
	return waitBook(func(f *bookBuilder) {
		f.planVersion(unitU, 1, false)
		f.planVersion(unitU, 2, false)
		f.planVersion(unitU, 3, true)
		f.planVersion(unitX, 5, false)
		f.submission(submissionS, unitU, 1, false)
		f.submission(submissionD, unitU, 2, true)
		if add != nil {
			add(f)
		}
	})
}

// bookDerivation finds the plan versions of b whose plan-registered event is
// not deleted, and says the items of ended have ended.
func bookDerivation(b *model.Book, ended ...ids.ItemID) *fakeDerivation {
	d := &fakeDerivation{ended: map[ids.ItemID]bool{}, versions: map[ids.ItemID]map[int]ledger.PlanVersionState{}}
	for _, id := range ended {
		d.ended[id] = true
	}
	for item, events := range b.Events {
		for _, e := range events {
			if p, ok := e.Payload.(ledger.PlanRegistered); ok && e.Deleted == nil {
				if d.versions[item] == nil {
					d.versions[item] = map[int]ledger.PlanVersionState{}
				}
				d.versions[item][p.Version] = ledger.PlanVersionStatePending
			}
		}
	}
	return d
}

func submissionInput() ledger.SubmissionInput {
	return ledger.SubmissionInput{
		Unit: unitU, PlanVersion: 2,
		Commits:  &ledger.CommitRange{Base: "c0ffee1", Tip: "c0ffee9"},
		Evidence: &ledger.Artifact{Path: "evidence/unit-9.md", Digest: "digest-e"},
		Report:   &ledger.Artifact{Path: "reports/unit-9.md", Digest: "digest-r"},
		Export:   &ledger.Artifact{Path: "export/unit-9.patch", Digest: "digest-x"},
		Size: &ledger.ChangeSize{
			Files: 4, CodeAdded: 120, CodeDeleted: 7, TestAdded: 80, TestDeleted: 2,
			DocAdded: 10, DocDeleted: 1, GeneratedAdded: 3, GeneratedDeleted: 5,
		},
		By: ledger.By{Registrant: testEngine, Reason: "the work items of unit-9 are done"},
	}
}

func applySubmission(in ledger.SubmissionInput, b *model.Book, ended ...ids.ItemID) (model.Writes, error) {
	return (&registerSubmission{in: in, derivation: bookDerivation(b, ended...)}).Apply(b, testEnv())
}

func repointInput() ledger.RepointInput {
	return ledger.RepointInput{
		Submission: submissionS, PlanVersion: 2,
		By: ledger.By{Registrant: testEngine, Reason: "the re-review passed against version 2"},
	}
}

func applyRepoint(in ledger.RepointInput, b *model.Book, ended ...ids.ItemID) (model.Writes, error) {
	return (&repointSubmission{in: in, derivation: bookDerivation(b, ended...)}).Apply(b, testEnv())
}

// TestRegisterSubmission checks that a submission with commits and a size
// keeps every field, that its submitted event is the unit's next one, that
// the Book is unchanged, and that the same call again makes a second one.
func TestRegisterSubmission(t *testing.T) {
	in := submissionInput()
	build := submissionBook(nil)
	b := build()
	w, err := applySubmission(in, b)
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	want := model.Writes{
		By: in.By,
		Submissions: []ledger.SubmissionRecord{{
			ID: "submission-8", Unit: unitU, PlanVersion: 2, Commits: in.Commits, Evidence: in.Evidence,
			Report: in.Report, Export: in.Export, Size: in.Size, RegisteredAt: testNow, RegisteredBy: testEngine,
		}},
		Events: []ledger.EventRecord{{
			ID: "event-9", Item: unitU, Seq: 7, Kind: ledger.EventSubmitted,
			Payload: ledger.Submitted{Submission: "submission-8"}, By: in.By, At: testNow,
		}},
	}
	if !reflect.DeepEqual(w, want) {
		t.Fatalf("Writes = %#v, want %#v", w, want)
	}
	sameBook(t, b, build)

	again, err := applySubmission(in, submissionBook(func(f *bookBuilder) {
		f.book.Submissions["submission-8"] = w.Submissions[0]
		f.book.Events[unitU] = append(f.book.Events[unitU], w.Events...)
	})())
	if err != nil {
		t.Fatalf("again: %v", err)
	}
	if len(again.Submissions) != 1 || len(again.Events) != 1 || again.Events[0].Seq != 8 {
		t.Fatalf("again Writes = %#v, want a new submission with Seq 8", again)
	}
}

// TestRegisterSubmissionWithoutCommits checks that a submission without
// commits, size, evidence, report, export and reason is accepted.
func TestRegisterSubmissionWithoutCommits(t *testing.T) {
	in := ledger.SubmissionInput{Unit: unitU, PlanVersion: 1, By: ledger.By{Registrant: testRun}}
	w, err := applySubmission(in, submissionBook(nil)())
	if err != nil {
		t.Fatalf("Apply: %v", err)
	}
	wantRecord := ledger.SubmissionRecord{
		ID: "submission-8", Unit: unitU, PlanVersion: 1, RegisteredAt: testNow, RegisteredBy: testRun,
	}
	if len(w.Submissions) != 1 || !reflect.DeepEqual(w.Submissions[0], wantRecord) || len(w.Events) != 1 {
		t.Fatalf("Writes = %#v, want the record %#v and its event", w, wantRecord)
	}
}

// TestRegisterSubmissionRejects checks each refusal, a plan version whose
// event is deleted included, and the order of two defects.
func TestRegisterSubmissionRejects(t *testing.T) {
	type edit = func(*ledger.SubmissionInput)
	var (
		badBy = func(in *ledger.SubmissionInput) {
			in.By.Registrant = ledger.Registrant{Kind: ledger.RegistrantKindEngine, Run: "run-5"}
		}
		noUnit     = func(in *ledger.SubmissionInput) { in.Unit = "unit-77" }
		onTask     = func(in *ledger.SubmissionInput) { in.Unit = "task-3" }
		onWorkItem = func(in *ledger.SubmissionInput) { in.Unit = "work-11" }
		blankBase  = func(in *ledger.SubmissionInput) { in.Commits = &ledger.CommitRange{Base: " ", Tip: "c0ffee9"} }
		blankTip   = func(in *ledger.SubmissionInput) { in.Commits = &ledger.CommitRange{Base: "c0ffee1"} }
		evidence   = func(in *ledger.SubmissionInput) { in.Evidence = &ledger.Artifact{Digest: "digest-e"} }
		report     = func(in *ledger.SubmissionInput) { in.Report = &ledger.Artifact{Path: "reports/unit-9.md"} }
		export     = func(in *ledger.SubmissionInput) { in.Export = &ledger.Artifact{Path: " ", Digest: "digest-x"} }
		noVersion  = func(in *ledger.SubmissionInput) { in.PlanVersion = 7 }
		deletedV   = func(in *ledger.SubmissionInput) { in.PlanVersion = 3 }
		otherUnitV = func(in *ledger.SubmissionInput) { in.PlanVersion = 5 }
		noCause    = func(in *ledger.SubmissionInput) {
			in.By.Cause = ledger.Cause{Kind: ledger.CauseKindPending, Pending: "pending-10"}
		}
		longReason = func(in *ledger.SubmissionInput) { in.By.Reason = strings.Repeat("x", 201) }
	)
	unitMissing := &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: "unit-77"}
	versionMissing := func(v string) error {
		return &ledger.NotFoundError{Kind: ledger.RecordKindPlanVersion, ID: "unit-9/" + v}
	}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindPending, ID: "pending-10"}
	for _, tc := range []struct {
		name  string
		edits []edit
		ended bool
		want  error
	}{
		{"malformed registrant", []edit{badBy}, false, ledger.ErrForm},
		{"unit missing", []edit{noUnit}, false, unitMissing},
		{"on a task", []edit{onTask}, false, ledger.ErrForm},
		{"on a work item", []edit{onWorkItem}, false, ledger.ErrForm},
		{"blank base", []edit{blankBase}, false, ledger.ErrForm},
		{"blank tip", []edit{blankTip}, false, ledger.ErrForm},
		{"evidence without path", []edit{evidence}, false, ledger.ErrForm},
		{"report without digest", []edit{report}, false, ledger.ErrForm},
		{"export with blank path", []edit{export}, false, ledger.ErrForm},
		{"unit ended", nil, true, ledger.ErrEnded},
		{"version missing", []edit{noVersion}, false, versionMissing("7")},
		{"version event deleted", []edit{deletedV}, false, versionMissing("3")},
		{"version of another unit", []edit{otherUnitV}, false, versionMissing("5")},
		{"cause missing", []edit{noCause}, false, causeMissing},
		{"reason too long", []edit{longReason}, false, &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemTooLong}},
		{"malformed registrant before missing unit", []edit{badBy, noUnit}, false, ledger.ErrForm},
		{"missing unit before blank base", []edit{noUnit, blankBase}, false, unitMissing},
		{"blank tip before ended", []edit{blankTip}, true, ledger.ErrForm},
		{"ended before missing version", []edit{noVersion}, true, ledger.ErrEnded},
		{"missing version before missing cause", []edit{noVersion, noCause}, false, versionMissing("7")},
		{"missing cause before long reason", []edit{noCause, longReason}, false, causeMissing},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := edited(submissionInput(), tc.edits...)
			var ended []ids.ItemID
			if tc.ended {
				ended = append(ended, in.Unit)
			}
			w, err := applySubmission(in, submissionBook(nil)(), ended...)
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestRegisterSubmissionSizeRules checks that commits and a size come
// together, that a zero size is a size, and that every count of a size must
// not be negative, checked before the ended check.
func TestRegisterSubmissionSizeRules(t *testing.T) {
	noSize := func(in *ledger.SubmissionInput) { in.Size = nil }
	noCommits := func(in *ledger.SubmissionInput) { in.Commits = nil }
	for _, tc := range []struct {
		name  string
		in    ledger.SubmissionInput
		ended bool
	}{
		{"commits without size", edited(submissionInput(), noSize), false},
		{"size without commits", edited(submissionInput(), noCommits), false},
		{"negative size before ended", edited(submissionInput(), func(in *ledger.SubmissionInput) {
			in.Size = &ledger.ChangeSize{DocDeleted: -1}
		}), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ended []ids.ItemID
			if tc.ended {
				ended = append(ended, unitU)
			}
			w, err := applySubmission(tc.in, submissionBook(nil)(), ended...)
			assertError(t, err, ledger.ErrForm)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
	for i := range reflect.TypeFor[ledger.ChangeSize]().NumField() {
		name := reflect.TypeFor[ledger.ChangeSize]().Field(i).Name
		t.Run("negative "+name, func(t *testing.T) {
			size := *submissionInput().Size
			reflect.ValueOf(&size).Elem().Field(i).SetInt(-1)
			in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Size = &size })
			_, err := applySubmission(in, submissionBook(nil)())
			assertError(t, err, ledger.ErrForm)
		})
	}
	t.Run("zero size", func(t *testing.T) {
		in := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.Size = &ledger.ChangeSize{} })
		w, err := applySubmission(in, submissionBook(nil)())
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		if len(w.Submissions) != 1 || w.Submissions[0].Size == nil || *w.Submissions[0].Size != (ledger.ChangeSize{}) {
			t.Fatalf("Submissions = %#v, want one with a zero size", w.Submissions)
		}
	})
}

// TestRepointSubmission checks that pointing a submission at another version
// of its unit is one repoint carrying the reason, also when the unit has
// ended, and that the Book is unchanged.
func TestRepointSubmission(t *testing.T) {
	in := repointInput()
	for _, tc := range []struct {
		name  string
		ended []ids.ItemID
	}{{"unit open", nil}, {"unit ended", []ids.ItemID{unitU}}} {
		t.Run(tc.name, func(t *testing.T) {
			build := submissionBook(nil)
			b := build()
			w, err := applyRepoint(in, b, tc.ended...)
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			want := model.Writes{By: in.By, Repoints: []model.Repoint{{
				Submission: submissionS, Old: 1, New: 2, Reason: in.By.Reason,
			}}}
			if !reflect.DeepEqual(w, want) {
				t.Fatalf("Writes = %#v, want %#v", w, want)
			}
			sameBook(t, b, build)
		})
	}
}

// TestRepointSubmissionSame checks that pointing a submission at the version
// it has writes nothing, judged by that submission's own version, and that
// pointing it back at an earlier version is not refused.
func TestRepointSubmissionSame(t *testing.T) {
	build := submissionBook(func(f *bookBuilder) { f.submission("submission-7", unitU, 2, false) })
	for _, tc := range []struct {
		name       string
		submission ids.SubmissionID
		version    int
		want       model.Writes
	}{
		{"at version 1", submissionS, 1, model.Writes{}},
		{"at version 2", "submission-7", 2, model.Writes{}},
		{"back to version 1", "submission-7", 1, model.Writes{Repoints: []model.Repoint{{
			Submission: "submission-7", Old: 2, New: 1,
		}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			in := edited(repointInput(), func(in *ledger.RepointInput) {
				in.Submission, in.PlanVersion, in.By.Reason = tc.submission, tc.version, ""
			})
			if len(tc.want.Repoints) > 0 {
				tc.want.By = in.By
			}
			w, err := applyRepoint(in, build())
			if err != nil {
				t.Fatalf("Apply: %v", err)
			}
			if !reflect.DeepEqual(w, tc.want) {
				t.Fatalf("Writes = %#v, want %#v", w, tc.want)
			}
		})
	}
}

// TestRepointSubmissionRejects checks each refusal, a submission or a plan
// version whose event is deleted included, and the order of two defects.
func TestRepointSubmissionRejects(t *testing.T) {
	type edit = func(*ledger.RepointInput)
	var (
		badBy = func(in *ledger.RepointInput) {
			in.By.Registrant = ledger.Registrant{Kind: ledger.RegistrantKindControl}
		}
		noSubmission = func(in *ledger.RepointInput) { in.Submission = "submission-77" }
		deletedSub   = func(in *ledger.RepointInput) { in.Submission = submissionD }
		noVersion    = func(in *ledger.RepointInput) { in.PlanVersion = 7 }
		deletedV     = func(in *ledger.RepointInput) { in.PlanVersion = 3 }
		otherUnitV   = func(in *ledger.RepointInput) { in.PlanVersion = 5 }
		noCause      = func(in *ledger.RepointInput) {
			in.By.Cause = ledger.Cause{Kind: ledger.CauseKindEvent, Event: "event-10"}
		}
		twoLines = func(in *ledger.RepointInput) { in.By.Reason = "re-review\npassed" }
		sameV    = func(in *ledger.RepointInput) { in.PlanVersion = 1 }
	)
	badText := &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemNotOneLine}
	subMissing := func(id string) error { return &ledger.NotFoundError{Kind: ledger.RecordKindSubmission, ID: id} }
	versionMissing := func(v string) error {
		return &ledger.NotFoundError{Kind: ledger.RecordKindPlanVersion, ID: "unit-9/" + v}
	}
	causeMissing := &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindEvent, ID: "event-10"}
	for _, tc := range []struct {
		name  string
		edits []edit
		want  error
	}{
		{"malformed registrant", []edit{badBy}, ledger.ErrForm},
		{"submission missing", []edit{noSubmission}, subMissing("submission-77")},
		{"submission event deleted", []edit{deletedSub}, subMissing("submission-6")},
		{"version missing", []edit{noVersion}, versionMissing("7")},
		{"version event deleted", []edit{deletedV}, versionMissing("3")},
		{"version of another unit", []edit{otherUnitV}, versionMissing("5")},
		{"cause missing", []edit{noCause}, causeMissing},
		{"reason on two lines", []edit{twoLines}, badText},
		{"malformed registrant before missing submission", []edit{badBy, noSubmission}, ledger.ErrForm},
		{"missing submission before missing version", []edit{noSubmission, noVersion}, subMissing("submission-77")},
		{"missing version before missing cause", []edit{noVersion, noCause}, versionMissing("7")},
		{"missing cause before bad reason", []edit{noCause, twoLines}, causeMissing},
		{"bad reason before the same version", []edit{sameV, twoLines}, badText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w, err := applyRepoint(edited(repointInput(), tc.edits...), submissionBook(nil)())
			assertError(t, err, tc.want)
			if !reflect.DeepEqual(w, model.Writes{}) {
				t.Fatalf("a refused call wrote %#v", w)
			}
		})
	}
}

// TestSubmissionScope checks that registering names the unit with the closure
// its event needs, and that repointing names the submission, which brings its
// unit with the unit's events and plan versions, without the closure; each
// also names the cause's record.
func TestSubmissionScope(t *testing.T) {
	cause := ledger.Cause{Kind: ledger.CauseKindDecision, Decision: "decision-12"}
	register := edited(submissionInput(), func(in *ledger.SubmissionInput) { in.By.Cause = cause })
	repoint := edited(repointInput(), func(in *ledger.RepointInput) { in.By.Cause = cause })
	for _, tc := range []struct {
		name      string
		got, want model.Scope
	}{
		{"register", (&registerSubmission{in: register}).Scope(), model.Scope{
			Items: []ids.ItemID{unitU}, Closure: true, Decisions: []ids.DecisionID{"decision-12"},
		}},
		{"repoint", (&repointSubmission{in: repoint}).Scope(), model.Scope{
			Submissions: []ids.SubmissionID{submissionS}, Decisions: []ids.DecisionID{"decision-12"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if !reflect.DeepEqual(tc.got, tc.want) {
				t.Fatalf("Scope = %#v, want %#v", tc.got, tc.want)
			}
		})
	}
}
