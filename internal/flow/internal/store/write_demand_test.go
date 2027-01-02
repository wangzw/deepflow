package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// sameRecord reports whether a and b are equal, comparing times with Equal.
func sameRecord[Rec any](a, b Rec) bool { return equalValues(reflect.ValueOf(a), reflect.ValueOf(b)) }

// inTx runs fn in a Transact of s of its own and returns what fn returned.
func inTx[T any](ctx context.Context, s *Store, fn func(ctx context.Context, tx *gorm.DB) (T, error)) (T, error) {
	var out T
	err := s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		out, err = fn(ctx, tx)
		return err
	})
	return out, err
}

// addIn runs add with rec in a Transact of s of its own.
func addIn[Rec any](ctx context.Context, s *Store, add func(context.Context, *gorm.DB, Rec) (Rec, bool, error),
	rec Rec,
) (Rec, bool, error) {
	var added bool
	out, err := inTx(ctx, s, func(ctx context.Context, tx *gorm.DB) (Rec, error) {
		r, ok, err := add(ctx, tx, rec)
		added = ok
		return r, err
	})
	return out, added, err
}

// putIn runs put with rec in a Transact of s of its own.
func putIn[Rec any](ctx context.Context, s *Store, put func(context.Context, *gorm.DB, Rec) error, rec Rec) error {
	return s.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error { return put(ctx, tx, rec) })
}

func numbers[Rec any](recs []Rec, no func(Rec) int64) []int64 {
	out := make([]int64, len(recs))
	for i, r := range recs {
		out[i] = no(r)
	}
	return out
}

// TestRequirementInsertOrGetByControl checks that a requirement added again
// under a control already used comes back as first added, with false and
// without a change, and that another tenant may use the same control.
func TestRequirementInsertOrGetByControl(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	req := Requirement{ID: "req-b", Project: projectA, Words: "build it", Statement: "statement", Control: "control-a", SubmittedAt: at(1)}
	got, added, err := addIn(tn.first, s, s.AddRequirement, req)
	if err != nil || !added || !sameRecord(got, req) {
		t.Fatalf("AddRequirement: %+v, %t, %v; want the record and true", got, added, err)
	}
	again := Requirement{ID: "req-a", Project: projectB, Words: "other words", Control: "control-a", SubmittedAt: at(2)}
	got, added, err = addIn(tn.first, s, s.AddRequirement, again)
	if err != nil || added || !sameRecord(got, req) {
		t.Errorf("AddRequirement under the same control: %+v, %t, %v; want the first record and false", got, added, err)
	}
	checkSeq(t, "after the repeated control", s, 1)
	if reqs, err := s.Requirements(tn.first, nil, RequirementFilter{}); err != nil || len(reqs) != 1 {
		t.Errorf("Requirements: %d records, %v; want 1", len(reqs), err)
	}
	if _, added, err := addIn(tn.second, s, s.AddRequirement, again); err != nil || !added {
		t.Errorf("AddRequirement in another tenant: %t, %v; want true", added, err)
	}
}

// TestRequirementWithdrawOnce checks that the first withdrawal of a
// requirement is kept, a later one changes nothing, and an unknown requirement
// is ErrNotFound.
func TestRequirementWithdrawOnce(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	req := Requirement{ID: "req-a", Project: projectA, Words: "build it", Control: "control-a", SubmittedAt: at(1)}
	if _, _, err := addIn(tn.first, s, s.AddRequirement, req); err != nil {
		t.Fatalf("AddRequirement: %v", err)
	}
	withdraw := func(id ids.RequirementID, when time.Time, control ids.IdempotencyKey) (Requirement, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Requirement, error) {
			return s.WithdrawRequirement(ctx, tx, id, when, control)
		})
	}
	want := req
	want.WithdrawnAt, want.WithdrawControl = ptr(at(5)), "withdraw-a"
	if got, err := withdraw("req-a", at(5), "withdraw-a"); err != nil || !sameRecord(got, want) {
		t.Errorf("WithdrawRequirement: %+v, %v; want %+v", got, err, want)
	}
	if got, err := withdraw("req-a", at(6), "withdraw-b"); err != nil || !sameRecord(got, want) {
		t.Errorf("WithdrawRequirement again: %+v, %v; want the first withdrawal", got, err)
	}
	checkSeq(t, "after the second withdrawal", s, 2)
	if reqs, err := s.Requirements(tn.first, nil, RequirementFilter{}); err != nil || len(reqs) != 1 || !sameRecord(reqs[0], want) {
		t.Errorf("Requirements: %+v, %v; want the first withdrawal", reqs, err)
	}
	if _, err := withdraw("req-x", at(7), "withdraw-c"); !errors.Is(err, ErrNotFound) {
		t.Errorf("WithdrawRequirement of an unknown requirement: %v, want ErrNotFound", err)
	}
}

// TestGrantNumbersAndRevoke checks that grants are numbered 1, 2, 3 in each
// project, that a control already used returns its grant, that a grant needs
// an ID, that revocation finds a grant by project and ID and keeps only the
// first, and that an unknown or empty ID, or another project's grant, is
// ErrNotFound and leaves that grant as it was.
func TestGrantNumbersAndRevoke(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	grant := func(project ids.ProjectID, id string, control ids.IdempotencyKey) Grant {
		return Grant{ID: id, Project: project, Words: "may publish", Source: "user", Credentials: []string{"npm"}, Control: control, GrantedAt: at(1)}
	}
	for _, c := range []struct {
		project ids.ProjectID
		id      string
		control ids.IdempotencyKey
		no      int64
	}{{projectB, "grant-d", "grant-c", 1}, {projectA, "grant-c", "grant-b", 1}, {projectB, "grant-b", "", 2}, {projectB, "grant-a", "", 3}} {
		got, added, err := addIn(tn.first, s, s.AddGrant, grant(c.project, c.id, c.control))
		if err != nil || !added || got.No != c.no || got.ID != c.id {
			t.Fatalf("AddGrant %s in %s: %+v, %t, %v; want number %d and true", c.id, c.project, got, added, err, c.no)
		}
	}
	if got, added, err := addIn(tn.first, s, s.AddGrant, grant(projectA, "grant-x", "grant-c")); err != nil || added ||
		got.ID != "grant-d" || got.No != 1 || !slices.Equal(got.Credentials, []string{"npm"}) {
		t.Errorf("AddGrant under a used control: %+v, %t, %v; want grant-d and false", got, added, err)
	}
	if _, _, err := addIn(tn.first, s, s.AddGrant, grant(projectA, "", "grant-e")); !errors.Is(err, ErrInvalid) {
		t.Errorf("AddGrant without an ID: %v, want ErrInvalid", err)
	}
	seed(t, tn.db.WithContext(tn.first), &grantRow{Grant: Grant{Project: projectB, No: 4, GrantedAt: at(1)}})
	revoke := func(project ids.ProjectID, id string, when time.Time, control ids.IdempotencyKey) (Grant, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Grant, error) {
			return s.RevokeGrant(ctx, tx, project, id, when, control)
		})
	}
	if got, err := revoke(projectB, "grant-b", at(5), "revoke-a"); err != nil || got.No != 2 || got.RevokedAt == nil ||
		!got.RevokedAt.Equal(at(5)) || got.RevokeControl != "revoke-a" {
		t.Errorf("RevokeGrant: %+v, %v; want grant 2 revoked at minute 5 by revoke-a", got, err)
	}
	if got, err := revoke(projectB, "grant-b", at(6), "revoke-b"); err != nil || got.RevokedAt == nil || !got.RevokedAt.Equal(at(5)) || got.RevokeControl != "revoke-a" {
		t.Errorf("RevokeGrant again: %+v, %v; want the first revocation", got, err)
	}
	for _, id := range []string{"grant-x", ""} {
		if _, err := revoke(projectB, id, at(7), "revoke-c"); !errors.Is(err, ErrNotFound) {
			t.Errorf("RevokeGrant of %q: %v, want ErrNotFound", id, err)
		}
	}
	if _, err := revoke(projectA, "grant-d", at(7), "revoke-d"); !errors.Is(err, ErrNotFound) {
		t.Errorf("RevokeGrant of %s's grant in %s: %v, want ErrNotFound", projectB, projectA, err)
	}
	// Grant 1 of projectB, grant-d, is still valid after the refused
	// revocation.
	grants, err := s.Grants(tn.first, nil, GrantFilter{Projects: []ids.ProjectID{projectB}, ValidAt: ptr(at(8))})
	if nos := numbers(grants, func(g Grant) int64 { return g.No }); err != nil || !slices.Equal(nos, []int64{1, 3, 4}) {
		t.Errorf("valid grants of %s: %v, %v; want [1 3 4]", projectB, nos, err)
	}
}

// TestDirectiveNumbersNotReused checks that directives are numbered in each
// project, that a deleted directive keeps its row and its number, that a
// directive needs an ID, that deletion finds a directive by project and ID
// and keeps only the first, that an unknown or empty ID, or another project's
// directive, is ErrNotFound and leaves that directive as it was, and that a
// control already used returns its directive.
func TestDirectiveNumbersNotReused(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	directive := func(project ids.ProjectID, control ids.IdempotencyKey) Directive {
		return Directive{ID: "id-" + string(control), Project: project, Words: "keep commits small", Control: control, AddedAt: at(1)}
	}
	for i, control := range []ids.IdempotencyKey{"directive-c", "directive-b", "directive-a"} {
		if got, added, err := addIn(tn.first, s, s.AddDirective, directive(projectA, control)); err != nil || !added || got.No != int64(i+1) {
			t.Fatalf("AddDirective %s: number %d, %t, %v; want %d", control, got.No, added, err, i+1)
		}
	}
	if got, _, err := addIn(tn.first, s, s.AddDirective, directive(projectB, "")); err != nil || got.No != 1 {
		t.Fatalf("AddDirective in %s: number %d, %v; want 1", projectB, got.No, err)
	}
	if _, _, err := addIn(tn.first, s, s.AddDirective, Directive{Project: projectA, Words: "no id"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("AddDirective without an ID: %v, want ErrInvalid", err)
	}
	seed(t, tn.db.WithContext(tn.first), &directiveRow{Directive: Directive{Project: projectB, No: 2, AddedAt: at(1)}})
	remove := func(project ids.ProjectID, id string, when time.Time, control ids.IdempotencyKey) (Directive, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Directive, error) {
			return s.DeleteDirective(ctx, tx, project, id, when, control)
		})
	}
	if got, err := remove(projectA, "id-directive-a", at(5), "delete-a"); err != nil || got.No != 3 || got.DeletedAt == nil ||
		!got.DeletedAt.Equal(at(5)) || got.DeleteControl != "delete-a" {
		t.Errorf("DeleteDirective: %+v, %v; want directive 3 deleted at minute 5 by delete-a", got, err)
	}
	if got, err := remove(projectA, "id-directive-a", at(6), "delete-b"); err != nil || got.DeletedAt == nil || !got.DeletedAt.Equal(at(5)) || got.DeleteControl != "delete-a" {
		t.Errorf("DeleteDirective again: %+v, %v; want the first deletion", got, err)
	}
	for _, id := range []string{"id-directive-x", ""} {
		if _, err := remove(projectA, id, at(7), "delete-c"); !errors.Is(err, ErrNotFound) {
			t.Errorf("DeleteDirective of %q: %v, want ErrNotFound", id, err)
		}
	}
	if _, err := remove(projectB, "id-directive-b", at(7), "delete-d"); !errors.Is(err, ErrNotFound) {
		t.Errorf("DeleteDirective of %s's directive in %s: %v, want ErrNotFound", projectA, projectB, err)
	}
	if got, added, err := addIn(tn.first, s, s.AddDirective, directive(projectA, "directive-d")); err != nil || !added || got.No != 4 {
		t.Errorf("AddDirective after deleting the last: number %d, %t, %v; want 4", got.No, added, err)
	}
	if got, added, err := addIn(tn.first, s, s.AddDirective, directive(projectB, "directive-b")); err != nil || added || got.Project != projectA || got.No != 2 {
		t.Errorf("AddDirective under a used control: %+v, %t, %v; want directive 2 of %s and false", got, added, err, projectA)
	}
	// Directive 2 of projectA, id-directive-b, is still listed after the
	// refused deletion.
	list, err := s.Directives(tn.first, nil, DirectiveFilter{Projects: []ids.ProjectID{projectA, projectB}})
	if nos := numbers(list, func(d Directive) int64 { return d.No }); err != nil || !slices.Equal(nos, []int64{1, 2, 4, 1, 2}) {
		t.Errorf("directives of %s and %s: %v, %v; want [1 2 4 1 2]", projectA, projectB, nos, err)
	}
}

// TestReportAndPolicyPut checks that PutReport and PutPolicy insert a record
// and then replace it.
func TestReportAndPolicyPut(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	report := Report{
		ID: "rep-a", Project: projectA, FromProject: projectB, FromTask: "task-a", Content: "the build fails",
		KnownItems: json.RawMessage(`["unit-a"]`), Progress: "received", ReceivedAt: at(1), UpdatedAt: at(1),
	}
	changed := report
	changed.Progress, changed.Conclusion, changed.Completions, changed.KnownItems, changed.UpdatedAt =
		"concluded", json.RawMessage(`{"accepted":true}`), 1, nil, at(4)
	for _, r := range []Report{report, changed} {
		if err := putIn(tn.first, s, s.PutReport, r); err != nil {
			t.Fatalf("PutReport %s: %v", r.Progress, err)
		}
	}
	if got, err := s.Reports(tn.first, nil, ReportFilter{}); err != nil || len(got) != 1 || !sameRecord(got[0], changed) {
		t.Errorf("Reports: %+v, %v; want the replaced report", got, err)
	}
	policy := Policy{Project: projectA, Document: json.RawMessage(`{"loops":3}`), Control: "policy-a", UpdatedAt: at(1)}
	replaced := Policy{Project: projectA, Document: json.RawMessage(`{"loops":5}`), Control: "policy-b", UpdatedAt: at(2)}
	for _, p := range []Policy{policy, replaced} {
		if err := putIn(tn.first, s, s.PutPolicy, p); err != nil {
			t.Fatalf("PutPolicy %s: %v", p.Control, err)
		}
	}
	if got, err := s.Policies(tn.first, nil, nil); err != nil || len(got) != 1 || !sameRecord(got[0], replaced) {
		t.Errorf("Policies: %+v, %v; want the replaced policy", got, err)
	}
	checkSeq(t, "after four puts", s, 4)
}

// TestReportBasisList checks that PutReport stores every decision a report
// rests on, and that a report resting on none reads back none.
func TestReportBasisList(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	var want []Report
	for i, c := range []struct {
		id    ids.ReportID
		basis []ids.DecisionID
	}{{"rep-d", []ids.DecisionID{"dec-b", "dec-a"}}, {"rep-c", []ids.DecisionID{"dec-c"}}, {"rep-b", []ids.DecisionID{}}, {"rep-a", nil}} {
		r := Report{
			ID: c.id, Project: projectA, FromProject: projectB, Basis: c.basis, Progress: "received",
			ReceivedAt: at(i), UpdatedAt: at(i),
		}
		if err := putIn(tn.first, s, s.PutReport, r); err != nil {
			t.Fatalf("PutReport %s: %v", r.ID, err)
		}
		want = append(want, nilLists(r))
	}
	if got, err := s.Reports(tn.first, nil, ReportFilter{}); err != nil || !sameRecord(got, want) {
		t.Errorf("Reports: %+v, %v; want %+v", got, err, want)
	}
}

// TestPausePeriods checks that a project has at most one open pause, that
// ending needs an open pause, and that the periods accumulate.
func TestPausePeriods(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	pause := func(project ids.ProjectID, start bool, when time.Time, control ids.IdempotencyKey) (Pause, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (Pause, error) {
			if start {
				return s.StartPause(ctx, tx, project, when, control)
			}
			return s.EndPause(ctx, tx, project, when, control)
		})
	}
	if got, err := pause(projectA, true, at(1), "pause-a"); err != nil || got.No != 1 || !got.StartedAt.Equal(at(1)) || got.EndedAt != nil {
		t.Fatalf("StartPause: %+v, %v; want pause 1 from minute 1", got, err)
	}
	if _, err := pause(projectA, true, at(2), "pause-b"); !errors.Is(err, ErrConflict) {
		t.Errorf("StartPause while paused: %v, want ErrConflict", err)
	}
	if got, err := pause(projectB, true, at(2), "pause-c"); err != nil || got.No != 1 {
		t.Errorf("StartPause of another project: %+v, %v; want pause 1", got, err)
	}
	want := Pause{Project: projectA, No: 1, StartedAt: at(1), EndedAt: ptr(at(3)), PauseControl: "pause-a", ResumeControl: "resume-a"}
	if got, err := pause(projectA, false, at(3), "resume-a"); err != nil || !sameRecord(got, want) {
		t.Errorf("EndPause: %+v, %v; want %+v", got, err, want)
	}
	if _, err := pause(projectA, false, at(4), "resume-b"); !errors.Is(err, ErrNotFound) {
		t.Errorf("EndPause without an open pause: %v, want ErrNotFound", err)
	}
	if got, err := pause(projectA, true, at(5), "pause-d"); err != nil || got.No != 2 {
		t.Errorf("StartPause after the end: %+v, %v; want pause 2", got, err)
	}
	got, err := s.Pauses(tn.first, nil, PeriodFilter{Projects: []ids.ProjectID{projectA}})
	if err != nil || len(got) != 2 || !sameRecord(got[0], want) || got[1].EndedAt != nil {
		t.Errorf("Pauses: %+v, %v; want the ended pause 1 and the open pause 2", got, err)
	}
}

// TestDispatchStopPerReason checks that a project has at most one open
// dispatch stop per reason, that stops of two reasons can be open at once,
// and that PutDispatchStop sets the next try, the reset time and the end.
func TestDispatchStopPerReason(t *testing.T) {
	tn := openTenants(t)
	s := newSeqStore(t, tn.db)
	start := func(reason string, when time.Time) (DispatchStop, error) {
		return inTx(tn.first, s, func(ctx context.Context, tx *gorm.DB) (DispatchStop, error) {
			return s.StartDispatchStop(ctx, tx, DispatchStop{Project: projectA, Reason: reason, StartedAt: when, Detail: reason})
		})
	}
	if got, err := start("budget", at(1)); err != nil || got.No != 1 {
		t.Fatalf("StartDispatchStop: %+v, %v; want stop 1", got, err)
	}
	if _, err := start("budget", at(2)); !errors.Is(err, ErrConflict) {
		t.Errorf("StartDispatchStop for an open reason: %v, want ErrConflict", err)
	}
	if got, err := start("rate-limit", at(2)); err != nil || got.No != 2 {
		t.Errorf("StartDispatchStop for another reason: %+v, %v; want stop 2", got, err)
	}
	retry := DispatchStop{Project: projectA, No: 1, Reason: "budget", StartedAt: at(1), NextTryAt: ptr(at(10)), ResetAt: ptr(at(9)), Detail: "budget"}
	ended := retry
	ended.EndedAt = ptr(at(11))
	for _, d := range []DispatchStop{retry, ended} {
		if err := putIn(tn.first, s, s.PutDispatchStop, d); err != nil {
			t.Fatalf("PutDispatchStop: %v", err)
		}
	}
	if err := putIn(tn.first, s, s.PutDispatchStop, DispatchStop{Project: projectA, No: 9, Reason: "budget"}); !errors.Is(err, ErrNotFound) {
		t.Errorf("PutDispatchStop of an unknown stop: %v, want ErrNotFound", err)
	}
	if got, err := start("budget", at(12)); err != nil || got.No != 3 {
		t.Errorf("StartDispatchStop after the end: %+v, %v; want stop 3", got, err)
	}
	got, err := s.DispatchStops(tn.first, nil, PeriodFilter{Projects: []ids.ProjectID{projectA}})
	if err != nil || len(got) != 3 || !sameRecord(got[0], ended) {
		t.Errorf("DispatchStops: %+v, %v; want stop 1 as put", got, err)
	}
}
