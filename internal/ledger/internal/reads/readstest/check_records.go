package readstest

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// RecordQueries is the part of reads.Queries that CheckRecords asserts.
type RecordQueries interface {
	Decisions(ctx context.Context, tx *gorm.DB, f ledger.DecisionFilter) (ledger.DecisionPage, error)
	Pendings(ctx context.Context, tx *gorm.DB, f ledger.PendingFilter) (ledger.PendingPage, error)
	Events(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ledger.EventRecord, error)
	Event(ctx context.Context, tx *gorm.DB, id ids.EventID) (ledger.EventRecord, error)
}

// CheckRecords asserts the answers of Decisions, Pendings, Events and Event over
// Fixture. ctx carries the tenant and q reads a ledger that holds Fixture.
func CheckRecords(t *testing.T, ctx context.Context, q RecordQueries) {
	t.Helper()
	checkDecisions(t, ctx, q)
	checkPendings(t, ctx, q)
	checkEvents(t, ctx, q)
	checkEvent(t, ctx, q)
}

func checkDecisions(t *testing.T, ctx context.Context, q RecordQueries) {
	t.Helper()
	unknown := ids.DecisionID("00000000-0000-7000-8000-09ffffffffff")
	for _, c := range []struct {
		name string
		f    ledger.DecisionFilter
		want []ids.DecisionID
	}{
		{"every decision", ledger.DecisionFilter{}, []ids.DecisionID{DecisionRejects, DecisionUser, DecisionProject, DecisionB}},
		{"project B", ledger.DecisionFilter{Project: ProjectB}, []ids.DecisionID{DecisionB}},
		{"user's", ledger.DecisionFilter{Source: ledger.DecisionSourceUser}, []ids.DecisionID{DecisionUser}},
		{"item", ledger.DecisionFilter{Item: UnitReturned}, []ids.DecisionID{DecisionRejects}},
		{"unknown item", ledger.DecisionFilter{Item: UnknownItem}, []ids.DecisionID{}},
		{"identifiers", ledger.DecisionFilter{IDs: []ids.DecisionID{DecisionB, unknown, DecisionUser}}, []ids.DecisionID{DecisionUser, DecisionB}},
	} {
		c.f.Limit = 1000
		page, err := q.Decisions(ctx, nil, c.f)
		got := []ids.DecisionID{}
		for _, d := range page.Decisions {
			got = append(got, d.ID)
		}
		if err != nil || !slices.Equal(got, c.want) || page.Total != len(c.want) || page.Next != "" {
			t.Errorf("Decisions(%s) = %v total %d next %q, %v, want %v", c.name, got, page.Total, page.Next, err, c.want)
		}
	}

	page, err := q.Decisions(ctx, nil, ledger.DecisionFilter{IDs: []ids.DecisionID{DecisionUser}, Limit: 1})
	if err != nil || len(page.Decisions) != 1 {
		t.Fatalf("Decisions(%s) = %+v, %v", DecisionUser, page, err)
	}
	if d := page.Decisions[0]; len(d.Corrections) != 1 || d.Basis == nil || d.Basis.Pending != PendingAnswered {
		t.Errorf("Decisions(%s) = %+v, want its basis and its correction", DecisionUser, d)
	}
	rejects, err := q.Decisions(ctx, nil, ledger.DecisionFilter{Item: UnitReturned, Limit: 1})
	if err != nil || len(rejects.Decisions) != 1 || !slices.Equal(rejects.Decisions[0].RejectedIssues, []string{IssueRejected}) {
		t.Errorf("Decisions(%s) = %+v, %v, want the rejection of %s", UnitReturned, rejects, err, IssueRejected)
	}

	first, err := q.Decisions(ctx, nil, ledger.DecisionFilter{Limit: 3})
	if err != nil || len(first.Decisions) != 3 || first.Total != 4 || first.Next == "" {
		t.Fatalf("Decisions(limit 3) = %d decisions total %d next %q, %v, want 3, 4 and a cursor",
			len(first.Decisions), first.Total, first.Next, err)
	}
	last, err := q.Decisions(ctx, nil, ledger.DecisionFilter{Limit: 3, Cursor: first.Next})
	if err != nil || len(last.Decisions) != 1 || last.Decisions[0].ID != DecisionB || last.Total != 4 || last.Next != "" {
		t.Errorf("Decisions(second page) = %+v, %v, want %s alone", last, err, DecisionB)
	}
}

func checkPendings(t *testing.T, ctx context.Context, q RecordQueries) {
	t.Helper()
	yes, no := true, false
	for _, c := range []struct {
		name string
		f    ledger.PendingFilter
		want []ids.PendingID
	}{
		{"every pending item", ledger.PendingFilter{}, []ids.PendingID{PendingBlocker, PendingAnswered, PendingWithdrawn, PendingProject}},
		{"answered", ledger.PendingFilter{Answered: &yes}, []ids.PendingID{PendingAnswered}},
		{"not answered", ledger.PendingFilter{Answered: &no}, []ids.PendingID{PendingBlocker, PendingWithdrawn, PendingProject}},
		{"withdrawn", ledger.PendingFilter{Withdrawn: &yes}, []ids.PendingID{PendingWithdrawn}},
		{"live and open", ledger.PendingFilter{Answered: &no, Withdrawn: &no}, []ids.PendingID{PendingBlocker, PendingProject}},
		{"project A", ledger.PendingFilter{Project: ProjectA}, []ids.PendingID{PendingBlocker, PendingAnswered, PendingProject}},
		{"item", ledger.PendingFilter{Item: UnitBlocked}, []ids.PendingID{PendingBlocker, PendingAnswered}},
		{"identifiers", ledger.PendingFilter{IDs: []ids.PendingID{PendingProject, "00000000-0000-7000-8000-0affffffffff"}}, []ids.PendingID{PendingProject}},
	} {
		c.f.Limit = 1000
		page, err := q.Pendings(ctx, nil, c.f)
		got := []ids.PendingID{}
		for _, p := range page.Pendings {
			got = append(got, p.ID)
		}
		if err != nil || !slices.Equal(got, c.want) || page.Total != len(c.want) || page.Next != "" {
			t.Errorf("Pendings(%s) = %v total %d next %q, %v, want %v", c.name, got, page.Total, page.Next, err, c.want)
		}
	}

	page, err := q.Pendings(ctx, nil, ledger.PendingFilter{IDs: []ids.PendingID{PendingAnswered, PendingWithdrawn, PendingProject}, Limit: 5})
	if err != nil || len(page.Pendings) != 3 {
		t.Fatalf("Pendings(by identifier) = %+v, %v", page, err)
	}
	if page.Pendings[0].Answer == nil || page.Pendings[1].Withdrawn == nil || len(page.Pendings[2].Notes) != 1 {
		t.Errorf("Pendings(by identifier) lost the answer, the withdrawal or the note: %+v", page.Pendings)
	}

	first, err := q.Pendings(ctx, nil, ledger.PendingFilter{Limit: 3})
	if err != nil || len(first.Pendings) != 3 || first.Total != 4 || first.Next == "" {
		t.Fatalf("Pendings(limit 3) = %d items total %d next %q, %v, want 3, 4 and a cursor",
			len(first.Pendings), first.Total, first.Next, err)
	}
	last, err := q.Pendings(ctx, nil, ledger.PendingFilter{Limit: 3, Cursor: first.Next})
	if err != nil || len(last.Pendings) != 1 || last.Pendings[0].ID != PendingProject || last.Next != "" {
		t.Errorf("Pendings(second page) = %+v, %v, want %s alone", last, err, PendingProject)
	}
}

func checkEvents(t *testing.T, ctx context.Context, q RecordQueries) {
	t.Helper()
	got, err := q.Events(ctx, nil, []ids.ItemID{UnitLanded, UnitReturned, UnitLanded})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	fixture := Fixture()
	want := slices.Concat(fixture.Events[UnitLanded], fixture.Events[UnitReturned], fixture.Events[UnitLanded])
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Events returned %d events, want those of %s, %s and %s again, in Seq order, none altered",
			len(got), UnitLanded, UnitReturned, UnitLanded)
	}
	var deleted, corrected int
	for _, e := range got {
		if e.Deleted != nil {
			deleted++
		}
		if len(e.Corrections) > 0 {
			corrected++
		}
	}
	if deleted != 2 || corrected != 1 {
		t.Errorf("Events has %d deleted and %d corrected events, want 2 (the group of %s twice) and 1", deleted, corrected, UnitLanded)
	}

	caused, err := q.Events(ctx, nil, []ids.ItemID{UnitStartableB})
	if err != nil {
		t.Fatalf("Events(%s): %v", UnitStartableB, err)
	}
	if !slices.ContainsFunc(caused, func(e ledger.EventRecord) bool { return e.CauseDeleted }) {
		t.Errorf("Events(%s) has no event whose cause was deleted", UnitStartableB)
	}
	if none, err := q.Events(ctx, nil, nil); err != nil || len(none) != 0 {
		t.Errorf("Events(nil) = %v, %v, want none", none, err)
	}
	if _, err := q.Events(ctx, nil, []ids.ItemID{UnitLanded, UnknownItem}); !isNotFound(err, UnknownItem) {
		t.Errorf("Events(unknown) error = %v, want *NotFoundError for %s", err, UnknownItem)
	}
}

func checkEvent(t *testing.T, ctx context.Context, q RecordQueries) {
	t.Helper()
	fixture := Fixture()
	var deleted ids.EventID
	for item := range fixture.Events {
		all, err := q.Events(ctx, nil, []ids.ItemID{item})
		if err != nil {
			t.Fatalf("Events(%s): %v", item, err)
		}
		for _, want := range all {
			got, err := q.Event(ctx, nil, want.ID)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("Event(%s) = %+v, %v, want the event as Events gives it: %+v", want.ID, got, err, want)
			}
			if want.Deleted != nil {
				deleted = want.ID
			}
		}
	}
	if deleted == "" {
		t.Error("Fixture has no deleted event to read by identifier")
	}
	const unknown ids.EventID = "00000000-0000-7000-8000-05ffffffffff"
	got, err := q.Event(ctx, nil, unknown)
	var nf *ledger.NotFoundError
	if !errors.As(err, &nf) || nf.Kind != ledger.RecordKindEvent || nf.ID != string(unknown) || !reflect.DeepEqual(got, ledger.EventRecord{}) {
		t.Errorf("Event(unknown) = %+v, %v, want *NotFoundError of kind event for %s", got, err, unknown)
	}
}
