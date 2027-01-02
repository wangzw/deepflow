package store

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Projects whose text order is the reverse of the order the tests insert them
// in.
const (
	projectA ids.ProjectID = "project-a"
	projectB ids.ProjectID = "project-b"
)

func newStore(t *testing.T, handle *gorm.DB) *Store {
	t.Helper()
	s, err := New(Config{DB: handle, Seq: &counterSeq{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

// seed inserts each row, a pointer to a row or to a slice of rows, through h.
func seed(t *testing.T, h *gorm.DB, rows ...any) {
	t.Helper()
	for _, row := range rows {
		if err := h.Create(row).Error; err != nil {
			t.Fatalf("seed %T: %v", row, err)
		}
	}
}

// filterCase is one filter of a read and the keys of the records the read must
// return for it, in order.
type filterCase[F any] struct {
	name   string
	filter F
	want   []string
}

// checkFilters reads each case's filter in ctx, without a transaction, and
// compares the keys of the records returned with the case's.
func checkFilters[F, Rec any](t *testing.T, ctx context.Context, read func(context.Context, *gorm.DB, F) ([]Rec, error),
	keyOf func(Rec) string, cases []filterCase[F],
) {
	t.Helper()
	for _, c := range cases {
		recs, err := read(ctx, nil, c.filter)
		if err != nil {
			t.Errorf("%s: %v", c.name, err)
			continue
		}
		got := make([]string, len(recs))
		for i, r := range recs {
			got[i] = keyOf(r)
		}
		if !slices.Equal(got, c.want) {
			t.Errorf("%s: got %q, want %q", c.name, got, c.want)
		}
	}
}

func projectNo(project ids.ProjectID, no int64) string { return fmt.Sprintf("%s/%d", project, no) }

// TestDemandReads checks the filters and orders of the reads of requirements,
// grants, directives, reports and policies.
func TestDemandReads(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	seed(t, tn.db.WithContext(ctx),
		&requirementRow{Requirement: Requirement{ID: "req-c", Project: projectB, Control: "control-1", SubmittedAt: at(1)}},
		&requirementRow{Requirement: Requirement{ID: "req-b", Project: projectA, Control: "control-2", SubmittedAt: at(3)}},
		&requirementRow{Requirement: Requirement{ID: "req-a", Control: "control-3", SubmittedAt: at(2)}},
		&grantRow{Grant: Grant{ID: "grant-a", Project: projectB, No: 2}},
		&grantRow{Grant: Grant{ID: "grant-b", Project: projectB, No: 1}},
		&grantRow{Grant: Grant{ID: "grant-c", Project: projectA, No: 1}},
		&directiveRow{Directive: Directive{ID: "directive-a", Project: projectB, No: 2}},
		&directiveRow{Directive: Directive{ID: "directive-b", Project: projectB, No: 1, DeletedAt: ptr(at(5))}},
		&directiveRow{Directive: Directive{ID: "directive-c", Project: projectA, No: 1}},
		&reportRow{Report: Report{ID: "rep-c", Project: projectA, FromProject: projectB, ReceivedAt: at(1)}},
		&reportRow{Report: Report{ID: "rep-b", Project: projectB, FromProject: projectA, ReceivedAt: at(3)}},
		&reportRow{Report: Report{ID: "rep-a", Project: projectA, FromProject: "project-c", ReceivedAt: at(2)}},
		&policyRow{Policy: Policy{Project: projectB}},
		&policyRow{Policy: Policy{Project: projectA}},
		&policyRow{Policy: Policy{}},
	)

	checkFilters(t, ctx, s.Requirements, func(r Requirement) string { return string(r.ID) }, []filterCase[RequirementFilter]{
		{"every requirement", RequirementFilter{}, []string{"req-c", "req-a", "req-b"}},
		{"one project", RequirementFilter{Projects: []ids.ProjectID{projectA}}, []string{"req-b"}},
		{"service level", RequirementFilter{Projects: []ids.ProjectID{""}}, []string{"req-a"}},
		{"two projects", RequirementFilter{Projects: []ids.ProjectID{projectA, projectB}}, []string{"req-c", "req-b"}},
		{"ids", RequirementFilter{IDs: []ids.RequirementID{"req-b", "req-a"}}, []string{"req-a", "req-b"}},
		{"project and id", RequirementFilter{Projects: []ids.ProjectID{projectB}, IDs: []ids.RequirementID{"req-b"}}, nil},
		{"empty project list", RequirementFilter{Projects: []ids.ProjectID{}}, nil},
	})
	checkFilters(t, ctx, s.Grants, func(g Grant) string { return projectNo(g.Project, g.No) }, []filterCase[GrantFilter]{
		{"every grant", GrantFilter{}, []string{"project-a/1", "project-b/1", "project-b/2"}},
		{"ids", GrantFilter{IDs: []string{"grant-a", "grant-c"}}, []string{"project-a/1", "project-b/2"}},
		{"project and id", GrantFilter{Projects: []ids.ProjectID{projectB}, IDs: []string{"grant-c"}}, nil},
		{"empty id list", GrantFilter{IDs: []string{}}, nil},
	})
	checkFilters(t, ctx, s.Directives, func(d Directive) string { return projectNo(d.Project, d.No) }, []filterCase[DirectiveFilter]{
		{"directives not deleted", DirectiveFilter{}, []string{"project-a/1", "project-b/2"}},
		{"deleted included", DirectiveFilter{IncludeDeleted: true}, []string{"project-a/1", "project-b/1", "project-b/2"}},
		{"one project", DirectiveFilter{Projects: []ids.ProjectID{projectB}, IncludeDeleted: true}, []string{"project-b/1", "project-b/2"}},
		{"service level", DirectiveFilter{Projects: []ids.ProjectID{""}}, nil},
		{"ids", DirectiveFilter{IDs: []string{"directive-b", "directive-c"}, IncludeDeleted: true}, []string{"project-a/1", "project-b/1"}},
		{"empty id list", DirectiveFilter{IDs: []string{}}, nil},
	})
	checkFilters(t, ctx, s.Reports, func(r Report) string { return string(r.ID) }, []filterCase[ReportFilter]{
		{"every report", ReportFilter{}, []string{"rep-c", "rep-a", "rep-b"}},
		{"receiving project", ReportFilter{Projects: []ids.ProjectID{projectA}}, []string{"rep-c", "rep-a"}},
		{"sending project", ReportFilter{FromProjects: []ids.ProjectID{projectA}}, []string{"rep-b"}},
		{"ids", ReportFilter{IDs: []ids.ReportID{"rep-b", "rep-c"}}, []string{"rep-c", "rep-b"}},
		{"receiving and sending", ReportFilter{Projects: []ids.ProjectID{projectA}, FromProjects: []ids.ProjectID{projectB}}, []string{"rep-c"}},
	})
	checkFilters(t, ctx, s.Policies, func(p Policy) string { return string(p.Project) }, []filterCase[[]ids.ProjectID]{
		{"every project", nil, []string{"", "project-a", "project-b"}},
		{"one project", []ids.ProjectID{projectA}, []string{"project-a"}},
		{"service level", []ids.ProjectID{""}, []string{""}},
		{"empty project list", []ids.ProjectID{}, nil},
	})
}

// TestGrantValidity checks that the grants valid at a time leave out those
// revoked or expired by then, whatever the zone the times are given in, and
// keep those without expiry.
func TestGrantValidity(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	zone := time.FixedZone("UTC+8", 8*60*60)
	seed(t, tn.db.WithContext(ctx),
		&grantRow{Grant: Grant{Project: projectA, No: 3}},
		&grantRow{Grant: Grant{Project: projectA, No: 1, ExpiresAt: ptr(at(10).In(zone))}},
		&grantRow{Grant: Grant{Project: projectA, No: 2, RevokedAt: ptr(at(4).In(zone))}},
		&grantRow{Grant: Grant{Project: projectB, No: 1}},
	)
	valid := func(tm time.Time) GrantFilter { return GrantFilter{ValidAt: &tm} }
	checkFilters(t, ctx, s.Grants, func(g Grant) string { return projectNo(g.Project, g.No) }, []filterCase[GrantFilter]{
		{"every grant", GrantFilter{}, []string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"before the revocation", valid(at(3)), []string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"at the revocation", valid(at(4)), []string{"project-a/1", "project-a/3", "project-b/1"}},
		{"between", valid(at(5)), []string{"project-a/1", "project-a/3", "project-b/1"}},
		{"between, in another zone", valid(at(5).In(zone)), []string{"project-a/1", "project-a/3", "project-b/1"}},
		{"at the expiry", valid(at(10)), []string{"project-a/3", "project-b/1"}},
		{"one project", GrantFilter{Projects: []ids.ProjectID{projectA}, ValidAt: ptr(at(20))}, []string{"project-a/3"}},
	})
}

// TestPeriodReads checks the pauses and dispatch stops that are open, that
// ended after a time, and of some projects.
func TestPeriodReads(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	seed(t, tn.db.WithContext(ctx),
		&pauseRow{Pause: Pause{Project: projectA, No: 3, StartedAt: at(10)}},
		&pauseRow{Pause: Pause{Project: projectA, No: 1, StartedAt: at(1), EndedAt: ptr(at(3))}},
		&pauseRow{Pause: Pause{Project: projectA, No: 2, StartedAt: at(5), EndedAt: ptr(at(8))}},
		&pauseRow{Pause: Pause{Project: projectB, No: 1, StartedAt: at(2)}},
		&dispatchStopRow{DispatchStop: DispatchStop{Project: projectA, No: 3, Reason: "rate-limit", StartedAt: at(6)}},
		&dispatchStopRow{DispatchStop: DispatchStop{Project: projectA, No: 1, Reason: "rate-limit", StartedAt: at(1), EndedAt: ptr(at(4))}},
		&dispatchStopRow{DispatchStop: DispatchStop{Project: projectA, No: 2, Reason: "budget", StartedAt: at(2)}},
		&dispatchStopRow{DispatchStop: DispatchStop{Project: projectB, No: 1, Reason: "budget", StartedAt: at(1), EndedAt: ptr(at(1))}},
	)
	checkFilters(t, ctx, s.Pauses, func(p Pause) string { return projectNo(p.Project, p.No) }, []filterCase[PeriodFilter]{
		{"every pause", PeriodFilter{}, []string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"open", PeriodFilter{OpenOnly: true}, []string{"project-a/3", "project-b/1"}},
		{"ended after a time", PeriodFilter{EndedAfter: ptr(at(3))}, []string{"project-a/2", "project-a/3", "project-b/1"}},
		{
			"ended after a time with open only",
			PeriodFilter{OpenOnly: true, EndedAfter: ptr(at(2))},
			[]string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"},
		},
		{"one project", PeriodFilter{Projects: []ids.ProjectID{projectA}, OpenOnly: true}, []string{"project-a/3"}},
		{"service level", PeriodFilter{Projects: []ids.ProjectID{""}}, nil},
	})
	checkFilters(t, ctx, s.DispatchStops, func(d DispatchStop) string { return projectNo(d.Project, d.No) }, []filterCase[PeriodFilter]{
		{"every stop", PeriodFilter{}, []string{"project-a/1", "project-a/2", "project-a/3", "project-b/1"}},
		{"open", PeriodFilter{OpenOnly: true}, []string{"project-a/2", "project-a/3"}},
		{"ended after a time", PeriodFilter{EndedAfter: ptr(at(1))}, []string{"project-a/1", "project-a/2", "project-a/3"}},
		{"one project", PeriodFilter{Projects: []ids.ProjectID{projectB}}, []string{"project-b/1"}},
	})
}

// storeRead is one read of the store, reduced to the number of records it
// found.
type storeRead struct {
	name string
	read func(ctx context.Context, tx *gorm.DB) (int, error)
}

func count[Rec any](recs []Rec, err error) (int, error) { return len(recs), err }

func found(err error) (int, error) {
	switch {
	case errors.Is(err, ErrNotFound):
		return 0, nil
	case err != nil:
		return 0, err
	}
	return 1, nil
}

// everyRead lists every read of s. The reads of one record look for input 1 of
// project, control result "r" and action "a", as sampleRows writes them; the
// reads of positions count the largest position.
func everyRead(s *Store, project ids.ProjectID) []storeRead {
	type c = context.Context
	return []storeRead{
		{"Requirements", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Requirements(ctx, tx, RequirementFilter{})) }},
		{"Grants", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Grants(ctx, tx, GrantFilter{})) }},
		{"Directives", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Directives(ctx, tx, DirectiveFilter{})) }},
		{"Reports", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Reports(ctx, tx, ReportFilter{})) }},
		{"Policies", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Policies(ctx, tx, nil)) }},
		{"Pauses", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Pauses(ctx, tx, PeriodFilter{})) }},
		{"DispatchStops", func(ctx c, tx *gorm.DB) (int, error) { return count(s.DispatchStops(ctx, tx, PeriodFilter{})) }},
		{"Positions", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Positions(ctx, tx, nil)) }},
		{"Inputs", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Inputs(ctx, tx, project, 0, 10)) }},
		{"Input", func(ctx c, tx *gorm.DB) (int, error) { _, err := s.Input(ctx, tx, project, 1); return found(err) }},
		{"Stalls", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Stalls(ctx, tx, StallFilter{})) }},
		{"ControlResult", func(ctx c, tx *gorm.DB) (int, error) { _, err := s.ControlResult(ctx, tx, "r"); return found(err) }},
		{"ControlResultsAfter", func(ctx c, tx *gorm.DB) (int, error) {
			recs, _, err := s.ControlResultsAfter(ctx, tx, 0, 10)
			return len(recs), err
		}},
		{"ControlResults", func(ctx c, tx *gorm.DB) (int, error) { return count(s.ControlResults(ctx, tx, ControlResultFilter{})) }},
		{"ControlPosition", func(ctx c, tx *gorm.DB) (int, error) { p, err := s.ControlPosition(ctx, tx); return int(p), err }},
		{"ControlRecordsAfter", func(ctx c, tx *gorm.DB) (int, error) {
			recs, _, err := s.ControlRecordsAfter(ctx, tx, 0, 10)
			return len(recs), err
		}},
		{"ControlRecordTail", func(ctx c, tx *gorm.DB) (int, error) { p, err := s.ControlRecordTail(ctx, tx); return int(p), err }},
		{"LastControlRecord", func(ctx c, tx *gorm.DB) (int, error) {
			_, ok, err := s.LastControlRecord(ctx, tx, "r")
			if !ok {
				return 0, err
			}
			return 1, err
		}},
		{"Action", func(ctx c, tx *gorm.DB) (int, error) { _, err := s.Action(ctx, tx, "a"); return found(err) }},
		{"Actions", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Actions(ctx, tx, ActionFilter{})) }},
		{"Timers", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Timers(ctx, tx, TimerFilter{})) }},
		{"NextTimer", func(ctx c, tx *gorm.DB) (int, error) {
			_, ok, err := s.NextTimer(ctx, tx)
			if !ok {
				return 0, err
			}
			return 1, err
		}},
		{"QueueItems", func(ctx c, tx *gorm.DB) (int, error) { return count(s.QueueItems(ctx, tx, QueueFilter{})) }},
		{"Deliveries", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Deliveries(ctx, tx, DeliveryFilter{})) }},
		{"RepliesAfter", func(ctx c, tx *gorm.DB) (int, error) {
			recs, _, err := s.RepliesAfter(ctx, tx, 0, 10)
			return len(recs), err
		}},
		{"ReplyPosition", func(ctx c, tx *gorm.DB) (int, error) { p, err := s.ReplyPosition(ctx, tx); return int(p), err }},
		{"PlanBatches", func(ctx c, tx *gorm.DB) (int, error) { return count(s.PlanBatches(ctx, tx, BatchFilter{})) }},
		{"DispatchEntries", func(ctx c, tx *gorm.DB) (int, error) { return count(s.DispatchEntries(ctx, tx, DispatchFilter{})) }},
		{"BranchFaults", func(ctx c, tx *gorm.DB) (int, error) { return count(s.BranchFaults(ctx, tx, nil)) }},
		{"TrainUnits", func(ctx c, tx *gorm.DB) (int, error) { return count(s.TrainUnits(ctx, tx, UnitFilter{})) }},
		{"TrainReports", func(ctx c, tx *gorm.DB) (int, error) { return count(s.TrainReports(ctx, tx, UnitFilter{})) }},
		{"Worktrees", func(ctx c, tx *gorm.DB) (int, error) { return count(s.Worktrees(ctx, tx, UnitFilter{})) }},
		{"UnitRecords", func(ctx c, tx *gorm.DB) (int, error) { return count(s.UnitRecords(ctx, tx, UnitFilter{})) }},
		{"HoldMarks", func(ctx c, tx *gorm.DB) (int, error) { return count(s.HoldMarks(ctx, tx, HoldMarkFilter{})) }},
	}
}

// seedEveryTable writes sampleRows and a delivery with a reply at position 1
// through h, and returns the project they belong to.
func seedEveryTable(t *testing.T, h *gorm.DB) ids.ProjectID {
	t.Helper()
	rows := sampleRows()
	project := rows[0].(*requirementRow).Project
	replied := newDeliveryRow(Delivery{Project: project, Kind: "words", Ref: "replied", Reply: &Reply{Text: "done", At: at(1), Position: 1}})
	seed(t, h, append(rows, &replied)...)
	return project
}

// TestReadsUseCallerTx checks that every read runs its statements in the
// caller's transaction when given one and in a transaction of its own when
// given none, and that it refuses a handle that is not a transaction before
// any statement.
func TestReadsUseCallerTx(t *testing.T) {
	tn := openTenants(t)
	ctx, s := tn.first, newStore(t, tn.db)
	h := tn.db.WithContext(ctx)
	project := seedEveryTable(t, h)
	var pools []gorm.ConnPool
	record := func(db *gorm.DB) {
		if !db.DryRun {
			pools = append(pools, db.Statement.ConnPool)
		}
	}
	if err := tn.db.Callback().Query().After("gorm:query").Register("test:pools", record); err != nil {
		t.Fatalf("register the query callback: %v", err)
	}
	if err := tn.db.Callback().Row().After("gorm:row").Register("test:pools", record); err != nil {
		t.Fatalf("register the row callback: %v", err)
	}

	for _, r := range everyRead(s, project) {
		pools = nil
		var caller gorm.ConnPool
		err := dbtx.ReadOnly(ctx, tn.db, nil, func(tx *gorm.DB) error {
			caller = tx.Statement.ConnPool
			_, err := r.read(ctx, tx)
			return err
		})
		if err != nil {
			t.Errorf("%s in the caller's transaction: %v", r.name, err)
		} else if len(pools) == 0 || slices.ContainsFunc(pools, func(p gorm.ConnPool) bool { return p != caller }) {
			t.Errorf("%s in the caller's transaction ran %d statements, not all of them in it", r.name, len(pools))
		}

		pools = nil
		if _, err := r.read(ctx, nil); err != nil {
			t.Errorf("%s without a transaction: %v", r.name, err)
		} else if len(pools) == 0 || slices.ContainsFunc(pools, func(p gorm.ConnPool) bool {
			_, inTx := p.(gorm.TxCommitter)
			return !inTx || p == caller
		}) {
			t.Errorf("%s without a transaction ran %d statements, not all of them in a transaction of its own", r.name, len(pools))
		}

		pools = nil
		if _, err := r.read(ctx, h); !errors.Is(err, dbtx.ErrNotTransaction) || len(pools) != 0 {
			t.Errorf("%s with a handle outside a transaction: error %v after %d statements, want dbtx.ErrNotTransaction before any",
				r.name, err, len(pools))
		}
	}
}

// TestReadsRequireTenant checks that every read refuses a context without a
// tenant, without a transaction and in a transaction opened in a tenant.
func TestReadsRequireTenant(t *testing.T) {
	tn := openTenants(t)
	s := newStore(t, tn.db)
	reads := everyRead(s, seedEveryTable(t, tn.db.WithContext(tn.first)))
	noTenant := t.Context()
	for _, r := range reads {
		if _, err := r.read(noTenant, nil); !errors.Is(err, tenant.ErrNoTenantInContext) {
			t.Errorf("%s without a tenant: error %v, want tenant.ErrNoTenantInContext", r.name, err)
		}
	}
	err := dbtx.ReadOnly(tn.first, tn.db, nil, func(tx *gorm.DB) error {
		for _, r := range reads {
			if _, err := r.read(noTenant, tx); !errors.Is(err, tenant.ErrNoTenantInContext) {
				t.Errorf("%s without a tenant in a tenant's transaction: error %v, want tenant.ErrNoTenantInContext", r.name, err)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("read-only transaction: %v", err)
	}
}

// TestReadsTenantScoped checks that every read sees only its tenant's rows:
// nothing while only the other tenant has rows, and its own rows alone once
// both have the same.
func TestReadsTenantScoped(t *testing.T) {
	tn := openTenants(t)
	s := newStore(t, tn.db)
	counts := func(ctx context.Context, reads []storeRead) []int {
		t.Helper()
		out := make([]int, len(reads))
		for i, r := range reads {
			n, err := r.read(ctx, nil)
			if err != nil {
				t.Fatalf("%s: %v", r.name, err)
			}
			out[i] = n
		}
		return out
	}

	firstReads := everyRead(s, seedEveryTable(t, tn.db.WithContext(tn.first)))
	want := counts(tn.first, firstReads)
	for i, n := range counts(tn.second, firstReads) {
		if want[i] == 0 || n != 0 {
			t.Errorf("%s with rows in the first tenant only: %d in the first, %d in the second, want some and none", firstReads[i].name, want[i], n)
		}
	}

	secondReads := everyRead(s, seedEveryTable(t, tn.db.WithContext(tn.second)))
	first, second := counts(tn.first, firstReads), counts(tn.second, secondReads)
	for i := range want {
		if first[i] != want[i] || second[i] != want[i] {
			t.Errorf("%s with the same rows in both tenants: %d in the first, %d in the second, want %d in each",
				firstReads[i].name, first[i], second[i], want[i])
		}
	}
}
