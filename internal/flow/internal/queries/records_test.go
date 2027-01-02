package queries_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/queries"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storefake"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	projectB ids.ProjectID = "00000000-0000-0000-0000-0000000000a2"
	projectC ids.ProjectID = "00000000-0000-0000-0000-0000000000a3"
)

// uid returns the identifier text numbered n.
func uid(n int) string { return fmt.Sprintf("00000000-0000-0000-0000-%012d", n) }

// seed runs fn in a write transaction and fails the test on its error.
func (r rig) seed(fn func(ctx context.Context, tx *gorm.DB) error) {
	r.t.Helper()
	if err := r.inTx(fn); err != nil {
		r.t.Fatalf("seed: %v", err)
	}
}

// recordCalls calls each record list once, with a page of limit 5 for the
// paged ones.
func recordCalls(q *queries.Queries) map[string]func(ctx context.Context, tx *gorm.DB) error {
	return map[string]func(ctx context.Context, tx *gorm.DB) error{
		"Requirements": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.Requirements(ctx, tx, flow.RequirementQuery{Limit: 5})
			return err
		},
		"Reports": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.Reports(ctx, tx, flow.ReportQuery{Limit: 5})
			return err
		},
		"Grants": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.Grants(ctx, tx, flow.GrantQuery{Limit: 5})
			return err
		},
		"Instructions": func(ctx context.Context, tx *gorm.DB) error {
			_, err := q.Instructions(ctx, tx, "")
			return err
		},
	}
}

// seedOneOfEach stores a requirement, a report, a grant and an instruction
// of projectA and scripts the ledger to know the tasks of both origins.
func (r rig) seedOneOfEach() {
	r.t.Helper()
	r.ledger.OriginTasksFunc = func(context.Context, *gorm.DB, port.Origin) ([]port.ItemInfo, error) {
		return []port.ItemInfo{{ID: unitA, Status: port.StatusStarted}}, nil
	}
	r.state.reportWaits = map[ids.ReportID][]flow.WaitRecord{}
	r.seed(func(ctx context.Context, tx *gorm.DB) error {
		if _, _, err := r.store.AddRequirement(ctx, tx, store.Requirement{
			ID: ids.RequirementID(uid(1)), Project: projectA, Words: "w", Statement: "s", Control: "c1", SubmittedAt: at(1),
		}); err != nil {
			return err
		}
		if err := r.store.PutReport(ctx, tx, store.Report{
			ID: ids.ReportID(uid(2)), Project: projectA, FromProject: projectB, Progress: string(flow.ReportTriaging),
			ReceivedAt: at(1), UpdatedAt: at(1),
		}); err != nil {
			return err
		}
		if _, _, err := r.store.AddGrant(ctx, tx, store.Grant{
			ID: uid(3), Project: projectA, Words: "w", Scope: "s", Source: "user", GrantedAt: at(1),
		}); err != nil {
			return err
		}
		_, _, err := r.store.AddDirective(ctx, tx, store.Directive{ID: uid(4), Project: projectA, Words: "w", AddedAt: at(1)})
		return err
	})
}

// TestRecordReadsInCallerTx checks that every record list reads in the
// caller's transaction, a write one included, with the ledger and State in
// it too, and in one read-only transaction of its own for a nil tx.
func TestRecordReadsInCallerTx(t *testing.T) {
	r := open(t)
	r.seedOneOfEach()
	var pool gorm.ConnPool
	err := r.inTx(func(ctx context.Context, tx *gorm.DB) error {
		pool = tx.Statement.ConnPool
		for name, call := range recordCalls(r.q) {
			if callErr := call(ctx, tx); callErr != nil {
				t.Errorf("%s in the caller's transaction: %v", name, callErr)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("transaction: %v", err)
	}
	ledgerCalls := r.ledger.Calls()
	if len(ledgerCalls) == 0 {
		t.Fatal("the ledger was not called")
	}
	for _, c := range ledgerCalls {
		if c.Tx == nil || c.Tx.Statement.ConnPool != pool {
			t.Errorf("ledger %s did not get the caller's transaction", c.Method)
		}
	}
	stateCalls := r.state.got()
	if len(stateCalls) == 0 {
		t.Fatal("State was not called")
	}
	for _, c := range stateCalls {
		if c.pool != pool || c.readOnly {
			t.Errorf("State %s did not get the caller's write transaction: %+v", c.method, c)
		}
	}

	before := len(r.state.got())
	var ledgerReadOnly []bool
	r.ledger.OriginTasksFunc = func(_ context.Context, tx *gorm.DB, _ port.Origin) ([]port.ItemInfo, error) {
		ledgerReadOnly = append(ledgerReadOnly, tx != nil && isReadOnly(t, tx))
		return nil, nil
	}
	for name, call := range recordCalls(r.q) {
		if err := call(r.ctx, nil); err != nil {
			t.Errorf("%s without a transaction: %v", name, err)
		}
	}
	if len(ledgerReadOnly) == 0 || slices.Contains(ledgerReadOnly, false) {
		t.Errorf("ledger reads without a caller's transaction were read-only: %v, want all", ledgerReadOnly)
	}
	for _, c := range r.state.got()[before:] {
		if !c.inTx || !c.readOnly {
			t.Errorf("State %s without a caller's transaction did not get a read-only one: %+v", c.method, c)
		}
	}
}

func isReadOnly(t *testing.T, tx *gorm.DB) bool {
	t.Helper()
	var queryOnly int
	if err := tx.Raw("PRAGMA query_only").Scan(&queryOnly).Error; err != nil {
		t.Fatalf("PRAGMA query_only: %v", err)
	}
	return queryOnly == 1
}

// TestRecordReadsFailure checks that a failure of the store, the ledger or
// State comes back from each list wrapping the failure, naming its class and
// never its text, and that a tenant-less call fails before any of them.
func TestRecordReadsFailure(t *testing.T) {
	const marker = "driver: secret-host-marker unreachable"
	boom := errors.New(marker)
	busy := fmt.Errorf("%w: %s", db.ErrBusy, marker)
	type source struct {
		name string
		// arm makes the source fail with err for the list, returning the
		// queries to call.
		arm   func(r rig, err error) *queries.Queries
		lists []string
	}
	failStore := func(method string) func(r rig, err error) *queries.Queries {
		return func(r rig, err error) *queries.Queries {
			failing := storefake.NewFailing(r.store)
			failing.Fail(method, err, 0)
			c := r.config()
			c.Store = failing
			q, qerr := queries.New(c)
			if qerr != nil {
				t.Fatalf("queries.New: %v", qerr)
			}
			return q
		}
	}
	sources := []source{
		{"Requirements", failStore("Requirements"), []string{"Requirements"}},
		{"Reports", failStore("Reports"), []string{"Reports"}},
		{"Grants", failStore("Grants"), []string{"Grants"}},
		{"Directives", failStore("Directives"), []string{"Instructions"}},
		{"OriginTasks", func(r rig, err error) *queries.Queries {
			r.ledger.OriginTasksFunc = func(context.Context, *gorm.DB, port.Origin) ([]port.ItemInfo, error) { return nil, err }
			return r.q
		}, []string{"Requirements", "Reports"}},
		{"ReportWaits", func(r rig, err error) *queries.Queries {
			r.state.err = err
			return r.q
		}, []string{"Reports"}},
	}
	for _, s := range sources {
		r := open(t)
		r.seedOneOfEach()
		for cause, want := range map[error]string{boom: "", busy: "busy"} {
			q := s.arm(r, cause)
			for _, list := range s.lists {
				err := recordCalls(q)[list](r.ctx, nil)
				switch {
				case err == nil:
					t.Errorf("%s failing under %s: no error", s.name, list)
				case !errors.Is(err, cause):
					t.Errorf("%s failing under %s: %v does not wrap the failure", s.name, list, err)
				case strings.Contains(err.Error(), "secret-host-marker"):
					t.Errorf("%s failing under %s: the text of the failure leaked: %v", s.name, list, err)
				case want != "" && !strings.Contains(err.Error(), want):
					t.Errorf("%s failing under %s: %v does not name the class %q", s.name, list, err, want)
				}
			}
		}
	}
	r := open(t)
	for name, call := range recordCalls(r.q) {
		if err := call(t.Context(), nil); err == nil || errors.Is(err, core.ErrInvalid) {
			t.Errorf("%s without a tenant: %v", name, err)
		}
	}
	if calls := r.ledger.Calls(); len(calls) != 0 {
		t.Errorf("the ledger was called without a tenant: %+v", calls)
	}
}
