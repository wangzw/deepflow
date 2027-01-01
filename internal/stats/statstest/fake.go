// Package statstest provides a test double of stats.Service for the tests of
// its callers.
package statstest

import (
	"context"
	"errors"
	"sync"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/stats"
)

var errNoTenant = errors.New("statstest: no tenant in the context")

// Call is one recorded call of Fake.Usage. Dates is a copy of the range passed,
// nil when nil was passed; Tx is the pointer passed.
type Call struct {
	Scope stats.Scope
	Dates *stats.DateRange
	Tx    *gorm.DB
}

type key struct {
	scope    stats.Scope
	hasDates bool
	dates    stats.DateRange
}

func keyOf(scope stats.Scope, dates *stats.DateRange) key {
	if dates == nil {
		return key{scope: scope}
	}
	return key{scope: scope, hasDates: true, dates: *dates}
}

// Fake is a stats.Service that returns canned results. The zero value is ready
// to use and it is safe for concurrent use.
type Fake struct {
	mu      sync.Mutex
	results map[key]stats.Result
	fail    error
	calls   []Call
}

var _ stats.Service = (*Fake)(nil)

// Set makes Usage return r for exactly scope and dates; a nil dates is a key of
// its own, and two ranges with equal dates are the same key. It stores a copy of
// r's top-level struct and does not check that r is consistent.
func (f *Fake) Set(scope stats.Scope, dates *stats.DateRange, r stats.Result) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.results == nil {
		f.results = map[key]stats.Result{}
	}
	f.results[keyOf(scope, dates)] = r
}

// Fail makes every later call with a tenant and valid arguments return err in
// place of any canned result or stats.ErrNotFound; Fail(nil) clears it.
func (f *Fake) Fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail = err
}

// Calls returns the calls of Usage so far, in order, one entry per call whatever
// it returned.
func (f *Fake) Calls() []Call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]Call(nil), f.calls...)
}

// Usage records the call, then returns, checked in this order: an error when ctx
// carries no tenant, an error wrapping stats.ErrInvalid when scope or dates fails
// validation, the error given to Fail, stats.ErrNotFound when nothing was set
// for scope and dates, and otherwise the canned result. tx is only recorded.
func (f *Fake) Usage(ctx context.Context, tx *gorm.DB, scope stats.Scope, dates *stats.DateRange) (stats.Result, error) {
	call := Call{Scope: scope, Tx: tx}
	if dates != nil {
		d := *dates
		call.Dates = &d
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call)

	if _, ok := tenant.FromContext(ctx); !ok {
		return stats.Result{}, errNoTenant
	}
	if err := scope.Validate(); err != nil {
		return stats.Result{}, err
	}
	if dates != nil {
		if err := dates.Validate(); err != nil {
			return stats.Result{}, err
		}
	}
	if f.fail != nil {
		return stats.Result{}, f.fail
	}
	r, ok := f.results[keyOf(scope, dates)]
	if !ok {
		return stats.Result{}, stats.ErrNotFound
	}
	return r, nil
}
