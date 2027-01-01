// Package porttest provides programmable doubles of flow's ports. A double has
// one function field per method, named after the method with a Func suffix and
// with the method's signature; it models no rule of the lower modules and
// starts no goroutine.
//
// Every call is recorded first. A call whose ctx carries no tenant then returns
// zero values and an error wrapping tenant.ErrNoTenantInContext without calling
// the field; Exec.CheckCredentialName, ChangeSeq and External.ChangesAppended
// take no tenant. A call whose field is unset returns zero values and an error
// wrapping ErrNotScripted that names the method, except that ChangeSeq returns
// 0 and WaitChange blocks until ctx ends and returns ctx.Err().
//
// A double is safe for concurrent use once its fields are set; setting a field
// while calls are in flight is a data race.
package porttest

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"
)

// ErrNotScripted is returned, wrapped with the method's name, by a method
// whose function field is unset.
var ErrNotScripted = errors.New("porttest: method not scripted")

// Call is one recorded call. Tx is the transaction of a method that takes one
// and nil otherwise; Args are the arguments after ctx and tx.
type Call struct {
	Method string
	Tx     *gorm.DB
	Args   []any
}

type recorder struct {
	mu    sync.Mutex
	calls []Call
}

func (r *recorder) record(method string, tx *gorm.DB, args []any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, Call{Method: method, Tx: tx, Args: args})
}

func (r *recorder) snapshot() []Call {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Call(nil), r.calls...)
}

// enter records the call and returns the error of a ctx without a tenant or,
// when scripted is false, of an unset field.
func (r *recorder) enter(ctx context.Context, method string, tx *gorm.DB, scripted bool, args ...any) error {
	r.record(method, tx, args)
	if _, ok := tenant.FromContext(ctx); !ok {
		return fmt.Errorf("porttest: %s: %w", method, tenant.ErrNoTenantInContext)
	}
	if !scripted {
		return notScripted(method)
	}
	return nil
}

// enterAnyTenant is enter for a method that takes no tenant.
func (r *recorder) enterAnyTenant(method string, scripted bool, args ...any) error {
	r.record(method, nil, args)
	if !scripted {
		return notScripted(method)
	}
	return nil
}

func notScripted(method string) error {
	return fmt.Errorf("%w: %s", ErrNotScripted, method)
}

func changeSeq(r *recorder, f func() uint64) uint64 {
	r.record("ChangeSeq", nil, nil)
	if f == nil {
		return 0
	}
	return f()
}

func waitChange(ctx context.Context, r *recorder, f func(context.Context, uint64) (uint64, error), seen uint64) (uint64, error) {
	if err := r.enter(ctx, "WaitChange", nil, true, seen); err != nil {
		return 0, err
	}
	if f == nil {
		<-ctx.Done()
		return 0, ctx.Err()
	}
	return f(ctx, seen)
}

// idleWaiter is a changeseq.Waiter whose sequence stays 0.
type idleWaiter struct{}

func (idleWaiter) ChangeSeq() uint64 { return 0 }

func (idleWaiter) WaitChange(ctx context.Context, _ uint64) (uint64, error) {
	<-ctx.Done()
	return 0, ctx.Err()
}
