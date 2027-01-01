package token

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/external"
)

// Record writes the token state of every added forge, as the gate holds it,
// into every tenant of the roster that is not deleted. Errors are joined and
// returned so the caller retries; repeating it changes nothing.
func (k *Keeper) Record(ctx context.Context) error {
	tenants, urls, err := k.liveTenants(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, u := range urls {
		invalid, failure, at := k.gate.tokenState(u)
		if at.IsZero() {
			at = k.opts.Clock.Now()
		}
		for _, id := range tenants {
			tctx, err := k.opts.Roster.EnterRegistered(ctx, id)
			if err == nil {
				_, err = k.opts.Store.SetTokenState(tctx, u, invalid, failure, at)
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("recording the token state of %s in tenant %s: %w", u, id, err))
			}
		}
	}
	return errors.Join(errs...)
}

// Load starts every forge whose stored token state is invalid in some tenant
// as token-invalid in the gate, with that failure and no known rejected token,
// so the first successful credential update allows a probe. Call it at start,
// before any round. A stored failure that is not a known one is an error and
// is not loaded. Errors are joined; a forge that could be read is loaded
// regardless.
func (k *Keeper) Load(ctx context.Context) error {
	tenants, urls, err := k.liveTenants(ctx)
	if err != nil {
		return err
	}
	var errs []error
	for _, u := range urls {
		for _, id := range tenants {
			tctx, err := k.opts.Roster.EnterRegistered(ctx, id)
			var invalid bool
			var failure external.TokenFailure
			if err == nil {
				invalid, failure, err = k.opts.Store.TokenState(tctx, u)
			}
			if err == nil && invalid && !failure.Valid() {
				err = errors.New("the stored token failure is not a known failure")
			}
			if err == nil && invalid {
				k.gate.markInvalid(u, failure)
				break
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("loading the token state of %s in tenant %s: %w", u, id, err))
			}
		}
	}
	return errors.Join(errs...)
}

// liveTenants returns the ids of the roster's tenants that are not deleted and
// the added forge URLs in order.
func (k *Keeper) liveTenants(ctx context.Context) ([]tenant.ID, []string, error) {
	all, err := k.opts.Roster.List(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("listing the tenants: %w", err)
	}
	var ids []tenant.ID
	for _, t := range all {
		if t.Status != tenant.StatusDeleted {
			ids = append(ids, t.ID)
		}
	}
	k.mu.RLock()
	urls := make([]string, 0, len(k.forges))
	for u := range k.forges {
		urls = append(urls, u)
	}
	k.mu.RUnlock()
	slices.Sort(urls)
	return ids, urls, nil
}
