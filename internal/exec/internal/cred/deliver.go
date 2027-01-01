package cred

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

// settledReasons are the reasons of an undelivered file or helper that the
// delivery wait accepts: the credential cannot give a value now, and speed
// puts the item back when it can.
var settledReasons = map[string]bool{
	string(credential.ReasonUpstream): true, string(credential.ReasonBadParams): true,
	string(credential.ReasonMissingField): true, string(credential.ReasonInvalid): true,
	string(credential.ReasonDeleted): true, string(credential.ReasonDisabled): true,
	string(credential.ReasonAccountDisabled): true, string(credential.ReasonMembershipSuspended): true,
	string(credential.ReasonKindMissing): true, string(credential.ReasonProviderMissing): true,
	string(credential.ReasonTenantDisabled): true,
}

// build builds the delivery plan of the sandbox at this moment with the given
// named credentials, logging the platforms it leaves out.
func (d *Delivery) build(ctx context.Context, sandbox ids.SandboxID, named map[string]string) (builtPlan, error) {
	signing, err := d.creds.Signing(ctx)
	if err != nil {
		return builtPlan{}, speedError("read the signing credential", err)
	}
	platforms, err := d.external.Platforms(ctx)
	if err != nil {
		return builtPlan{}, fmt.Errorf("list the platforms: %w", err)
	}
	knownHosts, err := d.readKnownHosts()
	if err != nil {
		return builtPlan{}, err
	}
	b, err := buildPlan(planInputs{platforms: platforms, signing: signing, knownHosts: knownHosts, named: named})
	if err != nil {
		return builtPlan{}, fmt.Errorf("build the delivery plan of sandbox %s: %w", sandbox, err)
	}
	for _, p := range b.leftOut {
		msg := "a platform's token is left out of the delivery plan"
		if p.wrapperOnly {
			msg = "a platform is left out of the CLI wrapper configuration only; its token is delivered"
		}
		d.logger.WarnContext(ctx, msg, "sandbox", sandbox, "address", p.address, "reason", p.reason)
	}
	return b, nil
}

// Prepare builds the sandbox's plan at this moment and has speed check it.
// It always declares outward calls, since token helpers may be delivered
// later.
func (d *Delivery) Prepare(ctx context.Context, sandbox ids.SandboxID) (port.Prepared, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return port.Prepared{}, tenant.ErrNoTenantInContext
	}
	b, err := d.build(ctx, sandbox, nil)
	if err != nil {
		return port.Prepared{}, err
	}
	p, err := d.deliveries.Prepare(ctx, carrierKind, b.plan)
	if err != nil {
		return port.Prepared{}, speedError(fmt.Sprintf("prepare the delivery plan of sandbox %s", sandbox), err)
	}
	if len(p.Dirs) > 0 {
		return port.Prepared{}, fmt.Errorf("prepare the delivery plan of sandbox %s: the credential module asks for "+
			"%d directories, and exec declares none", sandbox, len(p.Dirs))
	}
	return port.Prepared{Calls: true}, nil
}

// Deliver applies or syncs the sandbox's plan in the backend sandbox, records
// it, and waits until its files and helpers are delivered.
func (d *Delivery) Deliver(ctx context.Context, sandbox ids.SandboxID, backendID string, kind port.DeliverKind) (port.SignerCommand, error) {
	tn, ok := tenant.FromContext(ctx)
	if !ok {
		return port.SignerCommand{}, tenant.ErrNoTenantInContext
	}
	if kind != port.DeliverCreated && kind != port.DeliverResumed {
		return port.SignerCommand{}, fmt.Errorf("deliver to sandbox %s: unknown kind %q", sandbox, kind)
	}
	done, err := d.turns.take(ctx, tn, sandbox)
	if err != nil {
		return port.SignerCommand{}, err
	}
	defer done()
	b, err := d.build(ctx, sandbox, nil)
	if err != nil {
		return port.SignerCommand{}, err
	}
	if err = d.deliver(ctx, sandbox, environment(backendID), kind, b); err != nil {
		return port.SignerCommand{}, err
	}
	return port.SignerCommand{Argv: b.signer}, nil
}

func (d *Delivery) deliver(ctx context.Context, sandbox ids.SandboxID, env delivery.Environment, kind port.DeliverKind, b builtPlan) error {
	if kind == port.DeliverCreated {
		if err := d.apply(ctx, sandbox, env, b); err != nil {
			return err
		}
		return d.await(ctx, sandbox, env)
	}
	recorded, err := d.records.Plan(ctx, sandbox)
	if err != nil {
		return fmt.Errorf("read the delivery plan recorded for sandbox %s: %w", sandbox, err)
	}
	if !recordMatches(recorded, b) {
		if err = d.apply(ctx, sandbox, env, b); err != nil {
			return err
		}
	}
	// Sync of an environment without a plan returns nil; only Status reports
	// that the credential module lost the plan.
	err = speedError(fmt.Sprintf("sync the delivery to sandbox %s (backend %s)", sandbox, env.ID), d.deliveries.Sync(ctx, env))
	if err != nil {
		return err
	}
	err = d.await(ctx, sandbox, env)
	if errors.Is(err, delivery.ErrNotFound) {
		if err = d.apply(ctx, sandbox, env, b); err == nil {
			err = d.await(ctx, sandbox, env)
		}
	}
	return err
}

// apply applies b to env, then records it as the sandbox's plan.
func (d *Delivery) apply(ctx context.Context, sandbox ids.SandboxID, env delivery.Environment, b builtPlan) error {
	if err := d.deliveries.Apply(ctx, env, b.plan); err != nil {
		return speedError(fmt.Sprintf("apply the delivery plan of sandbox %s (backend %s)", sandbox, env.ID), err)
	}
	if err := d.records.SetPlan(ctx, sandbox, b.encoded); err != nil {
		return fmt.Errorf("record the delivery plan of sandbox %s: %w", sandbox, err)
	}
	return nil
}

// await reads the delivery status of env every poll interval until every file
// and helper is delivered or cannot be given by its credential now, and fails
// when the wait runs out. Variables are not waited for.
func (d *Delivery) await(ctx context.Context, sandbox ids.SandboxID, env delivery.Environment) error {
	deadline := d.clock.Now().Add(d.wait)
	for {
		st, err := d.deliveries.Status(ctx, env)
		if err != nil {
			return speedError(fmt.Sprintf("read the delivery status of sandbox %s (backend %s)", sandbox, env.ID), err)
		}
		var remaining []string
		for _, it := range st.Items {
			placed := itemPath(it.Item)
			if placed == "" || it.Delivered || settledReasons[it.Reason] {
				continue
			}
			reason := it.Reason
			if reason == "" {
				reason = "no reason given"
			}
			remaining = append(remaining, fmt.Sprintf("%s (%s)", placed, reason))
		}
		if len(remaining) == 0 {
			return nil
		}
		left := deadline.Sub(d.clock.Now())
		if left <= 0 {
			return fmt.Errorf("delivery to sandbox %s (backend %s) did not complete within %s: %s", sandbox, env.ID,
				d.wait, strings.Join(remaining, ", "))
		}
		t := d.clock.NewTimer(min(d.poll, left))
		select {
		case <-t.C():
		case <-ctx.Done():
			t.Stop()
			return fmt.Errorf("wait for the delivery to sandbox %s (backend %s): %w", sandbox, env.ID, ctx.Err())
		}
	}
}

// itemPath returns the path of a file or helper item, empty for a variable.
func itemPath(it delivery.Item) string {
	switch {
	case it.File != nil:
		return it.File.Path
	case it.Helper != nil:
		return it.Helper.Path
	}
	return ""
}

// Forget withdraws the plan of a backend sandbox that no longer exists.
func (d *Delivery) Forget(ctx context.Context, backendID string) error {
	if _, ok := tenant.FromContext(ctx); !ok {
		return tenant.ErrNoTenantInContext
	}
	return speedError(fmt.Sprintf("forget the delivery plan of backend %s", backendID),
		d.deliveries.Forget(ctx, environment(backendID)))
}
