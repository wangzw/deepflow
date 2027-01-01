package cred

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/vislake/speed/pkg/credential/delivery"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
)

var _ port.Delivery = (*Delivery)(nil)

// LaunchEnv returns the variables of one launch: those without credentials
// and the named credentials of l only. With names it checks them again,
// applies the sandbox's plan with exactly these named credentials when the
// recorded plan names others, and writes the fetch record before it returns.
func (d *Delivery) LaunchEnv(ctx context.Context, l port.Launch) (map[string]string, error) {
	tn, ok := tenant.FromContext(ctx)
	if !ok {
		return nil, tenant.ErrNoTenantInContext
	}
	if err := refuseOwnNames(l.Names); err != nil {
		return nil, err
	}
	done, err := d.turns.take(ctx, tn, l.Sandbox)
	if err != nil {
		return nil, err
	}
	defer done()

	named := map[string]string{}
	if len(l.Names) > 0 {
		var missing []exec.MissingCredential
		if named, missing, err = d.creds.Sync(ctx, l.Names); err != nil {
			return nil, err
		}
		if len(missing) > 0 {
			return d.recordFetch(ctx, l, nil, missing)
		}
	}
	env := environment(l.BackendID)
	recorded, err := d.records.Plan(ctx, l.Sandbox)
	if err != nil {
		return nil, fmt.Errorf("read the delivery plan recorded for sandbox %s: %w", l.Sandbox, err)
	}
	if !namedMatch(recorded, named) {
		if err = d.applyNamed(ctx, l.Sandbox, env, named); err != nil {
			return nil, err
		}
	}
	res, err := d.deliveries.Env(ctx, env)
	if errors.Is(err, delivery.ErrNotFound) {
		if err = d.applyNamed(ctx, l.Sandbox, env, named); err != nil {
			return nil, err
		}
		res, err = d.deliveries.Env(ctx, env)
	}
	if err != nil {
		return nil, speedError(fmt.Sprintf("take the variables of sandbox %s (backend %s)", l.Sandbox, env.ID), err)
	}
	vars, missing := d.launchVariables(ctx, l, res)
	if len(l.Names) == 0 {
		return vars, nil
	}
	return d.recordFetch(ctx, l, vars, missing)
}

// applyNamed builds the sandbox's plan at this moment with the named
// credentials, applies it to env and records it.
func (d *Delivery) applyNamed(ctx context.Context, sandbox ids.SandboxID, env delivery.Environment, named map[string]string) error {
	b, err := d.build(ctx, sandbox, named)
	if err != nil {
		return err
	}
	return d.apply(ctx, sandbox, env, b)
}

// launchVariables picks out of res the variables without credentials and the
// named credentials of l, and returns the names of l it did not give, in the
// order of l. A variable without credentials res cannot give is logged.
func (d *Delivery) launchVariables(ctx context.Context, l port.Launch, res delivery.EnvResult) (map[string]string, []exec.MissingCredential) {
	vars := map[string]string{}
	for name, v := range res.Env {
		if ownVariable(name) || slices.Contains(l.Names, name) {
			vars[name] = v
		}
	}
	for _, m := range res.Missing {
		if ownVariable(m.Name) {
			d.logger.WarnContext(ctx, "a variable without credentials cannot be given to a launch",
				"sandbox", l.Sandbox, "variable", m.Name, "reason", m.Reason)
		}
	}
	var missing []exec.MissingCredential
	for _, name := range l.Names {
		if _, ok := vars[name]; !ok {
			missing = append(missing, exec.MissingCredential{Name: name, Reason: exec.MissingUnavailable})
		}
	}
	return vars, missing
}

// recordFetch writes the fetch record of l, then returns vars, or the
// not-started error when names are missing.
func (d *Delivery) recordFetch(ctx context.Context, l port.Launch, vars map[string]string, missing []exec.MissingCredential) (map[string]string, error) {
	err := d.records.InsertFetch(ctx, Fetch{
		Command: l.Command, Origin: l.Origin, At: d.clock.Now(), Names: slices.Clone(l.Names),
		OK: len(missing) == 0, Missing: missing,
	})
	if err != nil {
		return nil, fmt.Errorf("record the credential fetch of command %s: %w", l.Command, err)
	}
	if len(missing) > 0 {
		return nil, &exec.NotStartedError{Reason: exec.NotStartedCredentials, Missing: missing}
	}
	return vars, nil
}

// refuseOwnNames refuses the names that are variables the plan sets in every
// command.
func refuseOwnNames(names []string) error {
	var problems []error
	for _, n := range names {
		if ownVariable(n) {
			problems = append(problems, &exec.BadNameError{Name: n, Reason: exec.NameReserved, Module: exec.ModuleName})
		}
	}
	if len(problems) > 0 {
		return &invalidNamesError{problems: problems}
	}
	return nil
}

func ownVariable(name string) bool {
	names, prefixes := ownVariables()
	return slices.Contains(names, name) || slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(name, p) })
}
