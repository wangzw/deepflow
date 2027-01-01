package runner

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// The convention exec uses for a named credential's static credential.
const (
	kindStatic  = "static"
	namedPrefix = "named:"
	valueField  = "value"
)

// tenantOwner is the owner of credentials that belong to the tenant.
var tenantOwner = credential.Owner{}

// tokenVariable is the name of run's token as exec hands it to the command.
func tokenVariable(run ids.RunID) string {
	return agent.RunTokenVariablePrefix + strings.ReplaceAll(string(run), "-", "")
}

// tokenCredentialName is the name of the credential holding run's token.
func tokenCredentialName(run ids.RunID) string {
	return namedPrefix + tokenVariable(run)
}

// tokenRun returns the run whose token the credential name holds.
func tokenRun(name string) (ids.RunID, bool) {
	hex, ok := strings.CutPrefix(name, namedPrefix+agent.RunTokenVariablePrefix)
	if !ok || len(hex) != 32 {
		return "", false
	}
	run, err := ids.Parse[ids.RunID](hex[:8] + "-" + hex[8:12] + "-" + hex[12:16] + "-" + hex[16:20] + "-" + hex[20:])
	return run, err == nil
}

// credentialError is a failure of the credential module under a fixed text;
// the module's error stays in the chain.
type credentialError struct {
	what  string
	cause error
}

func (e *credentialError) Error() string {
	return "runner: " + e.what + ": the credential module failed"
}

func (e *credentialError) Unwrap() error { return e.cause }

// registerToken stores value as run's token credential, owned by the tenant
// of ctx.
func (r *Runner) registerToken(ctx context.Context, run ids.RunID, value string) error {
	_, err := r.cfg.Credentials.Create(ctx, credential.Spec{
		Name:   tokenCredentialName(run),
		Owner:  tenantOwner,
		Kind:   kindStatic,
		Fields: map[string][]byte{valueField: []byte(value)},
	})
	if err != nil {
		return &credentialError{fmt.Sprintf("register the token credential of run %s", run), err}
	}
	return nil
}

// tokenCredentials lists the tenant's static credentials.
func (r *Runner) tokenCredentials(ctx context.Context) ([]credential.Credential, error) {
	owner := tenantOwner
	cs, err := r.cfg.Credentials.List(ctx, credential.ListQuery{Owner: &owner, Kind: kindStatic})
	if err != nil {
		return nil, &credentialError{"list static credentials", err}
	}
	return cs, nil
}

// findToken returns run's token credential; the bool is false when there is
// none.
func (r *Runner) findToken(ctx context.Context, run ids.RunID) (credential.Credential, bool, error) {
	cs, err := r.tokenCredentials(ctx)
	if err != nil {
		return credential.Credential{}, false, err
	}
	name := tokenCredentialName(run)
	for _, c := range cs {
		if c.Name == name {
			return c, true, nil
		}
	}
	return credential.Credential{}, false, nil
}

// deleteToken force-deletes run's token credential; an absent one is not an
// error.
func (r *Runner) deleteToken(ctx context.Context, run ids.RunID) error {
	c, ok, err := r.findToken(ctx, run)
	if err != nil || !ok {
		return err
	}
	return r.forceDelete(ctx, run, c.ID)
}

func (r *Runner) forceDelete(ctx context.Context, run ids.RunID, id string) error {
	err := r.cfg.Credentials.Delete(ctx, id, credential.DeleteOptions{Force: true})
	if err != nil && !errors.Is(err, credential.ErrNotFound) {
		return &credentialError{fmt.Sprintf("delete the token credential of run %s", run), err}
	}
	return nil
}

// SweepTokens force-deletes, in the tenant of ctx, the run-token credentials
// of runs that have an outcome or do not exist. It leaves every other
// credential alone. An error of the store or the credential module is
// returned after the other credentials were handled, and a repeat continues.
func (r *Runner) SweepTokens(ctx context.Context) error {
	cs, err := r.tokenCredentials(ctx)
	if err != nil {
		return err
	}
	var errs []error
	deleted := 0
	for _, c := range cs {
		run, ok := tokenRun(c.Name)
		if !ok {
			continue
		}
		rec, err := r.cfg.Store.Run(ctx, nil, run)
		switch {
		case errors.Is(err, agent.ErrUnknownRun):
		case err != nil:
			errs = append(errs, fmt.Errorf("runner: read run %s: %w", run, err))
			continue
		case rec.Outcome == nil:
			continue
		}
		if err := r.forceDelete(ctx, run, c.ID); err != nil {
			errs = append(errs, err)
			continue
		}
		deleted++
	}
	if deleted > 0 {
		r.log.InfoContext(ctx, "runner: deleted left-over run-token credentials", "count", deleted)
	}
	return errors.Join(errs...)
}
