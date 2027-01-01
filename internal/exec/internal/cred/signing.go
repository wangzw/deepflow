package cred

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/credential"
	"github.com/vislake/speed/pkg/tenant"
)

const (
	kindSSHAgent = "ssh-agent"
	// signingPrefix followed by the agent's name is the name of the tenant's
	// signing credential.
	signingPrefix = "ssh-agent:"
	fieldAgent    = "agent"
)

// Signing returns the ID of the tenant's signing credential for the SSH agent
// in the options, registering it when the tenant has none. It returns an empty
// ID and registers nothing when the options name no agent. An existing
// credential is returned as it is, disabled or not.
func (s *Service) Signing(ctx context.Context) (string, error) {
	if s.opts.SSHAgent == "" {
		return "", nil
	}
	if _, ok := tenant.FromContext(ctx); !ok {
		return "", tenant.ErrNoTenantInContext
	}
	name := signingPrefix + s.opts.SSHAgent
	id, found, err := s.findSigning(ctx, name)
	if err != nil || found {
		return id, err
	}
	c, err := s.creds.Create(ctx, credential.Spec{
		Name: name, Kind: kindSSHAgent, Fields: map[string][]byte{fieldAgent: []byte(s.opts.SSHAgent)},
	})
	if errors.Is(err, credential.ErrNameTaken) {
		id, found, lerr := s.findSigning(ctx, name)
		if lerr != nil {
			return "", lerr
		}
		if !found {
			return "", fmt.Errorf("%s is taken by a credential that is not the tenant's ssh-agent credential: %w", name, err)
		}
		return id, nil
	}
	if err != nil {
		return "", fmt.Errorf("register the signing credential %s: %w", name, err)
	}
	return c.ID, nil
}

func (s *Service) findSigning(ctx context.Context, name string) (string, bool, error) {
	cs, err := s.creds.List(ctx, credential.ListQuery{Owner: &credential.Owner{}, Kind: kindSSHAgent})
	if err != nil {
		return "", false, fmt.Errorf("list the signing credentials: %w", err)
	}
	for _, c := range cs {
		if c.Name == name {
			return c.ID, true, nil
		}
	}
	return "", false, nil
}
