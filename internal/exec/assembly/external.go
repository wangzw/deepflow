package assembly

import (
	"context"
	"errors"
	"fmt"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/exec"
	"github.com/wangzw/deepflow/internal/exec/internal/port"
	"github.com/wangzw/deepflow/internal/external"
)

// externalPort is port.External over external's capabilities.
type externalPort struct {
	projects  external.Projects
	materials external.Materials
}

var _ port.External = externalPort{}

// Project reads the project, a pending first registration included, and its
// registered remote, each in a read transaction of its own.
func (e externalPort) Project(ctx context.Context, id ids.ProjectID) (port.Project, error) {
	p, err := e.projects.Project(ctx, nil, id)
	if err != nil {
		return port.Project{}, projectFailure(id, err)
	}
	remote, err := e.materials.RemoteURL(ctx, nil, id)
	if err != nil {
		return port.Project{}, projectFailure(id, err)
	}
	return port.Project{Root: p.Root, Remote: remote}, nil
}

// Platforms returns every forge external supports with its token credential.
// A forge whose token cannot be obtained comes back without a credential,
// Unavailable holding the failure kind alone: a token failure's text may carry
// the host command's words.
func (e externalPort) Platforms(ctx context.Context) ([]port.Platform, error) {
	forges, err := e.materials.Forges(ctx)
	if err != nil {
		return nil, externalFailure("list the platforms", err)
	}
	platforms := make([]port.Platform, 0, len(forges))
	for _, f := range forges {
		p := port.Platform{Address: f.URL, CLI: f.CLI.Name, TokenEnv: f.CLI.TokenEnv}
		id, err := e.materials.ForgeTokenCredential(ctx, f.URL)
		var tokenErr *external.TokenError
		switch {
		case err == nil:
			p.Credential = id
		case errors.As(err, &tokenErr):
			p.Unavailable = string(tokenErr.Failure)
		default:
			return nil, externalFailure("read the token credential of "+f.URL, err)
		}
		platforms = append(platforms, p)
	}
	return platforms, nil
}

func projectFailure(id ids.ProjectID, err error) error {
	if errors.Is(err, external.ErrProjectNotFound) {
		return fmt.Errorf("exec: project %s: %w", id, exec.ErrNoSuchProject)
	}
	return externalFailure(fmt.Sprintf("read project %s", id), err)
}

// externalClasses are the failures of external named in exec's errors.
var externalClasses = []struct {
	err  error
	name string
}{
	{external.ErrInvalid, "an invalid argument"},
	{external.ErrUnknownForge, "an unknown forge"},
	{external.ErrTokenInvalid, "an invalid token"},
	{external.ErrUnreachable, "an unreachable forge"},
}

// externalFailure returns exec's error for err, which external answered
// while exec tried to do what. A context's end and a missing tenant stay
// matchable; any other failure is named by its class, never by its text.
func externalFailure(what string, err error) error {
	for _, c := range []error{context.Canceled, context.DeadlineExceeded, tenant.ErrNoTenantInContext} {
		if errors.Is(err, c) {
			return fmt.Errorf("exec: %s: %w", what, c)
		}
	}
	for _, c := range externalClasses {
		if errors.Is(err, c.err) {
			return fmt.Errorf("exec: %s: external answered %s", what, c.name)
		}
	}
	return fmt.Errorf("exec: %s: external failed with an unclassified error", what)
}
