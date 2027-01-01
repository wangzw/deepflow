package externaltest

import (
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

const defaultCredentialID = "forge-token-credential" //nolint:gosec // G101: default credential id of the fake, not a credential

// SetForges sets the forges Forges returns.
func (f *Fake) SetForges(forges []external.Forge) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.forges = slices.Clone(forges)
}

// SetForgeCredential sets what ForgeTokenCredential returns for the forge.
func (f *Fake) SetForgeCredential(forgeURL, id string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.credentials[forgeURL] = credential{id: id, err: err}
}

// SetGuide sets the paragraph ForgeGuide returns for the project.
func (f *Fake) SetGuide(project ids.ProjectID, text string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.guides[project] = text
}

// RemoteURL implements external.Materials.
func (f *Fake) RemoteURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodRemoteURL, Project: project, Tx: tx}); err != nil {
		return "", err
	}
	if rec, ok := f.projects[project]; ok {
		return rec.remote, nil
	}
	if r, ok := f.pending[project]; ok {
		return r.reg.RemoteURL, nil
	}
	return "", fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
}

// ForgeGuide implements external.Materials.
func (f *Fake) ForgeGuide(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodForgeGuide, Project: project, Tx: tx}); err != nil {
		return "", err
	}
	if !f.known(project) {
		return "", fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	return f.guides[project], nil
}

// BranchURL implements external.Materials.
func (f *Fake) BranchURL(ctx context.Context, tx *gorm.DB, project ids.ProjectID, branch string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodBranchURL, Project: project, Tx: tx, Args: []any{branch}}); err != nil {
		return "", err
	}
	if branch == "" {
		return "", invalid("empty branch")
	}
	if !f.known(project) {
		return "", fmt.Errorf("%w: %s", external.ErrProjectNotFound, project)
	}
	return fmt.Sprintf("https://forge.example/%s/branches/%s", project, branch), nil
}

// Forges implements external.Materials.
func (f *Fake) Forges(ctx context.Context) ([]external.Forge, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodForges}); err != nil {
		return nil, err
	}
	return slices.Clone(f.forges), nil
}

// ForgeTokenCredential implements external.Materials. A forge without a
// configured credential answers a fixed credential id.
func (f *Fake) ForgeTokenCredential(ctx context.Context, forgeURL string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.enter(ctx, Call{Method: MethodForgeTokenCredential, Args: []any{forgeURL}}); err != nil {
		return "", err
	}
	if forgeURL == "" {
		return "", invalid("empty forge URL")
	}
	if !slices.ContainsFunc(f.forges, func(fg external.Forge) bool { return fg.URL == forgeURL }) {
		return "", fmt.Errorf("%w: %s", external.ErrUnknownForge, forgeURL)
	}
	if c, ok := f.credentials[forgeURL]; ok {
		return c.id, c.err
	}
	return defaultCredentialID, nil
}

var _ external.Materials = (*Fake)(nil)
