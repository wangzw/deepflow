package registry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// Register implements external.Projects. A dir that is not absolute and clean
// gives external.ErrInvalid. Otherwise it stops at the first refusal, a
// *external.RegistrationError, in this order: dir not strictly inside one of
// Options.ProjectRoots; the main clone's files, read through that project
// root; credentials in the origin remote; no forge recognising the remote; a
// shallow clone; no token, the repository unreadable on the forge or the
// forge's credential not updated, each with the failure as Cause; the
// repository registered with another directory; dir equal to, inside or
// containing the root of another project or pending first registration, a
// pending registration of the same repository excepted. The Store is reached
// only after the forge; its errors are returned unchanged. The token obtained
// is not kept.
func (r *Registry) Register(ctx context.Context, dir string) (external.PendingRegistration, error) {
	if err := needTenant(ctx); err != nil {
		return external.PendingRegistration{}, err
	}
	if !filepath.IsAbs(dir) || filepath.Clean(dir) != dir {
		return external.PendingRegistration{}, fmt.Errorf("%w: directory %q is not absolute and clean", external.ErrInvalid, dir)
	}
	clone, err := r.readClone(dir)
	if err == nil {
		err = r.refuseCredentials(dir, clone.origin)
	}
	if err != nil {
		return external.PendingRegistration{}, err
	}
	f, repo, ok := r.recognize(clone.origin)
	switch {
	case !ok:
		return external.PendingRegistration{}, refuse(external.RefusedUnsupportedForge, nil, "the origin remote %s belongs to no supported forge", clone.origin)
	case clone.shallow:
		return external.PendingRegistration{}, refuse(external.RefusedShallowClone, nil, "%s is a shallow clone", dir)
	}
	info, err := r.readRepo(ctx, f, repo)
	if err != nil {
		return external.PendingRegistration{}, err
	}
	return r.save(ctx, dir, clone.origin, f.URL(), info)
}

// readClone reads the main clone at dir through the first project root that
// contains it strictly.
func (r *Registry) readClone(dir string) (mainClone, error) {
	for _, projectRoot := range r.o.ProjectRoots {
		if contains(projectRoot, dir) && projectRoot != dir {
			rel, _ := filepath.Rel(projectRoot, dir)
			return readUnder(projectRoot, rel)
		}
	}
	return mainClone{}, refuse(external.RefusedOutsideProjectRoots, nil, "%s does not lie inside any configured project root", dir)
}

// readUnder reads the main clone at rel in projectRoot; its refusals name the
// project root by role only.
func readUnder(projectRoot, rel string) (mainClone, error) {
	root, err := os.OpenRoot(projectRoot)
	if err != nil {
		return mainClone{}, refuse(external.RefusedNotRepositoryRoot, withoutPath(err, "project root"),
			"%s cannot be read: the project root containing it cannot be opened", filepath.Join(projectRoot, rel))
	}
	defer func() { _ = root.Close() }()
	return readMainClone(root, rel)
}

// refuseCredentials refuses a remote whose user information has a password or
// in which a token pattern of a forge matches; the refusal does not quote the
// remote.
func (r *Registry) refuseCredentials(dir, remote string) error {
	config := filepath.Join(dir, configFile)
	if strings.Contains(userInfo(remote), ":") {
		return refuse(external.RefusedCredentialsInRemote, nil, "the origin remote in %s carries a password", config)
	}
	for _, f := range r.o.Forges {
		for _, pattern := range f.TokenPatterns() {
			if pattern.MatchString(remote) {
				return refuse(external.RefusedCredentialsInRemote, nil, "the origin remote in %s contains a token of %s", config, f.URL())
			}
		}
	}
	return nil
}

// userInfo returns the user information of remote: in the URL form, the
// authority up to its last '@'; in the scp-like form [user@]host:path, the
// text before the first '@' when no '/' precedes it, since an '@' after a '/'
// or after the host's ':' lies in the path.
func userInfo(remote string) string {
	if _, rest, ok := strings.Cut(remote, "://"); ok {
		authority := rest
		if end := strings.IndexAny(rest, "/?#"); end >= 0 {
			authority = rest[:end]
		}
		if at := strings.LastIndex(authority, "@"); at >= 0 {
			return authority[:at]
		}
		return ""
	}
	user, _, ok := strings.Cut(remote, "@")
	if !ok || strings.Contains(user, "/") {
		return ""
	}
	return user
}

func (r *Registry) recognize(remote string) (forge.Forge, forge.Repo, bool) {
	for _, f := range r.o.Forges {
		if repo, ok := f.Recognize(remote); ok {
			return f, repo, true
		}
	}
	return nil, forge.Repo{}, false
}

// readRepo obtains a token of f, reads the repository with it and brings the
// forge's credential up to date, in this order.
func (r *Registry) readRepo(ctx context.Context, f forge.Forge, repo forge.Repo) (forge.RepoInfo, error) {
	if _, err := r.o.Tokens.Refresh(ctx, f.URL()); err != nil {
		return forge.RepoInfo{}, refuse(external.RefusedTokenUnobtainable, err, "no token of %s could be obtained", f.URL())
	}
	info, err := f.ReadRepo(ctx, repo)
	if err != nil {
		return forge.RepoInfo{}, refuse(external.RefusedRepositoryUnreadable, err, "the repository %s cannot be read on %s", repo.Path, f.URL())
	}
	if err = r.o.Credentials.UpdateCredential(ctx, f.URL()); err != nil {
		return forge.RepoInfo{}, refuse(external.RefusedCredentialUpdate, err, "the token credential of %s cannot be updated", f.URL())
	}
	return info, nil
}

// save checks the repository and dir against the registered projects and
// saves the pending registration, as one step with respect to other
// registrations and to confirmations.
func (r *Registry) save(ctx context.Context, dir, remote, forgeURL string, info forge.RepoInfo) (external.PendingRegistration, error) {
	r.registerMu.Lock()
	defer r.registerMu.Unlock()
	p, isNew, err := r.projectOf(ctx, dir, forgeURL, info)
	if err == nil {
		err = r.refuseOverlap(ctx, dir, p.ID, forgeURL, info.ID)
	}
	if err != nil {
		return external.PendingRegistration{}, err
	}
	p.Name, p.Root, p.DefaultBranch = info.Path, dir, info.DefaultBranch
	if err = r.o.Store.SavePending(ctx, p, remote, forgeURL, info, isNew, clock.NowUTC(r.o.Clock)); err != nil {
		return external.PendingRegistration{}, err
	}
	return external.PendingRegistration{Project: p.ID, Name: p.Name, RemoteURL: remote, DefaultBranch: p.DefaultBranch, New: isNew}, nil
}

// projectOf returns the confirmed project of the repository, which must have
// the root dir, or else a new project with a fresh id and its memory directory
// in MemoryRoot; the boolean reports a new one.
func (r *Registry) projectOf(ctx context.Context, dir, forgeURL string, info forge.RepoInfo) (external.Project, bool, error) {
	p, err := r.o.Store.ProjectByRepo(ctx, forgeURL, info.ID)
	switch {
	case err == nil && p.Root != dir:
		return external.Project{}, false, refuse(external.RefusedDirectoryMismatch, nil,
			"the repository %s is registered with the directory %s", info.Path, p.Root)
	case err == nil:
		return p, false, nil
	case errors.Is(err, external.ErrProjectNotFound):
		id := ids.New[ids.ProjectID]()
		return external.Project{ID: id, MemoryDir: filepath.Join(r.o.MemoryRoot, string(id))}, true, nil
	}
	return external.Project{}, false, err
}

// refuseOverlap refuses dir when it overlaps the root of a project or pending
// first registration other than project, unless that is a pending
// registration of the repository (forgeURL, repoID), which SavePending
// replaces.
func (r *Registry) refuseOverlap(ctx context.Context, dir string, project ids.ProjectID, forgeURL, repoID string) error {
	list, listErr := r.o.Store.ListWithPending(ctx, nil)
	if listErr != nil {
		return listErr
	}
	for _, other := range list {
		if other.ID == project || !contains(other.Root, dir) && !contains(dir, other.Root) {
			continue
		}
		if !other.Pending {
			return refuse(external.RefusedDirectoryOverlap, nil, "%s overlaps the directory %s of the project %s", dir, other.Root, other.Name)
		}
		otherForge, otherRepo, err := r.o.Store.ProjectRepo(ctx, nil, other.ID)
		switch {
		case errors.Is(err, external.ErrProjectNotFound):
			// Withdrawn since the list was read.
			continue
		case err != nil:
			return err
		case otherForge == forgeURL && otherRepo.ID == repoID:
			continue
		}
		return refuse(external.RefusedDirectoryOverlap, nil,
			"%s overlaps the directory %s, whose registration is in progress; retry when it is confirmed or withdrawn", dir, other.Root)
	}
	return nil
}

// contains reports whether the clean absolute path child is parent or lies
// inside it, comparing whole path components.
func contains(parent, child string) bool {
	rel, err := filepath.Rel(parent, child)
	return err == nil && filepath.IsLocal(rel)
}

func refuse(reason external.RefusalReason, cause error, format string, args ...any) error {
	return &external.RegistrationError{Reason: reason, Text: fmt.Sprintf(format, args...), Cause: cause}
}
