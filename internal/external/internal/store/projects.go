package store

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

// SavePending stores a pending registration under p.ID with p's name, root,
// memory directory and default branch, the remote, and the repository on the
// forge; isNew is true for a first registration. It replaces any pending
// registration of the same repository and any under p.ID.
func (s *Store) SavePending(ctx context.Context, p external.Project, remoteURL, forgeURL string,
	repo forge.RepoInfo, isNew bool, at time.Time,
) error {
	row := PendingRegistrationRow{
		ProjectID:     string(p.ID),
		Name:          p.Name,
		Root:          p.Root,
		MemoryDir:     p.MemoryDir,
		RemoteURL:     remoteURL,
		ForgeURL:      forgeURL,
		RepoID:        repo.ID,
		RepoPath:      repo.Path,
		DefaultBranch: p.DefaultBranch,
		IsNew:         isNew,
		CreatedAt:     at.UTC(),
	}
	return s.transact(ctx, func(_ context.Context, tx *gorm.DB) error {
		err := tx.Where("(forge_url = ? AND repo_id = ?) OR project_id = ?", forgeURL, repo.ID, row.ProjectID).
			Delete(&PendingRegistrationRow{}).Error
		if err != nil {
			return err
		}
		return tx.Create(&row).Error
	})
}

// ProjectByRepo returns the confirmed project of the repository repoID on the
// forge forgeURL, or external.ErrProjectNotFound.
func (s *Store) ProjectByRepo(ctx context.Context, forgeURL, repoID string) (external.Project, error) {
	var p external.Project
	err := dbtx.ReadOnly(ctx, s.d.DB(), nil, func(tx *gorm.DB) error {
		row, err := first[ProjectRow](tx.Where("forge_url = ? AND repo_id = ?", forgeURL, repoID))
		if err != nil {
			return err
		}
		p = projectOf(row)
		return nil
	})
	return p, err
}

// Confirm makes the pending registration under project the project and deletes
// it: a first registration becomes a new project confirmed at at, with the
// interval set on it; an update takes the name, repository path, remote and
// default branch. It returns true when the projects changed, and
// ProjectsChanged then grows after the commit. With nothing pending it returns
// false when the project exists and external.ErrProjectNotFound otherwise, as
// it does for an update whose project is gone. Confirming a first registration
// of a repository that already has a project fails on the table's uniqueness
// and changes nothing.
func (s *Store) Confirm(ctx context.Context, project ids.ProjectID, at time.Time) (bool, error) {
	var changed bool
	err := s.transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		pending, err := first[PendingRegistrationRow](tx.Where("project_id = ?", string(project)))
		if errors.Is(err, external.ErrProjectNotFound) {
			_, err = first[ProjectRow](tx.Where("id = ?", string(project)))
			return err
		}
		if err != nil {
			return err
		}
		if pending.IsNew {
			changed, err = true, tx.Create(newProjectRow(pending, at)).Error
		} else {
			changed, err = updateProject(tx, pending)
		}
		if err != nil {
			return err
		}
		if err = tx.Where("project_id = ?", pending.ProjectID).Delete(&PendingRegistrationRow{}).Error; err != nil {
			return err
		}
		if !changed {
			return nil
		}
		return changeseq.BumpAfterCommit(ctx, s.projects)
	})
	if err != nil {
		return false, err
	}
	return changed, nil
}

func newProjectRow(p PendingRegistrationRow, at time.Time) *ProjectRow {
	return &ProjectRow{
		ID:              p.ProjectID,
		Name:            p.Name,
		Root:            p.Root,
		MemoryDir:       p.MemoryDir,
		RemoteURL:       p.RemoteURL,
		ForgeURL:        p.ForgeURL,
		RepoID:          p.RepoID,
		RepoPath:        p.RepoPath,
		DefaultBranch:   p.DefaultBranch,
		ObserveInterval: p.ObserveInterval,
		RegisteredAt:    p.CreatedAt.UTC(),
		ConfirmedAt:     at.UTC(),
	}
}

// updateProject applies the pending update p to its project and reports
// whether anything differed; the project's root, memory directory, interval
// and confirmation instant stay.
func updateProject(tx *gorm.DB, p PendingRegistrationRow) (bool, error) {
	current, err := first[ProjectRow](tx.Where("id = ?", p.ProjectID))
	if err != nil {
		return false, err
	}
	if current.Name == p.Name && current.RepoPath == p.RepoPath &&
		current.RemoteURL == p.RemoteURL && current.DefaultBranch == p.DefaultBranch {
		return false, nil
	}
	err = tx.Model(&ProjectRow{}).Where("id = ?", p.ProjectID).Updates(map[string]any{
		"name":           p.Name,
		"repo_path":      p.RepoPath,
		"remote_url":     p.RemoteURL,
		"default_branch": p.DefaultBranch,
		"registered_at":  p.CreatedAt.UTC(),
	}).Error
	return err == nil, err
}

// DeletePending deletes the pending registration under project, if any; a
// confirmed project stays as it was.
func (s *Store) DeletePending(ctx context.Context, project ids.ProjectID) error {
	return s.transact(ctx, func(_ context.Context, tx *gorm.DB) error {
		return tx.Where("project_id = ?", string(project)).Delete(&PendingRegistrationRow{}).Error
	})
}

// DeleteAllPending deletes every pending registration of the tenant.
func (s *Store) DeleteAllPending(ctx context.Context) error {
	return s.transact(ctx, func(_ context.Context, tx *gorm.DB) error {
		// GORM refuses a delete without conditions before the tenant plugin
		// adds the tenant's; the delete stays scoped to the tenant.
		return tx.Session(&gorm.Session{AllowGlobalUpdate: true}).Delete(&PendingRegistrationRow{}).Error
	})
}

// SetInterval sets the observation interval of the confirmed project, or
// otherwise of the pending first registration under project, which Confirm
// carries into the new project; neither gives external.ErrProjectNotFound. A
// pending update does not take it. The caller validates interval.
func (s *Store) SetInterval(ctx context.Context, project ids.ProjectID, interval time.Duration) error {
	return s.transact(ctx, func(_ context.Context, tx *gorm.DB) error {
		res := tx.Model(&ProjectRow{}).Where("id = ?", string(project)).Update("observe_interval", interval)
		if res.Error != nil || res.RowsAffected > 0 {
			return res.Error
		}
		res = tx.Model(&PendingRegistrationRow{}).Where("project_id = ? AND is_new = ?", string(project), true).
			Update("observe_interval", interval)
		if res.Error != nil {
			return res.Error
		}
		if res.RowsAffected == 0 {
			return external.ErrProjectNotFound
		}
		return nil
	})
}

// Project returns the confirmed project id, or the first registration under id
// not yet confirmed with Pending true; a pending update is not visible.
func (s *Store) Project(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (external.Project, error) {
	var p external.Project
	err := dbtx.ReadOnly(ctx, s.d.DB(), tx, func(tx *gorm.DB) error {
		confirmed, pending, err := projectOrFirstRegistration(tx, id)
		if err != nil {
			return err
		}
		if confirmed != nil {
			p = projectOf(*confirmed)
		} else {
			p = firstRegistrationOf(*pending)
		}
		return nil
	})
	return p, err
}

// ProjectByName returns the confirmed project named name; of two with one name,
// the later confirmed.
func (s *Store) ProjectByName(ctx context.Context, tx *gorm.DB, name string) (external.Project, error) {
	var p external.Project
	err := dbtx.ReadOnly(ctx, s.d.DB(), tx, func(tx *gorm.DB) error {
		row, err := first[ProjectRow](tx.Where("name = ?", name).Order("confirmed_at DESC, id DESC"))
		if err != nil {
			return err
		}
		p = projectOf(row)
		return nil
	})
	return p, err
}

// ListProjects returns the confirmed projects by name.
func (s *Store) ListProjects(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	var list []external.Project
	err := dbtx.ReadOnly(ctx, s.d.DB(), tx, func(tx *gorm.DB) error {
		var rows []ProjectRow
		if err := tx.Order("name, id").Find(&rows).Error; err != nil {
			return err
		}
		list = make([]external.Project, len(rows))
		for i, row := range rows {
			list[i] = projectOf(row)
		}
		return nil
	})
	return list, err
}

// ListWithPending returns every confirmed project and every first registration
// not yet confirmed, with Pending true: the confirmed by name, then the pending
// by name. Pending updates are not listed.
func (s *Store) ListWithPending(ctx context.Context, tx *gorm.DB) ([]external.Project, error) {
	var list []external.Project
	err := dbtx.ReadOnly(ctx, s.d.DB(), tx, func(tx *gorm.DB) error {
		var confirmed []ProjectRow
		if err := tx.Order("name, id").Find(&confirmed).Error; err != nil {
			return err
		}
		var pending []PendingRegistrationRow
		if err := tx.Where("is_new = ?", true).Order("name, project_id").Find(&pending).Error; err != nil {
			return err
		}
		list = make([]external.Project, 0, len(confirmed)+len(pending))
		for _, row := range confirmed {
			list = append(list, projectOf(row))
		}
		for _, row := range pending {
			list = append(list, firstRegistrationOf(row))
		}
		return nil
	})
	return list, err
}

// RemoteURL returns the remote of the confirmed project id, or of the first
// registration under id not yet confirmed.
func (s *Store) RemoteURL(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (string, error) {
	var remote string
	err := dbtx.ReadOnly(ctx, s.d.DB(), tx, func(tx *gorm.DB) error {
		confirmed, pending, err := projectOrFirstRegistration(tx, id)
		if err != nil {
			return err
		}
		if confirmed != nil {
			remote = confirmed.RemoteURL
		} else {
			remote = pending.RemoteURL
		}
		return nil
	})
	return remote, err
}

// ProjectRepo returns the forge URL and the repository of the confirmed project
// id, or of the first registration under id not yet confirmed.
func (s *Store) ProjectRepo(ctx context.Context, tx *gorm.DB, id ids.ProjectID) (string, forge.RepoInfo, error) {
	var (
		forgeURL string
		repo     forge.RepoInfo
	)
	err := dbtx.ReadOnly(ctx, s.d.DB(), tx, func(tx *gorm.DB) error {
		confirmed, pending, err := projectOrFirstRegistration(tx, id)
		if err != nil {
			return err
		}
		if confirmed != nil {
			forgeURL = confirmed.ForgeURL
			repo = forge.RepoInfo{ID: confirmed.RepoID, Path: confirmed.RepoPath, DefaultBranch: confirmed.DefaultBranch}
		} else {
			forgeURL = pending.ForgeURL
			repo = forge.RepoInfo{ID: pending.RepoID, Path: pending.RepoPath, DefaultBranch: pending.DefaultBranch}
		}
		return nil
	})
	return forgeURL, repo, err
}

// projectOrFirstRegistration reads the confirmed project id or, when there is
// none, the first registration under id not yet confirmed; exactly one of the
// two results is non-nil unless the error is external.ErrProjectNotFound.
func projectOrFirstRegistration(tx *gorm.DB, id ids.ProjectID) (*ProjectRow, *PendingRegistrationRow, error) {
	confirmed, err := first[ProjectRow](tx.Where("id = ?", string(id)))
	if err == nil {
		return &confirmed, nil, nil
	}
	if !errors.Is(err, external.ErrProjectNotFound) {
		return nil, nil, err
	}
	pending, err := first[PendingRegistrationRow](tx.Where("project_id = ? AND is_new = ?", string(id), true))
	if err != nil {
		return nil, nil, err
	}
	return nil, &pending, nil
}

// first reads the first row of q, or gives external.ErrProjectNotFound when q
// finds none.
func first[R any](q *gorm.DB) (R, error) {
	var rows []R
	var zero R
	if err := q.Limit(1).Find(&rows).Error; err != nil {
		return zero, err
	}
	if len(rows) == 0 {
		return zero, external.ErrProjectNotFound
	}
	return rows[0], nil
}

func projectOf(r ProjectRow) external.Project {
	return external.Project{
		ID:            ids.ProjectID(r.ID),
		Name:          r.Name,
		Root:          r.Root,
		MemoryDir:     r.MemoryDir,
		DefaultBranch: r.DefaultBranch,
	}
}

// firstRegistrationOf returns the first registration r as a project with
// Pending true.
func firstRegistrationOf(r PendingRegistrationRow) external.Project {
	return external.Project{
		ID:            ids.ProjectID(r.ProjectID),
		Name:          r.Name,
		Root:          r.Root,
		MemoryDir:     r.MemoryDir,
		DefaultBranch: r.DefaultBranch,
		Pending:       true,
	}
}
