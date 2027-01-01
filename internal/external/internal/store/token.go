package store

import (
	"context"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/external"
)

// ForgeCredential returns the id of the credential holding the token of the
// forge forgeURL, or "" when none is recorded.
func (s *Store) ForgeCredential(ctx context.Context, forgeURL string) (string, error) {
	var id string
	err := dbtx.ReadOnly(ctx, s.d.DB(), nil, func(tx *gorm.DB) error {
		var rows []ForgeCredentialRow
		if err := tx.Where("forge_url = ?", forgeURL).Limit(1).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) > 0 {
			id = rows[0].CredentialID
		}
		return nil
	})
	return id, err
}

// RecordForgeCredential records id as the credential of the forge forgeURL,
// replacing an earlier one.
func (s *Store) RecordForgeCredential(ctx context.Context, forgeURL, id string) error {
	return s.transact(ctx, func(_ context.Context, tx *gorm.DB) error {
		res := tx.Model(&ForgeCredentialRow{}).Where("forge_url = ?", forgeURL).Update("credential_id", id)
		if res.Error != nil || res.RowsAffected > 0 {
			return res.Error
		}
		return tx.Create(&ForgeCredentialRow{ForgeURL: forgeURL, CredentialID: id}).Error
	})
}

// TokenState returns whether the token of the forge forgeURL is invalid and
// why. A forge never recorded is valid.
func (s *Store) TokenState(ctx context.Context, forgeURL string) (bool, external.TokenFailure, error) {
	var (
		invalid bool
		failure external.TokenFailure
	)
	err := dbtx.ReadOnly(ctx, s.d.DB(), nil, func(tx *gorm.DB) error {
		row, found, err := tokenStateRow(tx, forgeURL)
		if err != nil || !found {
			return err
		}
		invalid = row.Invalid
		if invalid {
			failure = external.TokenFailure(row.Failure)
		}
		return nil
	})
	return invalid, failure, err
}

// SetTokenState records the token state of the forge forgeURL at at and
// reports whether invalid flipped. On a flip it appends, in the same
// transaction, one change per confirmed project of the forge: token-invalid
// carrying failure, or token-restored. Invalid to invalid with another failure
// updates the failure and appends nothing. failure is ignored when invalid is
// false.
func (s *Store) SetTokenState(ctx context.Context, forgeURL string, invalid bool, failure external.TokenFailure, at time.Time) (bool, error) {
	if !invalid {
		failure = ""
	}
	at = at.UTC()
	var flipped bool
	err := s.transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		flipped = false
		row, found, err := tokenStateRow(tx, forgeURL)
		if err != nil {
			return err
		}
		flipped = row.Invalid != invalid
		switch {
		case !found:
			row = TokenStateRow{ForgeURL: forgeURL, Invalid: invalid, Failure: string(failure), Since: at}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
		case flipped:
			update := map[string]any{"invalid": invalid, "failure": string(failure), "since": at}
			if err := tx.Model(&TokenStateRow{}).Where("forge_url = ?", forgeURL).Updates(update).Error; err != nil {
				return err
			}
		case row.Failure != string(failure):
			if err := tx.Model(&TokenStateRow{}).Where("forge_url = ?", forgeURL).Update("failure", string(failure)).Error; err != nil {
				return err
			}
		}
		if !flipped {
			return nil
		}
		var projects []string
		if err := tx.Model(&ProjectRow{}).Where("forge_url = ?", forgeURL).Order("id").Pluck("id", &projects).Error; err != nil {
			return err
		}
		kind := external.ChangeTokenRestored
		if invalid {
			kind = external.ChangeTokenInvalid
		}
		changes := make([]external.Change, len(projects))
		for i, id := range projects {
			changes[i] = external.Change{Project: ids.ProjectID(id), Kind: kind, At: at, TokenFailure: failure}
		}
		return s.appendChanges(ctx, tx, changes)
	})
	if err != nil {
		return false, err
	}
	return flipped, nil
}

// tokenStateRow reads the state row of forgeURL; found is false when none
// exists, and the zero row then stands for a valid token.
func tokenStateRow(tx *gorm.DB, forgeURL string) (row TokenStateRow, found bool, err error) {
	var rows []TokenStateRow
	if err := tx.Where("forge_url = ?", forgeURL).Limit(1).Find(&rows).Error; err != nil {
		return TokenStateRow{}, false, err
	}
	if len(rows) == 0 {
		return TokenStateRow{}, false, nil
	}
	return rows[0], true, nil
}
