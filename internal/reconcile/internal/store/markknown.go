package store

import (
	"context"
	"fmt"
	"strings"

	"github.com/vislake/speed/pkg/db"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/reconcile"
)

const maxReasonBytes = 2000

var _ reconcile.Service = (*Store)(nil)

// MarkKnown marks the present anomaly with the key as known, with the reason
// trimmed of surrounding white space and the clock's time, in one
// transaction. The present record of the key gets the mark and nothing else;
// without one, the engine's stall records with the key, if any, give a new
// record that appears now with the next position, known at once. Otherwise
// the outcome is reconcile.NoSuchAnomaly and nothing is written. The change
// sequence rises after the commit of an applied mark. It returns
// reconcile.ErrInvalidCauseKey when key does not parse and
// reconcile.ErrInvalidReason when the reason is blank after trimming or
// longer than 2,000 bytes.
func (s *Store) MarkKnown(ctx context.Context, key reconcile.CauseKey, reason string) (reconcile.MarkKnownResult, error) {
	if _, err := reconcile.ParseCauseKey(string(key)); err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	trimmed := strings.TrimSpace(reason)
	if trimmed == "" || len(reason) > maxReasonBytes {
		return reconcile.MarkKnownResult{}, fmt.Errorf("%w: %d bytes, %d after trimming", reconcile.ErrInvalidReason, len(reason), len(trimmed))
	}
	var out reconcile.MarkKnownResult
	err := db.Transact(ctx, s.db, func(ctx context.Context, tx *gorm.DB) error {
		var err error
		if out, err = s.markKnown(ctx, tx, key, trimmed); err != nil || !out.Applied {
			return err
		}
		return changeseq.BumpAfterCommit(ctx, s.seq)
	})
	if err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	return out, nil
}

func (s *Store) markKnown(ctx context.Context, tx *gorm.DB, key reconcile.CauseKey, reason string) (reconcile.MarkKnownResult, error) {
	now := s.clock.Now().UTC()
	var present []AnomalyRecordRow
	if err := tx.Where("cause_key = ? AND cleared_pos IS NULL", string(key)).Find(&present).Error; err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	if len(present) > 0 {
		r := present[0]
		out := reconcile.MarkKnownResult{Applied: true, Outcome: reconcile.MarkedKnown}
		if r.KnownAt != nil {
			out.Outcome = reconcile.ReasonUpdated
		}
		err := updateOne(tx.Model(&AnomalyRecordRow{}).Where("appeared_pos = ?", r.AppearedPos), "record "+r.CauseKey,
			map[string]any{"known_reason": reason, "known_at": now})
		return out, err
	}
	stalls, err := s.stalls.Stalls(ctx, tx)
	if err != nil {
		return reconcile.MarkKnownResult{}, fmt.Errorf("reading the engine's stall records: %w", err)
	}
	var facts []reconcile.StallFact
	for _, f := range stalls {
		if f.Key == key {
			facts = append(facts, f)
		}
	}
	if len(facts) == 0 {
		return reconcile.MarkKnownResult{Outcome: reconcile.NoSuchAnomaly}, nil
	}
	state, err := loadState(tx)
	if err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	row, err := seenRow(compose(nil, facts)[0], now)
	if err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	row.AppearedPos = state.LastPos + 1
	row.KnownReason, row.KnownAt = &reason, &now
	if err = tx.Create(&row).Error; err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	if err = updateState(tx, state, map[string]any{"last_pos": row.AppearedPos}); err != nil {
		return reconcile.MarkKnownResult{}, err
	}
	return reconcile.MarkKnownResult{Applied: true, Outcome: reconcile.MarkedKnown}, nil
}
