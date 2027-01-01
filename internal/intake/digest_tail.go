package intake

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"
)

// digestConfig holds the three source ports of a digestService.
type digestConfig struct {
	Ledger    DigestLedger
	Anomalies DigestAnomalies
	Controls  DigestControls
}

// digestService reads the digest's sources. It writes nothing and opens no
// transaction: every method reads in the caller's transaction.
type digestService struct {
	cfg digestConfig
}

// newDigester returns a digestService over cfg, or an error when a port is
// missing.
func newDigester(cfg digestConfig) (*digestService, error) {
	if cfg.Ledger == nil || cfg.Anomalies == nil || cfg.Controls == nil {
		return nil, errors.New("intake: digest needs the ledger, anomalies and controls ports")
	}
	return &digestService{cfg: cfg}, nil
}

// tail returns the committed end of every source as it is visible in tx.
// A failing source fails the call, with an error naming its module.
func (d *digestService) tail(ctx context.Context, tx *gorm.DB) (digestPosition, error) {
	var v digestVector
	var err error
	if v.Ledger, err = d.cfg.Ledger.PendingTail(ctx, tx); err != nil {
		return "", fmt.Errorf("intake: digest tail: %s: %w", digestSources[0], err)
	}
	if v.Anomalies, err = d.cfg.Anomalies.AnomalyTail(ctx, tx); err != nil {
		return "", fmt.Errorf("intake: digest tail: %s: %w", digestSources[1], err)
	}
	if v.Controls, err = d.cfg.Controls.ControlTail(ctx, tx); err != nil {
		return "", fmt.Errorf("intake: digest tail: %s: %w", digestSources[2], err)
	}
	if v.Entries, err = entriesTail(ctx, tx); err != nil {
		return "", err
	}
	return v.encode(), nil
}

// entriesTail returns the largest entry seq of the tenant of ctx, 0 when it
// has no entries.
func entriesTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	var seq uint64
	if err := tx.WithContext(ctx).Model(&entryRow{}).
		Select("COALESCE(MAX(seq), 0)").Scan(&seq).Error; err != nil {
		return 0, fmt.Errorf("intake: digest tail: %s: %w", digestSources[3], err)
	}
	return seq, nil
}
