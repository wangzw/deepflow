package store

import (
	"context"
	"errors"
	"strings"

	"github.com/vislake/speed/pkg/clock"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/reconcile"
)

// Config holds what a Store needs; every field is required.
type Config struct {
	// DB is the database handle, not a transaction.
	DB *gorm.DB
	// Seq is the change sequence the store advances.
	Seq changeseq.Seq
	// Stalls reads the engine's stall records.
	Stalls reconcile.StallSource
	// Clock gives the time of a user's mark.
	Clock clock.Clock
}

// Store keeps the anomaly records and the stored part of a check of each
// tenant and answers reconcile's read interface from them. Every method reads
// and writes the tenant in its ctx only; a ctx without a tenant makes it
// return speed's tenant.ErrNoTenantInContext. A Store is safe for concurrent
// use.
type Store struct {
	db     *gorm.DB
	seq    changeseq.Seq
	stalls reconcile.StallSource
	clock  clock.Clock
}

// New returns a Store over c. It returns an error naming every field of c
// that is missing.
func New(c Config) (*Store, error) {
	var missing []string
	if c.DB == nil {
		missing = append(missing, "DB")
	}
	if c.Seq == nil {
		missing = append(missing, "Seq")
	}
	if c.Stalls == nil {
		missing = append(missing, "Stalls")
	}
	if c.Clock == nil {
		missing = append(missing, "Clock")
	}
	if len(missing) > 0 {
		return nil, errors.New("reconcile store: missing " + strings.Join(missing, ", "))
	}
	return &Store{db: c.DB, seq: c.Seq, stalls: c.Stalls, clock: c.Clock}, nil
}

// ChangeSeq returns the current value of the store's change sequence.
func (s *Store) ChangeSeq() uint64 { return s.seq.ChangeSeq() }

// WaitChange returns the change sequence as soon as it is greater than seen,
// and ctx.Err() when ctx ends first.
func (s *Store) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.seq.WaitChange(ctx, seen)
}
