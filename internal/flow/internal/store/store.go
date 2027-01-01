package store

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/changeseq"
)

// Config is what a Store is built from.
type Config struct {
	// DB is the database handle speed's db module gives flow.
	DB *gorm.DB
	// Seq is flow's change sequence.
	Seq changeseq.Seq
}

// Store reads and writes flow's tables. It is a changeseq.Waiter over
// Config.Seq and is safe for concurrent use.
type Store struct {
	db  *gorm.DB
	seq changeseq.Seq
}

var _ changeseq.Waiter = (*Store)(nil)

// New returns a Store over c. It returns ErrInvalid when c.DB or c.Seq is nil.
func New(c Config) (*Store, error) {
	switch {
	case c.DB == nil:
		return nil, fmt.Errorf("%w: Config.DB is nil", ErrInvalid)
	case c.Seq == nil:
		return nil, fmt.Errorf("%w: Config.Seq is nil", ErrInvalid)
	}
	return &Store{db: c.DB, seq: c.Seq}, nil
}

// ChangeSeq returns the current value of flow's change sequence.
func (s *Store) ChangeSeq() uint64 {
	return s.seq.ChangeSeq()
}

// WaitChange returns flow's change sequence as soon as it is greater than
// seen, and ctx.Err() when ctx ends first.
func (s *Store) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return s.seq.WaitChange(ctx, seen)
}
