package store

import (
	"fmt"

	"gorm.io/gorm"
)

// Config is what New needs.
type Config struct {
	// DB is the service's database handle, with speed's tenant plugin
	// installed. Required.
	DB *gorm.DB
}

// Store reads and writes the ledger's tables. It holds no state besides the
// handle and is safe for concurrent use.
type Store struct {
	db *gorm.DB
}

// New returns a Store on c.DB. A nil DB is refused with an error matching
// ErrInvalid.
func New(c Config) (*Store, error) {
	if c.DB == nil {
		return nil, fmt.Errorf("%w: Config.DB is nil", ErrInvalid)
	}
	return &Store{db: c.DB}, nil
}

// inTransaction reports whether tx is inside a transaction, as dbtx.ReadOnly
// requires of a caller's handle.
func inTransaction(tx *gorm.DB) bool {
	_, ok := tx.Statement.ConnPool.(gorm.TxCommitter)
	return ok
}

// Tables returns the names of the ledger's tables, in a new slice on each call.
func Tables() []string {
	return []string{
		itemRow{}.TableName(),
		unitOriginRow{}.TableName(),
		eventRow{}.TableName(),
		constraintRow{}.TableName(),
		holdRow{}.TableName(),
		planVersionRow{}.TableName(),
		submissionRow{}.TableName(),
		decisionRow{}.TableName(),
		pendingRow{}.TableName(),
		pendingNoteRow{}.TableName(),
		correctionRow{}.TableName(),
	}
}
