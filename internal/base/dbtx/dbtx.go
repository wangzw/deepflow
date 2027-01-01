// Package dbtx lets a module's query method run in the caller's transaction or,
// when the caller gives none, in a read-only transaction of its own.
//
// A query method takes tx *gorm.DB as its second parameter, after ctx, and
// calls ReadOnly with it; nil is allowed. Several modules' queries run in one
// caller transaction read the same moment. Speed passes no transaction handle
// between callers, so passing it as the query method's parameter is this
// convention.
package dbtx

import (
	"context"
	"database/sql"
	"errors"

	"gorm.io/gorm"
)

// ErrNotTransaction reports that the tx given to ReadOnly is not inside a
// transaction.
var ErrNotTransaction = errors.New("dbtx: handle is not a transaction")

// ErrInTransaction reports that ReadOnly was given no tx but its db is already
// a transaction, where a new transaction would only be a savepoint and not
// read-only.
var ErrInTransaction = errors.New("dbtx: db is already a transaction")

// ReadOnly runs fn in the caller's transaction tx, or in a new read-only
// transaction on db when tx is nil.
//
// With tx, fn receives tx bound to ctx; ReadOnly neither commits nor rolls back,
// and a tx that is not inside a transaction is refused with ErrNotTransaction
// before fn runs. With a nil tx the transaction is committed when fn returns nil
// and rolled back when fn returns an error or panics. fn's error is returned
// unchanged; failures to begin or commit are returned as the driver reports
// them. A nil tx with a db that is itself a transaction is refused with
// ErrInTransaction before fn runs.
func ReadOnly(ctx context.Context, db *gorm.DB, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if tx != nil {
		if _, ok := tx.Statement.ConnPool.(gorm.TxCommitter); !ok {
			return ErrNotTransaction
		}
		return fn(tx.WithContext(ctx))
	}
	if _, ok := db.Statement.ConnPool.(gorm.TxCommitter); ok {
		return ErrInTransaction
	}
	return db.WithContext(ctx).Transaction(fn, &sql.TxOptions{ReadOnly: true})
}
