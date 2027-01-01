package changeseq

import (
	"context"

	"github.com/vislake/speed/pkg/db"
)

// BumpAfterCommit registers s.Bump with speed's db.AfterCommit; it never bumps
// at once. ctx is the context db.Transact handed to its function, or one
// derived from it; pass the ctx given by the innermost db.Transact. The bump runs once, after the outermost transaction opened
// with db.Transact commits and before that Transact returns; it does not run
// when that transaction rolls back or when the db.Transact savepoint it was
// registered in rolls back.
//
// The error is db.AfterCommit's, unchanged. It wraps db.ErrNoAfterCommit when
// ctx carries no after-commit scope, that is neither the transaction of
// db.Transact nor the Pending of db.WithAfterCommit, as with
// context.Background() or a transaction opened with GORM directly. A db.Transact called on a handle
// derived with tx.Session(&gorm.Session{PrepareStmt: true}) treats the
// transaction as foreign, so BumpAfterCommit in its function returns such an
// error too. The writer returns the error so that its transaction rolls back
// and no change commits without its bump.
func BumpAfterCommit(ctx context.Context, s Seq) error {
	return db.AfterCommit(ctx, func(context.Context) { s.Bump() })
}
