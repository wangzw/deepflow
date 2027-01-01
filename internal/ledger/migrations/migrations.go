// Package migrations holds the ledger's database migrations, one directory per
// dialect.
package migrations

import "embed"

// FS holds the migration files of the ledger's tables, in a subdirectory named
// after each dialect, for the db.Migrations resource the ledger's module
// declares. An applied file never changes; a later schema change is a new file.
//
//go:embed sqlite
var FS embed.FS
