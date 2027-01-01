// Package migrations holds train's database migrations, one directory per
// dialect.
package migrations

import "embed"

// FS holds the migration files of train's tables, in a subdirectory named
// after each dialect, for the db.Migrations resource train's module declares.
// An applied file never changes; a later schema change is a new file.
//
//go:embed sqlite
var FS embed.FS
