// Package migrations holds intake's database migrations, one directory per
// dialect.
package migrations

import "embed"

// FS holds the migration files of intake's tables, in a subdirectory named
// after each dialect, for the db.Migrations resource the module declares.
//
//go:embed sqlite
var FS embed.FS
