// Package migrations holds the schema of reconcile's tables, one directory
// per database dialect.
package migrations

import "embed"

// FS holds the migration files of reconcile's tables under one directory per
// dialect, as db.Migrations expects them.
//
//go:embed sqlite
var FS embed.FS
