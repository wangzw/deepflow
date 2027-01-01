// Package migrations holds external's database migrations, one directory per
// dialect.
package migrations

import (
	"embed"

	"github.com/vislake/speed/pkg/db"
)

//go:embed sqlite
var files embed.FS

// Migrations returns external's migration set, with the dialect directories at
// the root of its file system, for the db.Migrations resource the module
// declares.
func Migrations() db.Migrations {
	return db.Migrations{FS: files}
}
