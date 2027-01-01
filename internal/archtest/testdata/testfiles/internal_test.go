package testfiles

import "gorm.io/gorm"

// Handle is declared in a test file, as export_test.go files do, and used by
// the external test package.
var Handle *gorm.DB

func transaction(db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error { return nil })
}
