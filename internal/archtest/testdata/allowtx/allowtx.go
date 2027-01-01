// Package allowtx is a fixture for the allowance marker of the transaction rule
// of archtest. It is type-checked by the test and never built as part of the
// module.
package allowtx

import "gorm.io/gorm"

func inNonTestFile(db *gorm.DB) *gorm.DB {
	//archtest:allow-direct-tx a marker outside a test file allows nothing
	return db.Begin()
}
