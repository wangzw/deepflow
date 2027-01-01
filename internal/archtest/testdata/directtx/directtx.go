// Package directtx is a fixture for the transaction rule of archtest. It is
// type-checked by the test and never built as part of the module.
package directtx

import (
	"database/sql"

	"gorm.io/gorm"
)

func transaction(db *gorm.DB) error {
	return db.Transaction(func(tx *gorm.DB) error { return nil })
}

func begin(db *gorm.DB) *gorm.DB {
	return db.Begin()
}

func methodValue(db *gorm.DB) func(...*sql.TxOptions) *gorm.DB {
	return db.Begin
}

func chained(db *gorm.DB) *gorm.DB {
	return db.Where("id = ?", 1).Begin()
}

type wrapper struct{ *gorm.DB }

func embedded(w wrapper) error {
	return w.Transaction(func(tx *gorm.DB) error { return nil })
}

func allowed(db *gorm.DB) *gorm.DB {
	return db.Where("id = ?", 1).Session(&gorm.Session{})
}

type other struct{}

func (other) Begin() error                   { return nil }
func (other) Transaction(func() error) error { return nil }

func unrelated(o other) error {
	if err := o.Begin(); err != nil {
		return err
	}
	return o.Transaction(func() error { return nil })
}
