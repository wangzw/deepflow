package allowtx

import "gorm.io/gorm"

func allowed(db *gorm.DB) error {
	//archtest:allow-direct-tx proves that a foreign transaction is refused
	return db.Transaction(func(tx *gorm.DB) error { return nil })
}

func withoutReason(db *gorm.DB) *gorm.DB {
	//archtest:allow-direct-tx
	return db.Begin()
}

func notNextLine(db *gorm.DB) *gorm.DB {
	//archtest:allow-direct-tx the call is not on the next line

	return db.Begin()
}

func onlyNextLine(db *gorm.DB) (*gorm.DB, *gorm.DB) {
	//archtest:allow-direct-tx allows the first call only
	first := db.Begin()
	return first, db.Begin()
}
