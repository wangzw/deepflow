package testfiles_test

import (
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/archtest/testdata/testfiles"
)

func begin() *gorm.DB {
	return testfiles.Handle.Begin()
}
