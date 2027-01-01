package model

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Store loads and persists the ledger's records. It applies no ledger rule and
// derives nothing.
type Store interface {
	// Load returns the records the scope names.
	Load(ctx context.Context, tx *gorm.DB, s Scope) (*Book, error)
	// Persist inserts and updates the rows of w.
	Persist(ctx context.Context, tx *gorm.DB, w Writes) error
}

// Projects is the ledger's narrow port to the module that registers projects.
type Projects interface {
	// Registered reports whether the project was ever registered.
	Registered(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (bool, error)
}
