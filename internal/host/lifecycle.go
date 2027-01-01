package host

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"time"

	"github.com/google/uuid"
	"gorm.io/gorm"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant"
)

// LifecycleTable is the table of service start and stop records.
const LifecycleTable = "host_lifecycle_records"

// LifecycleKind says whether a record marks a start or a normal stop.
type LifecycleKind string

const (
	LifecycleStart LifecycleKind = "start"
	LifecycleStop  LifecycleKind = "stop"
)

// LifecycleRecord is one row of LifecycleTable. Rows are ordered by
// RecordedAt; ID only addresses a row.
type LifecycleRecord struct {
	tenant.Model
	ID         string
	Kind       LifecycleKind
	RecordedAt time.Time
	Version    string
}

// TableName returns LifecycleTable.
func (LifecycleRecord) TableName() string { return LifecycleTable }

//go:embed migrations
var migrationRoot embed.FS

// Migrations returns host's migration files, with the dialect directories at
// the root of the file system.
func Migrations() db.Migrations {
	sub, err := fs.Sub(migrationRoot, "migrations")
	if err != nil {
		// The embed directive makes the directory part of the build.
		panic("host: the embedded migration tree: " + err.Error())
	}
	return db.Migrations{FS: sub}
}

// RecordLifecycle writes one row of the given kind, stamped at (stored in
// UTC) and version, for every tenant of roster that is not deleted. Each row
// is one insert statement and no transaction is opened, so rows written for
// earlier tenants stay when a later insert fails. An unknown kind, an empty
// version, or no tenant to write for is an error and writes nothing.
func RecordLifecycle(ctx context.Context, handle *gorm.DB, roster tenant.Catalog, kind LifecycleKind, at time.Time, version string) error {
	if kind != LifecycleStart && kind != LifecycleStop {
		return fmt.Errorf("host: lifecycle record kind %q is neither %q nor %q", kind, LifecycleStart, LifecycleStop)
	}
	if version == "" {
		return errors.New("host: lifecycle record version is empty")
	}
	tenants, err := roster.List(ctx)
	if err != nil {
		return fmt.Errorf("host: listing the tenants for a lifecycle record: %w", err)
	}
	var targets []tenant.ID
	for _, t := range tenants {
		if t.Status != tenant.StatusDeleted {
			targets = append(targets, t.ID)
		}
	}
	if len(targets) == 0 {
		return errors.New("host: the roster has no tenant to write a lifecycle record for")
	}
	for _, id := range targets {
		entered, err := roster.EnterRegistered(ctx, id)
		if err != nil {
			return fmt.Errorf("host: entering tenant %q for a lifecycle record: %w", id, err)
		}
		recordID, err := uuid.NewV7()
		if err != nil {
			return fmt.Errorf("host: generating a lifecycle record identifier: %w", err)
		}
		row := LifecycleRecord{ID: recordID.String(), Kind: kind, RecordedAt: at.UTC(), Version: version}
		if err := handle.WithContext(entered).Create(&row).Error; err != nil {
			return fmt.Errorf("host: writing the %s record of tenant %q: %w", kind, id, err)
		}
	}
	return nil
}
