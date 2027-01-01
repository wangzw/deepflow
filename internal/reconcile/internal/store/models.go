// Package store keeps reconcile's anomaly records, the stored part of a
// check and the excluded periods of each tenant, and answers reconcile's read
// interface from them.
package store

import (
	"time"

	"github.com/vislake/speed/pkg/tenant"
)

// The kinds of row in reconcile_check_results.
const (
	resultKindAnomaly     = "anomaly"
	resultKindWaitingUnit = "waiting-unit"
)

// AnomalyRecordRow is a row of reconcile_anomaly_records: one appearance of
// an anomaly.
type AnomalyRecordRow struct {
	tenant.Model
	// AppearedPos is the position of the appearance; it identifies the row
	// within the tenant.
	AppearedPos uint64 `gorm:"column:appeared_pos;primaryKey"`
	// CauseKey is the text of the cause key.
	CauseKey string `gorm:"column:cause_key;not null"`
	// Source is the stable text of the reconcile.Source.
	Source string `gorm:"column:source;not null"`
	// StopsDispatch says whether the anomaly stops dispatch.
	StopsDispatch bool `gorm:"column:stops_dispatch;not null"`
	// Affected is the complete list of affected objects as encodeAffected
	// writes it.
	Affected string `gorm:"column:affected;not null"`
	// Projects is the JSON array of the distinct projects of Affected, as
	// encodeProjects writes it.
	Projects string `gorm:"column:projects;not null"`
	// Since is the anomaly's Since.
	Since time.Time `gorm:"column:since;not null"`
	// AppearedAt and LastSeenAt are the times of the checks that first and
	// last saw the anomaly.
	AppearedAt time.Time `gorm:"column:appeared_at;not null"`
	LastSeenAt time.Time `gorm:"column:last_seen_at;not null"`
	// ClearedAt and ClearedPos are nil while the anomaly is present.
	ClearedAt  *time.Time `gorm:"column:cleared_at"`
	ClearedPos *uint64    `gorm:"column:cleared_pos"`
	// KnownReason and KnownAt are nil while the anomaly is not known.
	KnownReason *string    `gorm:"column:known_reason"`
	KnownAt     *time.Time `gorm:"column:known_at"`
}

// TableName returns the table of the row.
func (AnomalyRecordRow) TableName() string { return "reconcile_anomaly_records" }

// CheckResultRow is a row of reconcile_check_results: one anomaly or one
// waiting unit that the last successful check found.
type CheckResultRow struct {
	tenant.Model
	// Kind is "anomaly" or "waiting-unit".
	Kind string `gorm:"column:kind;primaryKey"`
	// Ref is the cause key of an anomaly or the item id of a waiting unit.
	Ref string `gorm:"column:ref;primaryKey"`
	// Project is the project of a waiting unit, or the one project every
	// affected object of an anomaly belongs to and empty otherwise.
	Project string `gorm:"column:project;not null"`
	// Since is the anomaly's Since, or the earliest Since of a waiting
	// unit's direct waits and nil when it has none.
	Since *time.Time `gorm:"column:since"`
	// Payload is the JSON of the rest of the value.
	Payload string `gorm:"column:payload;not null"`
}

// TableName returns the table of the row.
func (CheckResultRow) TableName() string { return "reconcile_check_results" }

// CheckStateRow is the row of reconcile_check_state of one tenant.
type CheckStateRow struct {
	tenant.Model
	// CheckedAt is the time of the last successful check, nil before the
	// first.
	CheckedAt *time.Time `gorm:"column:checked_at"`
	// AliveAt is the last recorded instant the service was alive, nil before
	// the first.
	AliveAt *time.Time `gorm:"column:alive_at"`
	// LastPos is the last position given out, zero before the first.
	LastPos uint64 `gorm:"column:last_pos;not null"`
}

// TableName returns the table of the row.
func (CheckStateRow) TableName() string { return "reconcile_check_state" }

// ExcludedPeriodRow is a row of reconcile_excluded_periods: one excluded
// period, whose scope is the three scope columns.
type ExcludedPeriodRow struct {
	tenant.Model
	// Kind is the stable text of the reconcile.PeriodKind.
	Kind string `gorm:"column:kind;primaryKey"`
	// ScopeProject, ScopeKind and ScopeID are the project, the stable text of
	// the object kind and the id of the scope; all three are empty for the
	// whole service.
	ScopeProject string `gorm:"column:scope_project;primaryKey"`
	ScopeKind    string `gorm:"column:scope_kind;primaryKey"`
	ScopeID      string `gorm:"column:scope_id;primaryKey"`
	// StartAt is the start of the period.
	StartAt time.Time `gorm:"column:start_at;primaryKey"`
	// EndAt is nil while the period is open.
	EndAt *time.Time `gorm:"column:end_at"`
}

// TableName returns the table of the row.
func (ExcludedPeriodRow) TableName() string { return "reconcile_excluded_periods" }
