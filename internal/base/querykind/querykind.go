// Package querykind defines the query kinds that modules register with
// intake's read-only query tools.
//
// A kind exposes one family of records through List and Get. The caller
// passes its read-only transaction as tx; tx is nil only for a kind whose
// descriptor sets OwnTransaction, which then opens its own. ctx carries the
// tenant. A module delivers its kinds as the Source capability, and the
// assembly collects them.
package querykind

import (
	"context"
	"errors"
	"time"

	"gorm.io/gorm"
)

// Kind is one queryable family of records.
type Kind interface {
	// Descriptor describes the kind. It is constant for the life of the kind.
	Descriptor() Descriptor

	// List returns one page of summaries that match req.Filter. A filter key,
	// value or cursor the kind does not accept is reported as ErrInvalidFilter.
	List(ctx context.Context, tx *gorm.DB, req ListRequest) (Page, error)

	// Get returns the full record under id, or ErrNotFound.
	Get(ctx context.Context, tx *gorm.DB, id string) (Record, error)
}

// Source is the capability by which a module delivers its kinds.
type Source interface {
	Kinds() []Kind
}

// Descriptor describes a kind to intake and to its callers.
type Descriptor struct {
	// Name is "<Module>.<kind>", lowercase.
	Name string
	// Module is the registering module's ModuleName.
	Module      string
	Description string
	Fields      []Field
	Filters     []Filter
	// Tables lists the module's own tables the kind covers; each starts with
	// "<Module>_". It is empty for a kind without a deepflow table.
	Tables []string
	// OwnTransaction marks a kind that must not run in the caller's
	// transaction.
	OwnTransaction bool
}

// Field is one field of a full record.
type Field struct {
	Name        string
	Type        FieldType
	Description string
}

// Filter is one key the kind accepts in ListRequest.Filter.
type Filter struct {
	Name        string
	Type        FieldType
	Description string
	// Values enumerates the allowed values of a string filter when set.
	Values []string
	// Multiple allows a JSON array of the filter's type.
	Multiple bool
}

// FieldType is the type of a field or filter.
type FieldType string

// The field types. Filters use only the scalar types: FieldString,
// FieldInteger, FieldBoolean, FieldTime and FieldID.
const (
	FieldString  FieldType = "string"
	FieldText    FieldType = "text"
	FieldInteger FieldType = "integer"
	FieldBoolean FieldType = "boolean"
	FieldTime    FieldType = "time"
	FieldID      FieldType = "id"
	FieldList    FieldType = "list"
	FieldObject  FieldType = "object"
)

// ListRequest selects one page of a kind.
type ListRequest struct {
	// Filter is the JSON-decoded filter object.
	Filter map[string]any
	// Cursor is the position a previous page returned, empty for the first.
	Cursor string
	// Limit is positive and set by intake.
	Limit int
}

// Page is one page of summaries.
type Page struct {
	// Items holds at most Limit summaries.
	Items []Summary
	// Total counts every match.
	Total int
	// Next is empty on the last page.
	Next string
}

// Summary is the short form of a record.
type Summary struct {
	ID, Title, Status string
	Time              time.Time
}

// Record is a full record. Keys are declared field names and values are
// JSON-encodable.
type Record map[string]any

// Errors matched with errors.Is. Any other error from List or Get is a module
// failure.
var (
	// ErrNotFound means Get found nothing under the id.
	ErrNotFound = errors.New("querykind: not found")
	// ErrUnknownKind means the registry has no such kind.
	ErrUnknownKind = errors.New("querykind: unknown kind")
	// ErrInvalidFilter means a filter key, value or cursor is not accepted.
	ErrInvalidFilter = errors.New("querykind: invalid filter")
)
