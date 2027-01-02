package querykinds

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/flow"
)

// idField is the first field of every table kind's record.
var idField = querykind.Field{
	Name: "id", Type: querykind.FieldID, Description: "identifier for Get: the values of the table's key joined by ':'",
}

// table is a kind over one main table, declared by its parts. R is the kind's
// own row struct: it embeds tenant.Model, without which the tenant plugin does
// not scope its statements, and holds the columns the kind shows; a JSON
// column is a field of type any tagged serializer:json, which reads back the
// decoded value, nil for NULL.
type table[R any] struct {
	name        string
	description string
	// tables lists the main table first, then the child tables children reads.
	tables  []string
	fields  []querykind.Field
	filters []filter
	// key lists the columns of the main table's key, which order the pages
	// and whose values joined by ':' identify a row; only the last may hold
	// ':'.
	key []keyColumn
	// keyOf returns the values of row's key, an integer in decimal.
	keyOf func(row R) []string
	// ownID, when set, is a column of the main table that holds the row's
	// own identifier, unique in the tenant while not empty: Get accepts it
	// besides the identifier made of the key.
	ownID   string
	summary func(row R) (title, status string, at time.Time)
	// record returns row's record without the field id, which the table adds.
	record func(row R) querykind.Record
	// children, when set, adds to the record of row what Get reads from the
	// child tables.
	children func(db *gorm.DB, row R, rec querykind.Record) error
}

// keyColumn is one column of a table's key.
type keyColumn struct {
	name    string
	integer bool
}

func textKey(name string) keyColumn { return keyColumn{name: name} }

func intKey(name string) keyColumn { return keyColumn{name: name, integer: true} }

// value returns the column's value written as s, and false when the column
// holds integers and s is not one in canonical decimal form.
func (c keyColumn) value(s string) (any, bool) {
	if !c.integer {
		return s, true
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || strconv.FormatInt(n, 10) != s {
		return nil, false
	}
	return n, true
}

func (t table[R]) Descriptor() querykind.Descriptor {
	filters := make([]querykind.Filter, len(t.filters))
	for i, f := range t.filters {
		filters[i] = f.Filter
	}
	return querykind.Descriptor{
		Name:        t.name,
		Module:      flow.ModuleName,
		Description: t.description,
		Fields:      append([]querykind.Field{idField}, t.fields...),
		Filters:     filters,
		Tables:      slices.Clone(t.tables),
	}
}

func (t table[R]) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(t.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	if req.Limit <= 0 {
		return querykind.Page{}, fmt.Errorf("%w: limit %d is not positive", querykind.ErrInvalidFilter, req.Limit)
	}
	key, err := decodeCursor(t.name, req.Cursor, len(t.key))
	if err != nil {
		return querykind.Page{}, err
	}
	after, ok := t.keyValues(key)
	if !ok {
		return querykind.Page{}, invalidCursor()
	}
	db, err := scoped(ctx, tx)
	if err != nil {
		return querykind.Page{}, err
	}
	counted, err := t.selection(db, req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	var total int64
	if err = counted.Count(&total).Error; err != nil {
		return querykind.Page{}, err
	}
	q, err := t.selection(db, req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	if key != nil {
		cond, args := afterKey(t.key, after)
		q = q.Where(cond, args...)
	}
	var rows []R
	if err = q.Order(t.order()).Limit(req.Limit + 1).Find(&rows).Error; err != nil {
		return querykind.Page{}, err
	}
	next := ""
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		next = encodeCursor(t.name, t.keyOf(rows[len(rows)-1])...)
	}
	items := make([]querykind.Summary, len(rows))
	for i, r := range rows {
		title, status, at := t.summary(r)
		items[i] = querykind.Summary{ID: t.id(r), Title: title, Status: status, Time: at}
	}
	return querykind.Page{Items: items, Total: int(total), Next: next}, nil
}

func (t table[R]) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	db, err := scoped(ctx, tx)
	if err != nil {
		return nil, err
	}
	q := t.from(db)
	if t.ownID != "" && id != "" && !strings.Contains(id, ":") {
		q = q.Where(t.ownID+" = ?", id)
	} else {
		values, ok := t.keyValues(strings.SplitN(id, ":", len(t.key)))
		if !ok {
			return nil, querykind.ErrNotFound
		}
		for i, c := range t.key {
			q = q.Where(c.name+" = ?", values[i])
		}
	}
	var rows []R
	if err = q.Limit(1).Find(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, querykind.ErrNotFound
	}
	rec := t.record(rows[0])
	rec[idField.Name] = t.id(rows[0])
	if t.children != nil {
		if err = t.children(db, rows[0], rec); err != nil {
			return nil, err
		}
	}
	return rec, nil
}

func (t table[R]) id(row R) string {
	return strings.Join(t.keyOf(row), ":")
}

// keyValues returns the values of the key columns written as texts, nil for
// no texts, and false when texts do not write a key.
func (t table[R]) keyValues(texts []string) ([]any, bool) {
	if texts == nil {
		return nil, true
	}
	if len(texts) != len(t.key) {
		return nil, false
	}
	values := make([]any, len(texts))
	for i, c := range t.key {
		v, ok := c.value(texts[i])
		if !ok {
			return nil, false
		}
		values[i] = v
	}
	return values, true
}

// from selects the main table; every call starts a new statement.
func (t table[R]) from(db *gorm.DB) *gorm.DB {
	return db.Table(t.tables[0]).Model(new(R))
}

func (t table[R]) selection(db *gorm.DB, values map[string]any) (*gorm.DB, error) {
	q := t.from(db)
	for _, f := range t.filters {
		v, ok := values[f.Name]
		if !ok {
			continue
		}
		var err error
		if q, err = f.where(q, v); err != nil {
			return nil, err
		}
	}
	return q, nil
}

func (t table[R]) order() string {
	names := make([]string, len(t.key))
	for i, c := range t.key {
		names[i] = c.name
	}
	return strings.Join(names, ", ")
}

// afterKey returns the condition that keeps the rows after the key values in
// the order of the key columns, with its arguments.
func afterKey(key []keyColumn, values []any) (string, []any) {
	terms := make([]string, len(key))
	var args []any
	for i, c := range key {
		var parts []string
		for j := range i {
			parts = append(parts, key[j].name+" = ?")
			args = append(args, values[j])
		}
		parts = append(parts, c.name+" > ?")
		args = append(args, values[i])
		terms[i] = "(" + strings.Join(parts, " AND ") + ")"
	}
	return "(" + strings.Join(terms, " OR ") + ")", args
}

// scoped returns the caller's transaction bound to ctx, so that the tenant
// plugin scopes every statement to the tenant of ctx.
func scoped(ctx context.Context, tx *gorm.DB) (*gorm.DB, error) {
	if tx == nil {
		return nil, errors.New("flow query kind: no transaction")
	}
	return tx.WithContext(ctx), nil
}

// childRows reads, in order, the rows of a child table that cond selects. C
// embeds tenant.Model as a table kind's row does.
func childRows[C any](db *gorm.DB, table, order, cond string, args ...any) ([]C, error) {
	var rows []C
	err := db.Table(table).Model(new(C)).Where(cond, args...).Order(order).Find(&rows).Error
	return rows, err
}

// timeText writes t as RFC 3339 text in UTC.
func timeText(t time.Time) string {
	return t.UTC().Format(time.RFC3339Nano)
}

// optionalTimeText writes t as RFC 3339 text in UTC, or nil for no time.
func optionalTimeText(t *time.Time) any {
	if t == nil {
		return nil
	}
	return timeText(*t)
}
