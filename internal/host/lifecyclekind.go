package host

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// ModuleName is host's name in the architecture.
const ModuleName = "host"

const lifecycleKindName = ModuleName + ".lifecycle"

// lifecycleKind is the query kind over LifecycleTable.
type lifecycleKind struct {
	handle *gorm.DB
}

// NewLifecycleKind returns the query kind "host.lifecycle" over the service
// start and stop records of the context's tenant, newest first. handle is
// used only when a call gets no transaction.
func NewLifecycleKind(handle *gorm.DB) querykind.Kind {
	return &lifecycleKind{handle: handle}
}

func (*lifecycleKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        lifecycleKindName,
		Module:      ModuleName,
		Description: "Start and normal-stop records of the service, newest first.",
		Tables:      []string{LifecycleTable},
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "Identifier of the record."},
			{Name: "kind", Type: querykind.FieldString, Description: "start or stop."},
			{Name: "recorded_at", Type: querykind.FieldTime, Description: "When the service recorded it."},
			{Name: "version", Type: querykind.FieldString, Description: "Version of the running service."},
		},
		Filters: []querykind.Filter{
			{Name: "kind", Type: querykind.FieldString, Description: "Kind of record.", Values: []string{string(LifecycleStart), string(LifecycleStop)}},
			{Name: "from", Type: querykind.FieldTime, Description: "Records at or after this time."},
			{Name: "to", Type: querykind.FieldTime, Description: "Records before this time."},
		},
	}
}

func (k *lifecycleKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	var after *lifecycleCursor
	if req.Cursor != "" {
		c, err := decodeLifecycleCursor(req.Cursor)
		if err != nil {
			return querykind.Page{}, err
		}
		after = &c
	}
	filtered := func(q *gorm.DB) *gorm.DB {
		if kind, ok := req.Filter["kind"].(string); ok {
			q = q.Where("kind = ?", kind)
		}
		if from, ok := lifecycleFilterTime(req.Filter, "from"); ok {
			q = q.Where("recorded_at >= ?", from)
		}
		if to, ok := lifecycleFilterTime(req.Filter, "to"); ok {
			q = q.Where("recorded_at < ?", to)
		}
		return q
	}
	var page querykind.Page
	err := dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		var total int64
		if err := filtered(tx.Model(&LifecycleRecord{})).Count(&total).Error; err != nil {
			return fmt.Errorf("host: counting lifecycle records: %w", err)
		}
		page.Total = int(total)
		q := filtered(tx.Model(&LifecycleRecord{}))
		if after != nil {
			q = q.Where("recorded_at < ? OR (recorded_at = ? AND id < ?)", after.at, after.at, after.id)
		}
		var rows []LifecycleRecord
		if err := q.Order("recorded_at DESC, id DESC").Limit(req.Limit + 1).Find(&rows).Error; err != nil {
			return fmt.Errorf("host: listing lifecycle records: %w", err)
		}
		if len(rows) > req.Limit {
			rows = rows[:req.Limit]
			last := rows[len(rows)-1]
			page.Next = encodeLifecycleCursor(lifecycleCursor{at: last.RecordedAt.UTC(), id: last.ID})
		}
		for _, r := range rows {
			page.Items = append(page.Items, querykind.Summary{
				ID:     r.ID,
				Title:  string(r.Kind) + " " + r.Version,
				Status: string(r.Kind),
				Time:   r.RecordedAt,
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k *lifecycleKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	var row LifecycleRecord
	err := dbtx.ReadOnly(ctx, k.handle, tx, func(tx *gorm.DB) error {
		return tx.Where("id = ?", id).Take(&row).Error
	})
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, fmt.Errorf("%w: lifecycle record %q", querykind.ErrNotFound, id)
	}
	if err != nil {
		return nil, fmt.Errorf("host: reading lifecycle record %q: %w", id, err)
	}
	return querykind.Record{
		"id":          row.ID,
		"kind":        string(row.Kind),
		"recorded_at": row.RecordedAt.UTC().Format(time.RFC3339Nano),
		"version":     row.Version,
	}, nil
}

// lifecycleFilterTime returns the UTC time of a filter CheckFilter accepted.
func lifecycleFilterTime(filter map[string]any, key string) (time.Time, bool) {
	s, ok := filter[key].(string)
	if !ok {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// lifecycleCursor is the keyset position of the last row of a page.
type lifecycleCursor struct {
	at time.Time
	id string
}

func encodeLifecycleCursor(c lifecycleCursor) string {
	return base64.RawURLEncoding.EncodeToString([]byte(c.at.Format(time.RFC3339Nano) + "\n" + c.id))
}

func decodeLifecycleCursor(text string) (lifecycleCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(text)
	if err != nil {
		return lifecycleCursor{}, fmt.Errorf("%w: malformed cursor", querykind.ErrInvalidFilter)
	}
	stamp, id, ok := strings.Cut(string(raw), "\n")
	if !ok || id == "" {
		return lifecycleCursor{}, fmt.Errorf("%w: malformed cursor", querykind.ErrInvalidFilter)
	}
	at, err := time.Parse(time.RFC3339Nano, stamp)
	if err != nil {
		return lifecycleCursor{}, fmt.Errorf("%w: malformed cursor", querykind.ErrInvalidFilter)
	}
	return lifecycleCursor{at: at.UTC(), id: id}, nil
}
