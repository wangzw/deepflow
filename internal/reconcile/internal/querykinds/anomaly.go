package querykinds

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

const (
	anomalyKindName = reconcile.ModuleName + ".anomaly"
	anomalyTable    = "reconcile_anomaly_records"
	// waitingPerObject bounds the waits listed under one affected object.
	waitingPerObject = 20
)

var anomalyRules = map[string]filterRule{
	"project":        anyID[ids.ProjectID]("EXISTS (SELECT 1 FROM json_each(reconcile_anomaly_records.projects) WHERE json_each.value IN ?)"),
	"key":            anyOf("cause_key IN ?"),
	"present":        whether("cleared_pos IS NULL", "cleared_pos IS NOT NULL"),
	"known":          whether("known_at IS NOT NULL", "known_at IS NULL"),
	"source":         anyOf("source IN ?"),
	"stops_dispatch": whether("stops_dispatch = 1", "stops_dispatch = 0"),
}

// anomalyKind is the query kind over the anomaly records, newest appearance
// first.
type anomalyKind struct{}

func (anomalyKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        anomalyKindName,
		Module:      reconcile.ModuleName,
		Description: "Anomalies that reconcile or the engine found, present and cleared, newest appearance first, with the known mark and its reason. Only stored records are listed; an engine stall the last check has not seen has no record yet.",
		Tables:      []string{anomalyTable},
		Fields: []querykind.Field{
			{Name: "position", Type: querykind.FieldInteger, Description: "Position of the appearance; identifies the record."},
			{Name: "key", Type: querykind.FieldString, Description: "Cause key of the anomaly."},
			{Name: "source", Type: querykind.FieldString, Description: "Who found it: " + joinValues(enumValues[reconcile.Source]()) + "."},
			{Name: "stops_dispatch", Type: querykind.FieldBoolean, Description: "Whether the anomaly stops dispatch."},
			{Name: "present", Type: querykind.FieldBoolean, Description: "True while the anomaly has not cleared."},
			{Name: "since", Type: querykind.FieldTime, Description: "Since when the situation has lasted."},
			{Name: "appeared_at", Type: querykind.FieldTime, Description: "Time of the check that first saw it."},
			{Name: "last_seen_at", Type: querykind.FieldTime, Description: "Time of the check that last saw it."},
			{Name: "cleared_at", Type: querykind.FieldTime, Description: "When it cleared; null while present."},
			{Name: "cleared_position", Type: querykind.FieldInteger, Description: "Position of the clearing; null while present."},
			{Name: "known", Type: querykind.FieldBoolean, Description: "Whether a user marked it known."},
			{Name: "known_reason", Type: querykind.FieldText, Description: "The user's reason for the known mark; null when not known."},
			{Name: "known_at", Type: querykind.FieldTime, Description: "When it was marked known; null when not known."},
			{Name: "affected_total", Type: querykind.FieldInteger, Description: "Number of affected objects."},
			{Name: "affected", Type: querykind.FieldList, Description: "Affected objects (project, kind, id, since, last_error, waiting, waiting_total), cut to a size budget from the end; affected_total counts all."},
			{Name: "affected_json", Type: querykind.FieldText, Description: "The complete affected list as JSON text."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "Records with an affected object of the project.", Multiple: true},
			{Name: "key", Type: querykind.FieldString, Description: "Exact cause key."},
			{Name: "present", Type: querykind.FieldBoolean, Description: "True for records not cleared, false for cleared ones."},
			{Name: "known", Type: querykind.FieldBoolean, Description: "True for records marked known."},
			{Name: "source", Type: querykind.FieldString, Description: "Who found the anomaly.", Values: enumValues[reconcile.Source](), Multiple: true},
			{Name: "stops_dispatch", Type: querykind.FieldBoolean, Description: "Whether the anomaly stops dispatch."},
		},
	}
}

func (k anomalyKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	keys, err := decodeCursor(anomalyKindName, req.Cursor, 1)
	if err != nil {
		return querykind.Page{}, err
	}
	var after uint64
	if keys != nil {
		if after, err = strconv.ParseUint(keys[0], 10, 64); err != nil {
			return querykind.Page{}, fmt.Errorf("%w: the cursor was not given by %s", querykind.ErrInvalidFilter, anomalyKindName)
		}
	}
	filtered := func() (*gorm.DB, error) {
		return applyFilter(tx.WithContext(ctx).Model(&store.AnomalyRecordRow{}), req.Filter, anomalyRules)
	}
	q, err := filtered()
	if err != nil {
		return querykind.Page{}, err
	}
	var total int64
	if err = q.Count(&total).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("reconcile: counting anomaly records: %w", err)
	}
	if q, err = filtered(); err != nil {
		return querykind.Page{}, err
	}
	if keys != nil {
		q = q.Where("appeared_pos < ?", after)
	}
	var rows []store.AnomalyRecordRow
	if err = q.Order("appeared_pos DESC").Limit(req.Limit + 1).Find(&rows).Error; err != nil {
		return querykind.Page{}, fmt.Errorf("reconcile: listing anomaly records: %w", err)
	}
	page := querykind.Page{Total: int(total)}
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		page.Next = encodeCursor(anomalyKindName, strconv.FormatUint(rows[len(rows)-1].AppearedPos, 10))
	}
	for _, r := range rows {
		page.Items = append(page.Items, querykind.Summary{
			ID:     strconv.FormatUint(r.AppearedPos, 10),
			Title:  r.CauseKey,
			Status: anomalyStatus(r),
			Time:   r.AppearedAt.UTC(),
		})
	}
	return page, nil
}

func (anomalyKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	pos, err := strconv.ParseUint(id, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("%w: anomaly record %q", querykind.ErrNotFound, id)
	}
	var rows []store.AnomalyRecordRow
	if err := tx.WithContext(ctx).Where("appeared_pos = ?", pos).Limit(1).Find(&rows).Error; err != nil {
		return nil, fmt.Errorf("reconcile: reading anomaly record %d: %w", pos, err)
	}
	if len(rows) == 0 {
		return nil, fmt.Errorf("%w: anomaly record %q", querykind.ErrNotFound, id)
	}
	return anomalyRecord(rows[0])
}

// anomalyStatus is cleared, known (present and known) or present.
func anomalyStatus(r store.AnomalyRecordRow) string {
	switch {
	case r.ClearedPos != nil:
		return "cleared"
	case r.KnownAt != nil:
		return "known"
	}
	return "present"
}

// anomalyRecord returns the full record of r.
func anomalyRecord(r store.AnomalyRecordRow) (querykind.Record, error) {
	rec, err := r.Decode()
	if err != nil {
		return nil, fmt.Errorf("reconcile: decoding anomaly record %d: %w", r.AppearedPos, err)
	}
	full := make([]affectedEntry, len(rec.Affected))
	cut := make([]affectedEntry, len(rec.Affected))
	for i, a := range rec.Affected {
		full[i] = newAffectedEntry(a, false)
		cut[i] = newAffectedEntry(a, true)
	}
	fullJSON, err := json.Marshal(full)
	if err != nil {
		return nil, fmt.Errorf("reconcile: encoding the affected list of record %d: %w", r.AppearedPos, err)
	}
	kept, total, err := boundList(cut, listBudget)
	if err != nil {
		return nil, fmt.Errorf("reconcile: bounding the affected list of record %d: %w", r.AppearedPos, err)
	}
	out := querykind.Record{
		"position":         r.AppearedPos,
		"key":              string(rec.Key),
		"source":           rec.Source.String(),
		"stops_dispatch":   r.StopsDispatch,
		"present":          rec.ClearedAt == nil,
		"since":            timeText(rec.Since),
		"appeared_at":      timeText(rec.AppearedAt),
		"last_seen_at":     timeText(rec.LastSeenAt),
		"cleared_at":       nil,
		"cleared_position": nil,
		"known":            rec.Known != nil,
		"known_reason":     nil,
		"known_at":         nil,
		"affected_total":   total,
		"affected":         kept,
		"affected_json":    string(fullJSON),
	}
	if rec.ClearedAt != nil {
		out["cleared_at"] = timeText(*rec.ClearedAt)
		out["cleared_position"] = uint64(rec.ClearedPos)
	}
	if rec.Known != nil {
		out["known_reason"] = rec.Known.Reason
		out["known_at"] = timeText(rec.Known.At)
	}
	return out, nil
}

// timeText is the RFC 3339 text of t in UTC.
func timeText(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

// optTime is the text of t, or nil for the zero time.
func optTime(t time.Time) *string {
	if t.IsZero() {
		return nil
	}
	s := timeText(t)
	return &s
}

// joinValues joins texts with commas for a description.
func joinValues(texts []string) string {
	out := ""
	for i, s := range texts {
		if i > 0 {
			out += ", "
		}
		out += s
	}
	return out
}

// objectEntry is an object in a list field.
type objectEntry struct {
	Project string `json:"project"`
	Kind    string `json:"kind"`
	ID      string `json:"id"`
}

// newObjectEntry returns the entry of o, or nil for the zero object.
func newObjectEntry(o reconcile.Object) *objectEntry {
	if o == (reconcile.Object{}) {
		return nil
	}
	return &objectEntry{Project: string(o.Project), Kind: o.Kind.String(), ID: o.ID}
}

// waitEntry is one wait in a list field.
type waitEntry struct {
	Target  string       `json:"target"`
	Object  *objectEntry `json:"object"`
	Pending *string      `json:"pending"`
	Until   *string      `json:"until"`
	Since   *string      `json:"since"`
	Detail  string       `json:"detail"`
}

// newWaitEntry returns the entry of w, with its text cut when cutTexts.
func newWaitEntry(w reconcile.WaitFact, cutTexts bool) waitEntry {
	e := waitEntry{
		Target: w.Target.Kind.String(),
		Object: newObjectEntry(w.Target.Object),
		Until:  optTime(w.Target.Until),
		Since:  optTime(w.Since),
		Detail: w.Detail,
	}
	if w.Target.Pending != "" {
		p := string(w.Target.Pending)
		e.Pending = &p
	}
	if cutTexts {
		e.Detail = cutText(e.Detail, entryTextLimit)
	}
	return e
}

// affectedEntry is one affected object in a list field.
type affectedEntry struct {
	Project      string      `json:"project"`
	Kind         string      `json:"kind"`
	ID           string      `json:"id"`
	Since        *string     `json:"since"`
	LastError    string      `json:"last_error"`
	Waiting      []waitEntry `json:"waiting"`
	WaitingTotal int         `json:"waiting_total"`
}

// newAffectedEntry returns the entry of a. With cutTexts, at most
// waitingPerObject waits are listed and texts are cut; without, nothing is.
func newAffectedEntry(a reconcile.Affected, cutTexts bool) affectedEntry {
	e := affectedEntry{
		Project:      string(a.Object.Project),
		Kind:         a.Object.Kind.String(),
		ID:           a.Object.ID,
		Since:        optTime(a.Since),
		LastError:    a.LastError,
		Waiting:      []waitEntry{},
		WaitingTotal: len(a.Waiting),
	}
	waits := a.Waiting
	if cutTexts {
		e.LastError = cutText(e.LastError, entryTextLimit)
		waits = waits[:min(len(waits), waitingPerObject)]
	}
	for _, w := range waits {
		e.Waiting = append(e.Waiting, newWaitEntry(w, cutTexts))
	}
	return e
}
