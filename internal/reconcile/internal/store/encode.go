package store

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

type enum interface {
	~int
	Valid() bool
	String() string
}

// text returns the stable text of e, empty for the zero value and for any
// other value that is not valid.
func text[E enum](e E) string {
	if !e.Valid() {
		return ""
	}
	return e.String()
}

// enumTexts maps the text of every valid value of E to the value. It relies
// on the valid values running from one upwards without a gap.
func enumTexts[E enum]() map[string]E {
	m := make(map[string]E)
	for e := E(1); e.Valid(); e++ {
		m[e.String()] = e
	}
	return m
}

// Looking a text up in these maps gives the zero value for a text the code
// does not know.
var (
	objectKinds     = enumTexts[reconcile.ObjectKind]()
	waitTargetKinds = enumTexts[reconcile.WaitTargetKind]()
	endClasses      = enumTexts[reconcile.EndClass]()
	endKinds        = enumTexts[reconcile.EndKind]()
	periodKinds     = enumTexts[reconcile.PeriodKind]()
	sources         = enumTexts[reconcile.Source]()
)

type objectDoc struct {
	Project string `json:"project,omitempty"`
	Kind    string `json:"kind,omitempty"`
	ID      string `json:"id,omitempty"`
}

type waitTargetDoc struct {
	Kind    string    `json:"kind,omitempty"`
	Object  objectDoc `json:"object,omitzero"`
	Pending string    `json:"pending,omitempty"`
	Until   time.Time `json:"until,omitzero"`
}

type waitFactDoc struct {
	Target waitTargetDoc `json:"target"`
	Since  time.Time     `json:"since,omitzero"`
	Detail string        `json:"detail,omitempty"`
}

type affectedDoc struct {
	Object    objectDoc     `json:"object,omitzero"`
	Waiting   []waitFactDoc `json:"waiting,omitempty"`
	Since     time.Time     `json:"since,omitzero"`
	LastError string        `json:"last_error,omitempty"`
}

type endDoc struct {
	Class   string    `json:"class,omitempty"`
	Kind    string    `json:"kind,omitempty"`
	Object  objectDoc `json:"object,omitzero"`
	Pending string    `json:"pending,omitempty"`
	Until   time.Time `json:"until,omitzero"`
	Since   time.Time `json:"since,omitzero"`
}

type waitingUnitDoc struct {
	Unit   objectDoc     `json:"unit,omitzero"`
	Direct []waitFactDoc `json:"direct,omitempty"`
	Ends   []endDoc      `json:"ends,omitempty"`
	Via    []string      `json:"via,omitempty"`
}

type findingDoc struct {
	Source        string        `json:"source,omitempty"`
	StopsDispatch bool          `json:"stops_dispatch,omitempty"`
	Affected      []affectedDoc `json:"affected,omitempty"`
}

func utc(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.UTC()
}

func encodeObject(o reconcile.Object) objectDoc {
	return objectDoc{Project: string(o.Project), Kind: text(o.Kind), ID: o.ID}
}

func (d objectDoc) object() reconcile.Object {
	return reconcile.Object{Project: ids.ProjectID(d.Project), Kind: objectKinds[d.Kind], ID: d.ID}
}

func encodeWaits(waits []reconcile.WaitFact) []waitFactDoc {
	if len(waits) == 0 {
		return nil
	}
	docs := make([]waitFactDoc, len(waits))
	for i, w := range waits {
		docs[i] = waitFactDoc{
			Target: waitTargetDoc{
				Kind:    text(w.Target.Kind),
				Object:  encodeObject(w.Target.Object),
				Pending: string(w.Target.Pending),
				Until:   utc(w.Target.Until),
			},
			Since:  utc(w.Since),
			Detail: w.Detail,
		}
	}
	return docs
}

func decodeWaits(docs []waitFactDoc) []reconcile.WaitFact {
	if len(docs) == 0 {
		return nil
	}
	waits := make([]reconcile.WaitFact, len(docs))
	for i, d := range docs {
		waits[i] = reconcile.WaitFact{
			Target: reconcile.WaitTarget{
				Kind:    waitTargetKinds[d.Target.Kind],
				Object:  d.Target.Object.object(),
				Pending: ids.PendingID(d.Target.Pending),
				Until:   utc(d.Target.Until),
			},
			Since:  utc(d.Since),
			Detail: d.Detail,
		}
	}
	return waits
}

func encodeAffectedDocs(list []reconcile.Affected) []affectedDoc {
	docs := make([]affectedDoc, len(list))
	for i, a := range list {
		docs[i] = affectedDoc{
			Object:    encodeObject(a.Object),
			Waiting:   encodeWaits(a.Waiting),
			Since:     utc(a.Since),
			LastError: a.LastError,
		}
	}
	return docs
}

func decodeAffectedDocs(docs []affectedDoc) []reconcile.Affected {
	if len(docs) == 0 {
		return nil
	}
	list := make([]reconcile.Affected, len(docs))
	for i, d := range docs {
		list[i] = reconcile.Affected{
			Object:    d.Object.object(),
			Waiting:   decodeWaits(d.Waiting),
			Since:     utc(d.Since),
			LastError: d.LastError,
		}
	}
	return list
}

func marshal(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// encodeAffected returns the text of the affected column: every entry of the
// list, a JSON array even when the list is empty.
func encodeAffected(list []reconcile.Affected) (string, error) {
	s, err := marshal(encodeAffectedDocs(list))
	if err != nil {
		return "", fmt.Errorf("encoding affected objects: %w", err)
	}
	return s, nil
}

// decodeAffected reads what encodeAffected wrote; an empty list reads as nil.
func decodeAffected(s string) ([]reconcile.Affected, error) {
	var docs []affectedDoc
	if err := json.Unmarshal([]byte(s), &docs); err != nil {
		return nil, fmt.Errorf("decoding affected objects: %w", err)
	}
	return decodeAffectedDocs(docs), nil
}

// encodeProjects returns the text of the projects column: the distinct
// non-empty projects of the affected objects as a sorted JSON array of
// strings, which a JSON table function can match one by one.
func encodeProjects(list []reconcile.Affected) (string, error) {
	projects := make([]string, 0, len(list))
	for _, a := range list {
		if p := string(a.Object.Project); p != "" {
			projects = append(projects, p)
		}
	}
	slices.Sort(projects)
	s, err := marshal(slices.Compact(projects))
	if err != nil {
		return "", fmt.Errorf("encoding projects: %w", err)
	}
	return s, nil
}

// sharedProject returns the project every affected object belongs to, empty
// when the objects belong to more than one or there are none.
func sharedProject(list []reconcile.Affected) ids.ProjectID {
	if len(list) == 0 {
		return ""
	}
	p := list[0].Object.Project
	for _, a := range list[1:] {
		if a.Object.Project != p {
			return ""
		}
	}
	return p
}

// findingRow returns the check result row of an anomaly that reconcile
// found. The Known mark is not part of it.
func findingRow(a reconcile.Anomaly) (CheckResultRow, error) {
	payload, err := marshal(findingDoc{
		Source:        text(a.Source),
		StopsDispatch: a.StopsDispatch,
		Affected:      encodeAffectedDocs(a.Affected),
	})
	if err != nil {
		return CheckResultRow{}, fmt.Errorf("encoding the finding %s: %w", a.Key, err)
	}
	since := a.Since
	return CheckResultRow{
		Kind:    resultKindAnomaly,
		Ref:     string(a.Key),
		Project: string(sharedProject(a.Affected)),
		Since:   &since,
		Payload: payload,
	}, nil
}

// finding reads the anomaly of a row that findingRow wrote.
func (r CheckResultRow) finding() (reconcile.Anomaly, error) {
	if r.Kind != resultKindAnomaly {
		return reconcile.Anomaly{}, fmt.Errorf("check result %s %s is not an anomaly", r.Kind, r.Ref)
	}
	var d findingDoc
	if err := json.Unmarshal([]byte(r.Payload), &d); err != nil {
		return reconcile.Anomaly{}, fmt.Errorf("decoding the finding %s: %w", r.Ref, err)
	}
	a := reconcile.Anomaly{
		Key:           reconcile.CauseKey(r.Ref),
		Source:        sources[d.Source],
		StopsDispatch: d.StopsDispatch,
		Affected:      decodeAffectedDocs(d.Affected),
	}
	if r.Since != nil {
		a.Since = utc(*r.Since)
	}
	return a, nil
}

// waitingUnitRow returns the check result row of a waiting unit.
func waitingUnitRow(u reconcile.WaitingUnit) (CheckResultRow, error) {
	d := waitingUnitDoc{
		Unit:   encodeObject(u.Unit),
		Direct: encodeWaits(u.Direct),
		Via:    make([]string, len(u.Via)),
	}
	for _, e := range u.Ends {
		d.Ends = append(d.Ends, endDoc{
			Class:   text(e.Class),
			Kind:    text(e.Kind),
			Object:  encodeObject(e.Object),
			Pending: string(e.Pending),
			Until:   utc(e.Until),
			Since:   utc(e.Since),
		})
	}
	for i, item := range u.Via {
		d.Via[i] = string(item)
	}
	payload, err := marshal(d)
	if err != nil {
		return CheckResultRow{}, fmt.Errorf("encoding the waiting unit %s: %w", u.Unit.ID, err)
	}
	row := CheckResultRow{
		Kind:    resultKindWaitingUnit,
		Ref:     u.Unit.ID,
		Project: string(u.Unit.Project),
		Payload: payload,
	}
	for _, w := range u.Direct {
		if row.Since == nil || w.Since.Before(*row.Since) {
			since := w.Since
			row.Since = &since
		}
	}
	return row, nil
}

// waitingUnit reads the waiting unit of a row that waitingUnitRow wrote.
func (r CheckResultRow) waitingUnit() (reconcile.WaitingUnit, error) {
	if r.Kind != resultKindWaitingUnit {
		return reconcile.WaitingUnit{}, fmt.Errorf("check result %s %s is not a waiting unit", r.Kind, r.Ref)
	}
	var d waitingUnitDoc
	if err := json.Unmarshal([]byte(r.Payload), &d); err != nil {
		return reconcile.WaitingUnit{}, fmt.Errorf("decoding the waiting unit %s: %w", r.Ref, err)
	}
	u := reconcile.WaitingUnit{Unit: d.Unit.object(), Direct: decodeWaits(d.Direct)}
	for _, e := range d.Ends {
		u.Ends = append(u.Ends, reconcile.End{
			Class:   endClasses[e.Class],
			Kind:    endKinds[e.Kind],
			Object:  e.Object.object(),
			Pending: ids.PendingID(e.Pending),
			Until:   utc(e.Until),
			Since:   utc(e.Since),
		})
	}
	for _, item := range d.Via {
		u.Via = append(u.Via, ids.ItemID(item))
	}
	return u, nil
}

// record reads the record of a row. The row's StopsDispatch and Projects
// are not part of a reconcile.Record.
func (r AnomalyRecordRow) record() (reconcile.Record, error) {
	affected, err := decodeAffected(r.Affected)
	if err != nil {
		return reconcile.Record{}, fmt.Errorf("record %d: %w", r.AppearedPos, err)
	}
	rec := reconcile.Record{
		Key:         reconcile.CauseKey(r.CauseKey),
		Source:      sources[r.Source],
		Affected:    affected,
		Since:       utc(r.Since),
		AppearedAt:  utc(r.AppearedAt),
		LastSeenAt:  utc(r.LastSeenAt),
		AppearedPos: reconcile.Position(r.AppearedPos),
	}
	if r.ClearedAt != nil {
		at := utc(*r.ClearedAt)
		rec.ClearedAt = &at
	}
	if r.ClearedPos != nil {
		rec.ClearedPos = reconcile.Position(*r.ClearedPos)
	}
	if r.KnownReason != nil && r.KnownAt != nil {
		rec.Known = &reconcile.Known{Reason: *r.KnownReason, At: utc(*r.KnownAt)}
	}
	return rec, nil
}

// newExcludedPeriodRow returns the row of a period; the scope of the whole
// service is three empty scope columns.
func newExcludedPeriodRow(p reconcile.Period) ExcludedPeriodRow {
	scope := encodeObject(p.Scope)
	row := ExcludedPeriodRow{
		Kind:         text(p.Kind),
		ScopeProject: scope.Project,
		ScopeKind:    scope.Kind,
		ScopeID:      scope.ID,
		StartAt:      p.Start,
	}
	if p.End != nil {
		end := *p.End
		row.EndAt = &end
	}
	return row
}

// period reads the period of a row.
func (r ExcludedPeriodRow) period() reconcile.Period {
	p := reconcile.Period{
		Kind:  periodKinds[r.Kind],
		Scope: objectDoc{Project: r.ScopeProject, Kind: r.ScopeKind, ID: r.ScopeID}.object(),
		Start: utc(r.StartAt),
	}
	if r.EndAt != nil {
		end := utc(*r.EndAt)
		p.End = &end
	}
	return p
}
