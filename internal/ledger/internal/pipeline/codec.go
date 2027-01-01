package pipeline

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/changelog"
	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// maxKeyLen is the longest key changelog.Record accepts.
const maxKeyLen = 1024

// enum is a string enumeration of package ledger.
type enum interface {
	~string
	Valid() bool
}

// wireChange is the stored form of a change: the entry's data. Keys are fixed
// here and zero fields are left out.
type wireChange struct {
	Item    string          `json:"item,omitempty"`
	Records []wireRecord    `json:"records,omitempty"`
	At      *time.Time      `json:"at,omitempty"`
	By      *wireRegistrant `json:"by,omitempty"`
	wireDetail
}

type wireRecord struct {
	Kind string `json:"kind"`
	ID   string `json:"id"`
}

type wireRegistrant struct {
	Kind    string `json:"kind"`
	Run     string `json:"run,omitempty"`
	Control string `json:"control,omitempty"`
}

type wireDetail struct {
	EventKind         string          `json:"event_kind,omitempty"`
	Fields            []string        `json:"fields,omitempty"`
	ItemBefore        *wireAttributes `json:"item_before,omitempty"`
	ItemAfter         *wireAttributes `json:"item_after,omitempty"`
	PlanVersionBefore int             `json:"plan_version_before,omitempty"`
	PlanVersionAfter  int             `json:"plan_version_after,omitempty"`
	Reason            string          `json:"reason,omitempty"`
	Counterpart       string          `json:"counterpart,omitempty"`
	HoldReason        string          `json:"hold_reason,omitempty"`
	AwaitingBefore    *wireAwaiting   `json:"awaiting_before,omitempty"`
	AwaitingAfter     *wireAwaiting   `json:"awaiting_after,omitempty"`
	Source            string          `json:"source,omitempty"`
	Constraint        *wireConstraint `json:"constraint,omitempty"`
	CausedBy          *wireEventRef   `json:"caused_by,omitempty"`
	Hold              string          `json:"hold,omitempty"`
	CounterpartStatus string          `json:"counterpart_status,omitempty"`
}

type wireAttributes struct {
	Title        string           `json:"title,omitempty"`
	Scope        string           `json:"scope,omitempty"`
	DoneCriteria string           `json:"done_criteria,omitempty"`
	Priority     string           `json:"priority,omitempty"`
	Urgent       bool             `json:"urgent,omitempty"`
	Theme        bool             `json:"theme,omitempty"`
	IntroducedBy *wireIntroduced  `json:"introduced_by,omitempty"`
	Dependencies []wireDependency `json:"dependencies,omitempty"`
}

type wireIntroduced struct {
	Units   []string `json:"units,omitempty"`
	Unknown string   `json:"unknown,omitempty"`
}

type wireDependency struct {
	On     string `json:"on"`
	Until  string `json:"until,omitempty"`
	Blocks string `json:"blocks,omitempty"`
	Reason string `json:"reason,omitempty"`
}

type wireAwaiting struct {
	Pending string `json:"pending,omitempty"`
	Change  string `json:"change,omitempty"`
}

type wireConstraint struct {
	Kind        string `json:"kind"`
	Waiting     string `json:"waiting,omitempty"`
	Counterpart string `json:"counterpart,omitempty"`
	Until       string `json:"until,omitempty"`
	Blocks      string `json:"blocks,omitempty"`
}

type wireEventRef struct {
	Item  string `json:"item,omitempty"`
	Event string `json:"event,omitempty"`
}

// changeKey returns the key of a change: "<tenant>/<project>".
func changeKey(t tenant.ID, project ids.ProjectID) (string, error) {
	if t == "" || strings.Contains(string(t), "/") {
		return "", fmt.Errorf("change key: invalid tenant %q", t)
	}
	if project == "" || strings.Contains(string(project), "/") {
		return "", fmt.Errorf("change key: invalid project %q", project)
	}
	key := string(t) + "/" + string(project)
	if len(key) > maxKeyLen {
		return "", fmt.Errorf("change key: %d bytes, over the limit of %d", len(key), maxKeyLen)
	}
	return key, nil
}

// splitChangeKey splits a key into its tenant and project.
func splitChangeKey(key string) (tenant.ID, ids.ProjectID, error) {
	t, p, ok := strings.Cut(key, "/")
	if !ok || t == "" || p == "" || strings.Contains(p, "/") {
		return "", "", fmt.Errorf("key %q is not <tenant>/<project>", key)
	}
	return tenant.ID(t), ids.ProjectID(p), nil
}

// validRegistrant reports whether r names its kind and exactly the field that
// kind uses.
func validRegistrant(r ledger.Registrant) bool {
	if !r.Kind.Valid() {
		return false
	}
	return (r.Run != "") == (r.Kind == ledger.RegistrantKindRun) &&
		(r.Control != "") == (r.Kind == ledger.RegistrantKindControl)
}

// encodeChange turns a change of tenant t into the record to append, and
// refuses a change whose record decodeChange would refuse. Number is not
// stored: it is the position Append gives.
func encodeChange(t tenant.ID, c ledger.Change) (changelog.Record, error) {
	key, err := changeKey(t, c.Project)
	if err != nil {
		return changelog.Record{}, err
	}
	if !c.Kind.Valid() {
		return changelog.Record{}, fmt.Errorf("change kind %q is invalid", c.Kind)
	}
	if !validRegistrant(c.By) {
		return changelog.Record{}, fmt.Errorf("change registrant %+v is invalid", c.By)
	}
	w := wireChange{
		Item: string(c.Item),
		By:   &wireRegistrant{Kind: string(c.By.Kind), Run: string(c.By.Run), Control: c.By.Control},
		wireDetail: wireDetail{
			EventKind:         string(c.Detail.EventKind),
			Fields:            c.Detail.Fields,
			ItemBefore:        attributesToWire(c.Detail.ItemBefore),
			ItemAfter:         attributesToWire(c.Detail.ItemAfter),
			PlanVersionBefore: c.Detail.PlanVersionBefore,
			PlanVersionAfter:  c.Detail.PlanVersionAfter,
			Reason:            c.Detail.Reason,
			Counterpart:       string(c.Detail.Counterpart),
			HoldReason:        c.Detail.HoldReason,
			AwaitingBefore:    awaitingToWire(c.Detail.AwaitingBefore),
			AwaitingAfter:     awaitingToWire(c.Detail.AwaitingAfter),
			Source:            string(c.Detail.Source),
			Hold:              string(c.Detail.Hold),
			CounterpartStatus: string(c.Detail.CounterpartStatus),
		},
	}
	for _, r := range c.Records {
		if !r.Kind.Valid() {
			return changelog.Record{}, fmt.Errorf("change record kind %q is invalid", r.Kind)
		}
		w.Records = append(w.Records, wireRecord{Kind: string(r.Kind), ID: r.ID})
	}
	if !c.At.IsZero() {
		at := c.At.UTC()
		w.At = &at
	}
	if k := c.Detail.Constraint; k != nil {
		w.Constraint = &wireConstraint{
			Kind: string(k.Kind), Waiting: string(k.Waiting), Counterpart: string(k.Counterpart),
			Until: string(k.Until), Blocks: string(k.Blocks),
		}
	}
	if e := c.Detail.CausedBy; e != nil {
		w.CausedBy = &wireEventRef{Item: string(e.Item), Event: string(e.Event)}
	}
	data, err := json.Marshal(w)
	if err != nil {
		return changelog.Record{}, fmt.Errorf("encode change: %w", err)
	}
	r := changelog.Record{Kind: string(c.Kind), Key: key, Tenant: string(t), Data: data}
	if _, err = decodeEntry(changelog.Entry{Kind: r.Kind, Key: r.Key, Tenant: r.Tenant, Data: r.Data}); err != nil {
		return changelog.Record{}, fmt.Errorf("encoded change would not decode: %w", err)
	}
	return r, nil
}

// decodeChange turns an entry of the change stream back into a change. Every
// error names the entry's position.
func decodeChange(e changelog.Entry) (ledger.Change, error) {
	c, err := decodeEntry(e)
	if err != nil {
		return ledger.Change{}, fmt.Errorf("change entry %d: %w", e.Position, err)
	}
	return c, nil
}

func decodeEntry(e changelog.Entry) (ledger.Change, error) {
	kind := ledger.ChangeKind(e.Kind)
	if !kind.Valid() {
		return ledger.Change{}, fmt.Errorf("unknown kind %q", e.Kind)
	}
	t, project, err := splitChangeKey(e.Key)
	if err != nil {
		return ledger.Change{}, err
	}
	if string(t) != e.Tenant {
		return ledger.Change{}, fmt.Errorf("key tenant %q differs from entry tenant %q", t, e.Tenant)
	}
	var w wireChange
	if err = json.Unmarshal(e.Data, &w); err != nil {
		return ledger.Change{}, fmt.Errorf("malformed data: %w", err)
	}
	c := ledger.Change{Number: e.Position, Project: project, Kind: kind, Item: ids.ItemID(w.Item)}
	if w.At != nil {
		c.At = w.At.UTC()
	}
	if w.By == nil {
		return ledger.Change{}, errors.New("no registrant")
	}
	c.By = ledger.Registrant{Kind: ledger.RegistrantKind(w.By.Kind), Run: ids.RunID(w.By.Run), Control: w.By.Control}
	if !validRegistrant(c.By) {
		return ledger.Change{}, fmt.Errorf("invalid registrant %+v", c.By)
	}
	for _, r := range w.Records {
		ref := ledger.RecordRef{Kind: ledger.RecordKind(r.Kind), ID: r.ID}
		if !ref.Kind.Valid() {
			return ledger.Change{}, fmt.Errorf("invalid record kind %q", r.Kind)
		}
		c.Records = append(c.Records, ref)
	}
	c.Detail, err = detailFromWire(w.wireDetail)
	return c, err
}

func detailFromWire(w wireDetail) (ledger.ChangeDetail, error) {
	d := ledger.ChangeDetail{
		EventKind:         ledger.EventKind(w.EventKind),
		Fields:            w.Fields,
		PlanVersionBefore: w.PlanVersionBefore,
		PlanVersionAfter:  w.PlanVersionAfter,
		Reason:            w.Reason,
		Counterpart:       ids.ItemID(w.Counterpart),
		HoldReason:        w.HoldReason,
		AwaitingBefore:    awaitingFromWire(w.AwaitingBefore),
		AwaitingAfter:     awaitingFromWire(w.AwaitingAfter),
		Source:            ledger.DecisionSource(w.Source),
		Hold:              ids.HoldID(w.Hold),
		CounterpartStatus: ledger.Status(w.CounterpartStatus),
	}
	var err error
	if d.ItemBefore, err = attributesFromWire(w.ItemBefore); err != nil {
		return d, err
	}
	if d.ItemAfter, err = attributesFromWire(w.ItemAfter); err != nil {
		return d, err
	}
	if k := w.Constraint; k != nil {
		d.Constraint = &ledger.ConstraintKey{
			Kind: ledger.ConstraintKind(k.Kind), Waiting: ids.ItemID(k.Waiting), Counterpart: ids.ItemID(k.Counterpart),
			Until: ledger.Until(k.Until), Blocks: ledger.Blocks(k.Blocks),
		}
		err = firstError(
			checkEnum("constraint kind", d.Constraint.Kind),
			checkEnum("constraint until", d.Constraint.Until),
			checkEnum("constraint blocks", d.Constraint.Blocks),
		)
	}
	if e := w.CausedBy; e != nil {
		d.CausedBy = &ledger.EventRef{Item: ids.ItemID(e.Item), Event: ids.EventID(e.Event)}
	}
	return d, firstError(
		err,
		checkEnum("event kind", d.EventKind),
		checkEnum("decision source", d.Source),
		checkEnum("counterpart status", d.CounterpartStatus),
	)
}

func attributesToWire(a *ledger.ItemAttributes) *wireAttributes {
	if a == nil {
		return nil
	}
	w := &wireAttributes{
		Title: a.Title, Scope: a.Scope, DoneCriteria: a.DoneCriteria,
		Priority: string(a.Priority), Urgent: a.Urgent, Theme: a.Theme,
	}
	if b := a.IntroducedBy; b != nil {
		w.IntroducedBy = &wireIntroduced{Unknown: b.Unknown}
		for _, u := range b.Units {
			w.IntroducedBy.Units = append(w.IntroducedBy.Units, string(u))
		}
	}
	for _, d := range a.Dependencies {
		w.Dependencies = append(w.Dependencies, wireDependency{
			On: string(d.On), Until: string(d.Until), Blocks: string(d.Blocks), Reason: d.Reason,
		})
	}
	return w
}

func attributesFromWire(w *wireAttributes) (*ledger.ItemAttributes, error) {
	if w == nil {
		return nil, nil
	}
	a := &ledger.ItemAttributes{
		Title: w.Title, Scope: w.Scope, DoneCriteria: w.DoneCriteria,
		Priority: ledger.Priority(w.Priority), Urgent: w.Urgent, Theme: w.Theme,
	}
	err := checkEnum("priority", a.Priority)
	if b := w.IntroducedBy; b != nil {
		a.IntroducedBy = &ledger.IntroducedBy{Unknown: b.Unknown}
		for _, u := range b.Units {
			a.IntroducedBy.Units = append(a.IntroducedBy.Units, ids.ItemID(u))
		}
	}
	for _, d := range w.Dependencies {
		s := ledger.DependencySpec{On: ids.ItemID(d.On), Until: ledger.Until(d.Until), Blocks: ledger.Blocks(d.Blocks), Reason: d.Reason}
		err = firstError(err, checkEnum("dependency until", s.Until), checkEnum("dependency blocks", s.Blocks))
		a.Dependencies = append(a.Dependencies, s)
	}
	return a, err
}

func awaitingToWire(a *ledger.HoldAwaiting) *wireAwaiting {
	if a == nil {
		return nil
	}
	return &wireAwaiting{Pending: string(a.Pending), Change: a.Change}
}

func awaitingFromWire(w *wireAwaiting) *ledger.HoldAwaiting {
	if w == nil {
		return nil
	}
	return &ledger.HoldAwaiting{Pending: ids.PendingID(w.Pending), Change: w.Change}
}

// checkEnum accepts the empty text, which an optional field has when unset.
func checkEnum[T enum](name string, v T) error {
	if v != "" && !v.Valid() {
		return fmt.Errorf("invalid %s %q", name, string(v))
	}
	return nil
}

func firstError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
