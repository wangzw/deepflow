package store

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// The record methods take the rows of another table, such as a unit's origins
// or an event's corrections, in position order. A CreatedAt field turns off
// GORM's creation time, which would read the clock for a zero value.

type itemRow struct {
	tenant.Model
	ID                ids.ItemID `gorm:"primaryKey"`
	Kind              ledger.ItemKind
	ProjectID         ids.ProjectID
	ParentID          ids.ItemID
	Title             string
	CreatedAt         time.Time         `gorm:"autoCreateTime:false"`
	CreatedBy         ledger.Registrant `gorm:"serializer:json"`
	OriginRequirement ids.RequirementID
	OriginReport      ids.ReportID
	Scope             string
	DoneCriteria      string
	TargetBranch      string
	Interfaces        string
	Priority          ledger.Priority
	Urgent            bool
	Theme             bool
	Fix               bool
	IntroducedUnknown string
	Number            string
}

func (itemRow) TableName() string { return "ledger_items" }

type unitOriginRow struct {
	tenant.Model
	UnitID            ids.ItemID `gorm:"primaryKey"`
	Position          int        `gorm:"primaryKey"`
	IntroducingUnitID ids.ItemID
}

func (unitOriginRow) TableName() string { return "ledger_unit_origins" }

type eventRow struct {
	tenant.Model
	ID            ids.EventID `gorm:"primaryKey"`
	ItemID        ids.ItemID
	Seq           int
	Kind          ledger.EventKind
	Payload       string
	Size          *ledger.ChangeSize `gorm:"serializer:json"`
	Reason        string
	CauseKind     ledger.CauseKind
	CauseEvent    ids.EventID
	CauseDecision ids.DecisionID
	CausePending  ids.PendingID
	CauseRun      ids.RunID
	CauseReport   int64
	CauseControl  string
	By            ledger.Registrant `gorm:"serializer:json"`
	At            time.Time
	Deleted       removal `gorm:"embedded;embeddedPrefix:deleted_"`
}

func (eventRow) TableName() string { return "ledger_events" }

type constraintRow struct {
	tenant.Model
	Seq           int64 `gorm:"primaryKey"`
	Kind          ledger.ConstraintKind
	WaitingID     ids.ItemID
	CounterpartID ids.ItemID
	Until         ledger.Until
	Blocks        ledger.Blocks
	ProjectID     ids.ProjectID
	Reason        string
	RegisteredAt  time.Time
	RegisteredBy  ledger.Registrant `gorm:"serializer:json"`
	Removed       removal           `gorm:"embedded;embeddedPrefix:removed_"`
}

func (constraintRow) TableName() string { return "ledger_constraints" }

type holdRow struct {
	tenant.Model
	ID              ids.HoldID `gorm:"primaryKey"`
	ItemID          ids.ItemID
	ProjectID       ids.ProjectID
	Reason          string
	Detail          string
	CounterpartID   ids.ItemID
	AwaitingPending ids.PendingID
	AwaitingChange  string
	PlacedAt        time.Time
	PlacedBy        ledger.Registrant `gorm:"serializer:json"`
	Released        removal           `gorm:"embedded;embeddedPrefix:released_"`
}

func (holdRow) TableName() string { return "ledger_holds" }

type planVersionRow struct {
	tenant.Model
	ItemID        ids.ItemID `gorm:"primaryKey"`
	Version       int        `gorm:"primaryKey"`
	CopyPath      string
	Digest        string
	NeedsWorktree bool
	ChangesCode   bool
	Credentials   []string `gorm:"serializer:json"`
	RegisteredAt  time.Time
	RegisteredBy  ledger.Registrant `gorm:"serializer:json"`
}

func (planVersionRow) TableName() string { return "ledger_plan_versions" }

type submissionRow struct {
	tenant.Model
	ID           ids.SubmissionID `gorm:"primaryKey"`
	UnitID       ids.ItemID
	PlanVersion  int
	CommitsBase  ledger.Commit
	CommitsTip   ledger.Commit
	Evidence     *ledger.Artifact   `gorm:"serializer:json"`
	Report       *ledger.Artifact   `gorm:"serializer:json"`
	Export       *ledger.Artifact   `gorm:"serializer:json"`
	Size         *ledger.ChangeSize `gorm:"serializer:json"`
	RegisteredAt time.Time
	RegisteredBy ledger.Registrant `gorm:"serializer:json"`
}

func (submissionRow) TableName() string { return "ledger_submissions" }

type decisionRow struct {
	tenant.Model
	ID             ids.DecisionID `gorm:"primaryKey"`
	ProjectID      ids.ProjectID
	ItemID         ids.ItemID
	Source         ledger.DecisionSource
	Question       string
	Options        []string `gorm:"serializer:json"`
	Choice         string
	Rationale      string
	Undo           string
	Basis          *ledger.Basis `gorm:"serializer:json"`
	RejectedIssues []string      `gorm:"serializer:json"`
	RegisteredAt   time.Time
	By             ledger.By `gorm:"serializer:json"`
	RegisteredRun  ids.RunID
}

func (decisionRow) TableName() string { return "ledger_decisions" }

type pendingRow struct {
	tenant.Model
	ID             ids.PendingID `gorm:"primaryKey"`
	ProjectID      ids.ProjectID
	ItemID         ids.ItemID
	TargetBranch   string
	Credential     string
	ReportID       ids.ReportID
	Kind           ledger.PendingKind
	Raiser         ids.RunID
	Stops          ledger.PendingStops
	Question       string
	Background     string
	Options        []string `gorm:"serializer:json"`
	Recommendation string
	AnsweredAt     *time.Time
	AnswerText     string
	AnswerBy       *ledger.Registrant `gorm:"serializer:json"`
	Withdrawn      removal            `gorm:"embedded;embeddedPrefix:withdrawn_"`
	RaisedAt       time.Time
	By             ledger.By `gorm:"serializer:json"`
}

func (pendingRow) TableName() string { return "ledger_pendings" }

type pendingNoteRow struct {
	tenant.Model
	PendingID ids.PendingID `gorm:"primaryKey"`
	Position  int           `gorm:"primaryKey"`
	At        time.Time
	Text      string
}

func (pendingNoteRow) TableName() string { return "ledger_pending_notes" }

// correctionTarget is the kind of record a correction changes.
type correctionTarget string

const (
	targetEvent    correctionTarget = "event"
	targetDecision correctionTarget = "decision"
)

type correctionRow struct {
	tenant.Model
	TargetKind  correctionTarget `gorm:"primaryKey"`
	TargetID    string           `gorm:"primaryKey"`
	Position    int              `gorm:"primaryKey"`
	ItemID      ids.ItemID
	At          time.Time
	By          ledger.Registrant `gorm:"serializer:json"`
	Reason      string
	EventFix    *ledger.EventFix    `gorm:"serializer:json"`
	DecisionFix *ledger.DecisionFix `gorm:"serializer:json"`
}

func (correctionRow) TableName() string { return "ledger_corrections" }

// removal is the columns of a removal, a release, a withdrawal or a deletion:
// NULL and empty when there is none.
type removal struct {
	At     *time.Time
	By     *ledger.Registrant `gorm:"serializer:json"`
	Reason string
}

func newRemoval(r *ledger.Removal) removal {
	if r == nil || r.At.IsZero() {
		return removal{}
	}
	at, by := r.At, r.By
	return removal{At: &at, By: &by, Reason: r.Reason}
}

func (c removal) record() *ledger.Removal {
	if c.At == nil {
		return nil
	}
	r := &ledger.Removal{At: *c.At, Reason: c.Reason}
	if c.By != nil {
		r.By = *c.By
	}
	return r
}

// newItemRows maps an item to its row and, for a unit introduced by units, to
// the origin rows of those units. An item without exactly the part of its kind
// and IntroducedBy with both Units and Unknown set are refused.
func newItemRows(r ledger.ItemRecord) (itemRow, []unitOriginRow, error) {
	row := itemRow{
		ID: r.ID, Kind: r.Kind, ProjectID: r.Project, ParentID: r.Parent, Title: r.Title,
		CreatedAt: r.CreatedAt, CreatedBy: r.CreatedBy,
	}
	var origins []unitOriginRow
	switch {
	case r.Kind == ledger.ItemTask && r.Task != nil && r.Unit == nil && r.WorkItem == nil:
		t := r.Task
		row.OriginRequirement, row.OriginReport = t.Origin.Requirement, t.Origin.Report
		row.Scope, row.DoneCriteria, row.TargetBranch, row.Interfaces = t.Scope, t.DoneCriteria, t.TargetBranch, t.Interfaces
	case r.Kind == ledger.ItemUnit && r.Unit != nil && r.Task == nil && r.WorkItem == nil:
		u := r.Unit
		row.Priority, row.Urgent, row.Theme, row.Fix = u.Priority, u.Urgent, u.Theme, u.Fix
		if by := u.IntroducedBy; by != nil {
			if len(by.Units) > 0 && by.Unknown != "" {
				return itemRow{}, nil, fmt.Errorf("%w: unit %s is introduced both by units and by an unknown reason", ErrInvalid, r.ID)
			}
			row.IntroducedUnknown = by.Unknown
			for i, unit := range by.Units {
				origins = append(origins, unitOriginRow{UnitID: r.ID, Position: i + 1, IntroducingUnitID: unit})
			}
		}
	case r.Kind == ledger.ItemWorkItem && r.WorkItem != nil && r.Task == nil && r.Unit == nil:
		row.Number = r.WorkItem.Number
	default:
		return itemRow{}, nil, fmt.Errorf("%w: item %s of kind %q does not have exactly the part of its kind", ErrInvalid, r.ID, r.Kind)
	}
	return row, origins, nil
}

// record maps the row and, for a unit, its origin rows back to the item. A unit
// with neither origins nor an unknown reason has IntroducedBy nil.
func (r itemRow) record(origins []unitOriginRow) (ledger.ItemRecord, error) {
	rec := ledger.ItemRecord{
		ID: r.ID, Kind: r.Kind, Project: r.ProjectID, Parent: r.ParentID, Title: r.Title,
		CreatedAt: r.CreatedAt, CreatedBy: r.CreatedBy,
	}
	switch r.Kind {
	case ledger.ItemTask:
		rec.Task = &ledger.TaskFields{
			Origin: ledger.Origin{Requirement: r.OriginRequirement, Report: r.OriginReport},
			Scope:  r.Scope, DoneCriteria: r.DoneCriteria, TargetBranch: r.TargetBranch, Interfaces: r.Interfaces,
		}
	case ledger.ItemUnit:
		rec.Unit = &ledger.UnitFields{Priority: r.Priority, Urgent: r.Urgent, Theme: r.Theme, Fix: r.Fix}
		if len(origins) > 0 || r.IntroducedUnknown != "" {
			by := &ledger.IntroducedBy{Unknown: r.IntroducedUnknown}
			for _, o := range origins {
				by.Units = append(by.Units, o.IntroducingUnitID)
			}
			rec.Unit.IntroducedBy = by
		}
	case ledger.ItemWorkItem:
		rec.WorkItem = &ledger.WorkItemFields{Number: r.Number}
	default:
		return ledger.ItemRecord{}, fmt.Errorf("%w: item %s has kind %q", ErrInvalid, r.ID, r.Kind)
	}
	return rec, nil
}

// newEventRow maps an event to its row. Its corrections are rows of their own
// (newCorrectionRow) and CauseDeleted is not stored. A payload that does not
// belong to the event's kind is refused.
func newEventRow(e ledger.EventRecord) (eventRow, error) {
	payload, size, err := encodePayload(e.Kind, e.Payload)
	if err != nil {
		return eventRow{}, fmt.Errorf("event %s: %w", e.ID, err)
	}
	c := e.By.Cause
	return eventRow{
		ID: e.ID, ItemID: e.Item, Seq: e.Seq, Kind: e.Kind, Payload: payload, Size: size,
		Reason: e.By.Reason, CauseKind: c.Kind, CauseEvent: c.Event, CauseDecision: c.Decision,
		CausePending: c.Pending, CauseRun: c.Run, CauseReport: c.Report, CauseControl: c.Control,
		By: e.By.Registrant, At: e.At, Deleted: newRemoval((*ledger.Removal)(e.Deleted)),
	}, nil
}

// record maps the row and its correction rows back to the event, with
// CauseDeleted false.
func (r eventRow) record(corrections []correctionRow) (ledger.EventRecord, error) {
	payload, err := decodePayload(r.Kind, r.Payload, r.Size)
	if err != nil {
		return ledger.EventRecord{}, fmt.Errorf("event %s: %w", r.ID, err)
	}
	return ledger.EventRecord{
		ID: r.ID, Item: r.ItemID, Seq: r.Seq, Kind: r.Kind, Payload: payload,
		By: ledger.By{
			Registrant: r.By,
			Cause: ledger.Cause{
				Kind: r.CauseKind, Event: r.CauseEvent, Decision: r.CauseDecision, Pending: r.CausePending,
				Run: r.CauseRun, Report: r.CauseReport, Control: r.CauseControl,
			},
			Reason: r.Reason,
		},
		At: r.At, Deleted: (*ledger.Deletion)(r.Deleted.record()), Corrections: correctionRecords(corrections),
	}, nil
}

// encodePayload returns the JSON of p and, for a landed event, its size
// separately; the JSON of a landed payload has no size.
func encodePayload(kind ledger.EventKind, p ledger.Payload) (string, *ledger.ChangeSize, error) {
	if p == nil || p.Kind() != kind {
		return "", nil, fmt.Errorf("%w: payload %T does not belong to event kind %q", ErrInvalid, p, kind)
	}
	var size *ledger.ChangeSize
	if landed, ok := p.(ledger.Landed); ok {
		size, landed.Size = landed.Size, nil
		p = landed
	}
	text, err := json.Marshal(p)
	if err != nil {
		return "", nil, fmt.Errorf("encode payload of kind %q: %w", kind, err)
	}
	return string(text), size, nil
}

// decodePayload decodes text into the payload type of kind and merges size
// into a landed payload. A field the type does not have is refused, so a
// renamed field is noticed.
func decodePayload(kind ledger.EventKind, text string, size *ledger.ChangeSize) (ledger.Payload, error) {
	zero := ledger.PayloadFor(kind)
	if zero == nil {
		return nil, fmt.Errorf("%w: event kind %q", ErrInvalid, kind)
	}
	value := reflect.New(reflect.TypeOf(zero))
	decoder := json.NewDecoder(strings.NewReader(text))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(value.Interface()); err != nil {
		return nil, fmt.Errorf("decode payload of kind %q: %w", kind, err)
	}
	p, ok := value.Elem().Interface().(ledger.Payload)
	if !ok {
		return nil, fmt.Errorf("%w: payload type %T of kind %q", ErrInvalid, value.Elem().Interface(), kind)
	}
	switch v := p.(type) {
	case ledger.Landed:
		v.Size = size
		return v, nil
	case ledger.Returned:
		v.Issues = nilIfEmpty(v.Issues)
		return v, nil
	}
	return p, nil
}

// newConstraintRow maps a dependency or a wait to its row, keyed by seq, with
// the project of its waiting item.
func newConstraintRow(c ledger.ConstraintRecord, seq int64, project ids.ProjectID) constraintRow {
	return constraintRow{
		Seq: seq, Kind: c.Key.Kind, WaitingID: c.Key.Waiting, CounterpartID: c.Key.Counterpart,
		Until: c.Key.Until, Blocks: c.Key.Blocks, ProjectID: project, Reason: c.Reason,
		RegisteredAt: c.RegisteredAt, RegisteredBy: c.RegisteredBy, Removed: newRemoval(c.Removed),
	}
}

func (r constraintRow) record() ledger.ConstraintRecord {
	return ledger.ConstraintRecord{
		Key: ledger.ConstraintKey{
			Kind: r.Kind, Waiting: r.WaitingID, Counterpart: r.CounterpartID, Until: r.Until, Blocks: r.Blocks,
		},
		Reason: r.Reason, RegisteredAt: r.RegisteredAt, RegisteredBy: r.RegisteredBy, Removed: r.Removed.record(),
	}
}

// newHoldRow maps a hold to its row, with the project of the held item.
func newHoldRow(h ledger.HoldRecord, project ids.ProjectID) holdRow {
	return holdRow{
		ID: h.ID, ItemID: h.Item, ProjectID: project, Reason: h.Reason, Detail: h.Detail,
		CounterpartID: h.Counterpart, AwaitingPending: h.Awaiting.Pending, AwaitingChange: h.Awaiting.Change,
		PlacedAt: h.PlacedAt, PlacedBy: h.PlacedBy, Released: newRemoval(h.Released),
	}
}

func (r holdRow) record() ledger.HoldRecord {
	return ledger.HoldRecord{
		ID: r.ID, Item: r.ItemID, Reason: r.Reason, Detail: r.Detail, Counterpart: r.CounterpartID,
		Awaiting: ledger.HoldAwaiting{Pending: r.AwaitingPending, Change: r.AwaitingChange},
		PlacedAt: r.PlacedAt, PlacedBy: r.PlacedBy, Released: r.Released.record(),
	}
}

func newPlanVersionRow(p ledger.PlanVersionRecord) planVersionRow {
	return planVersionRow{
		ItemID: p.Item, Version: p.Version, CopyPath: p.CopyPath, Digest: p.Digest,
		NeedsWorktree: p.NeedsWorktree, ChangesCode: p.ChangesCode, Credentials: nilIfEmpty(p.Credentials),
		RegisteredAt: p.RegisteredAt, RegisteredBy: p.RegisteredBy,
	}
}

func (r planVersionRow) record() ledger.PlanVersionRecord {
	return ledger.PlanVersionRecord{
		Item: r.ItemID, Version: r.Version, CopyPath: r.CopyPath, Digest: r.Digest,
		NeedsWorktree: r.NeedsWorktree, ChangesCode: r.ChangesCode, Credentials: r.Credentials,
		RegisteredAt: r.RegisteredAt, RegisteredBy: r.RegisteredBy,
	}
}

// newSubmissionRow maps a submission to its row; Commits nil leaves both ends
// empty.
func newSubmissionRow(s ledger.SubmissionRecord) submissionRow {
	row := submissionRow{
		ID: s.ID, UnitID: s.Unit, PlanVersion: s.PlanVersion, Evidence: s.Evidence, Report: s.Report,
		Export: s.Export, Size: s.Size, RegisteredAt: s.RegisteredAt, RegisteredBy: s.RegisteredBy,
	}
	if s.Commits != nil {
		row.CommitsBase, row.CommitsTip = s.Commits.Base, s.Commits.Tip
	}
	return row
}

// record maps the row back to the submission, with Commits nil when both ends
// are empty.
func (r submissionRow) record() ledger.SubmissionRecord {
	s := ledger.SubmissionRecord{
		ID: r.ID, Unit: r.UnitID, PlanVersion: r.PlanVersion, Evidence: r.Evidence, Report: r.Report,
		Export: r.Export, Size: r.Size, RegisteredAt: r.RegisteredAt, RegisteredBy: r.RegisteredBy,
	}
	if r.CommitsBase != "" || r.CommitsTip != "" {
		s.Commits = &ledger.CommitRange{Base: r.CommitsBase, Tip: r.CommitsTip}
	}
	return s
}

// newDecisionRow maps a decision to its row; its corrections are rows of their
// own. Options keep nil apart from empty: a correction may empty them.
func newDecisionRow(d ledger.DecisionRecord) decisionRow {
	return decisionRow{
		ID: d.ID, ProjectID: d.Project, ItemID: d.Item, Source: d.Source, Question: d.Question,
		Options: d.Options, Choice: d.Choice, Rationale: d.Rationale, Undo: d.Undo, Basis: d.Basis,
		RejectedIssues: nilIfEmpty(d.RejectedIssues), RegisteredAt: d.RegisteredAt, By: d.By,
		RegisteredRun: d.By.Registrant.Run,
	}
}

// record maps the row and its correction rows back to the decision; the copy
// of the registrant's run is not read.
func (r decisionRow) record(corrections []correctionRow) ledger.DecisionRecord {
	return ledger.DecisionRecord{
		ID: r.ID, Project: r.ProjectID, Item: r.ItemID, Source: r.Source, Question: r.Question,
		Options: r.Options, Choice: r.Choice, Rationale: r.Rationale, Undo: r.Undo, Basis: r.Basis,
		RejectedIssues: r.RejectedIssues, RegisteredAt: r.RegisteredAt, By: r.By,
		Corrections: correctionRecords(corrections),
	}
}

// newPendingRow maps a pending item to its row; its notes are rows of their own
// (newPendingNoteRow).
func newPendingRow(p ledger.PendingRecord) pendingRow {
	row := pendingRow{
		ID: p.ID, ProjectID: p.Subject.Project, ItemID: p.Subject.Item, TargetBranch: p.Subject.TargetBranch,
		Credential: p.Subject.Credential, ReportID: p.Subject.Report, Kind: p.Kind, Raiser: p.Raiser,
		Stops: p.Stops, Question: p.Question, Background: p.Background, Options: nilIfEmpty(p.Options),
		Recommendation: p.Recommendation, Withdrawn: newRemoval(p.Withdrawn), RaisedAt: p.RaisedAt, By: p.By,
	}
	if a := p.Answer; a != nil && !a.At.IsZero() {
		at, by := a.At, a.By
		row.AnsweredAt, row.AnswerText, row.AnswerBy = &at, a.Text, &by
	}
	return row
}

// record maps the row and its note rows back to the pending item.
func (r pendingRow) record(notes []pendingNoteRow) ledger.PendingRecord {
	p := ledger.PendingRecord{
		ID: r.ID,
		Subject: ledger.PendingSubject{
			Project: r.ProjectID, Item: r.ItemID, TargetBranch: r.TargetBranch, Credential: r.Credential,
			Report: r.ReportID,
		},
		Kind: r.Kind, Raiser: r.Raiser, Stops: r.Stops, Question: r.Question, Background: r.Background,
		Options: r.Options, Recommendation: r.Recommendation, Withdrawn: r.Withdrawn.record(),
		RaisedAt: r.RaisedAt, By: r.By,
	}
	for _, n := range notes {
		p.Notes = append(p.Notes, n.record())
	}
	if r.AnsweredAt != nil {
		p.Answer = &ledger.PendingAnswer{At: *r.AnsweredAt, Text: r.AnswerText}
		if r.AnswerBy != nil {
			p.Answer.By = *r.AnswerBy
		}
	}
	return p
}

// newPendingNoteRow maps the note at position, from 1, of a pending item to its
// row.
func newPendingNoteRow(pending ids.PendingID, position int, n ledger.PendingNote) pendingNoteRow {
	return pendingNoteRow{PendingID: pending, Position: position, At: n.At, Text: n.Text}
}

func (r pendingNoteRow) record() ledger.PendingNote {
	return ledger.PendingNote{At: r.At, Text: r.Text}
}

// newCorrectionRow maps the correction at position, from 1, of the event or
// decision target to its row; item is the event's item and empty for a
// decision. The replaced values keep nil apart from empty.
func newCorrectionRow(
	kind correctionTarget, target string, position int, item ids.ItemID, c ledger.CorrectionRecord,
) correctionRow {
	return correctionRow{
		TargetKind: kind, TargetID: target, Position: position, ItemID: item, At: c.At, By: c.By,
		Reason: c.Reason, EventFix: c.Event, DecisionFix: c.Decision,
	}
}

func (r correctionRow) record() ledger.CorrectionRecord {
	return ledger.CorrectionRecord{At: r.At, By: r.By, Reason: r.Reason, Event: r.EventFix, Decision: r.DecisionFix}
}

// correctionRecords maps a target's correction rows to its corrections, nil
// for none.
func correctionRecords(rows []correctionRow) []ledger.CorrectionRecord {
	var out []ledger.CorrectionRecord
	for _, r := range rows {
		out = append(out, r.record())
	}
	return out
}

func nilIfEmpty[S ~[]E, E any](s S) S {
	if len(s) == 0 {
		return nil
	}
	return s
}
