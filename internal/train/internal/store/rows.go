package store

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/tenant"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
)

// The row types are the GORM models of train's tables. A JSON column holds
// its Go type's field names, so renaming a field of a stored type needs a
// migration. A CreatedAt field turns off GORM's creation time, which would
// read the clock for a zero value.

type projectRow struct {
	tenant.Model
	ProjectID          ids.ProjectID `gorm:"primaryKey"`
	Params             *train.Params `gorm:"serializer:json"`
	PausedSince        *time.Time
	SandboxCause       train.SandboxCause
	SandboxDirectory   string
	SandboxCredentials []string `gorm:"serializer:json"`
	NextEntrySeq       int64
	NextReportNumber   train.ReportNumber
	NextSegmentNumber  int64
	NextEventSeq       int64
}

func (projectRow) TableName() string { return tableProjects }

type targetRow struct {
	tenant.Model
	ProjectID         ids.ProjectID `gorm:"primaryKey"`
	Target            string        `gorm:"primaryKey"`
	Tip               train.Commit
	TargetExists      bool
	Broken            bool
	FailingCommit     train.Commit
	LastPassingCommit train.Commit
	TipCheckRetries   int
	WaiveRefused      bool
	TipReadKey        ids.IdempotencyKey
	TipUpdates        int64
	RollbackWalk      *RollbackWalk `gorm:"serializer:json"`
	CheckUsage        int
	TipFailedChecks   []string     `gorm:"serializer:json"`
	LandedSincePass   []ids.ItemID `gorm:"serializer:json"`
	LandedWhileBroken int
	FetchedTip        train.Commit
	FetchedAgainst    train.Commit
	YieldPreparation  *YieldPreparation `gorm:"serializer:json"`
}

func (targetRow) TableName() string { return tableTargets }

type entryRow struct {
	tenant.Model
	ProjectID        ids.ProjectID `gorm:"primaryKey"`
	Seq              int64         `gorm:"primaryKey"`
	UnitID           ids.ItemID
	ApprovalID       ids.ApprovalID
	Target           string
	Urgent           bool
	Priority         train.Priority
	RangeFrom        train.Commit
	RangeTo          train.Commit
	Location         string
	State            train.EntryState
	StateSince       time.Time
	Held             bool
	HeldAt           *time.Time
	HoldYieldPending bool
	BlockingSince    *time.Time
	Fix              *FixedSegment `gorm:"serializer:json"`
	ReportNumber     train.ReportNumber
	LandAsLandedBase train.Commit
	Build            *Build `gorm:"serializer:json"`
	LocalFailures    int
	GoneReported     bool
	SubmittedAt      time.Time
	EndedAt          *time.Time
	LandedTipUpdate  int64
	RestorePending   bool
}

func (entryRow) TableName() string { return tableEntries }

type dependencyRow struct {
	tenant.Model
	ProjectID ids.ProjectID `gorm:"primaryKey"`
	EntrySeq  int64         `gorm:"primaryKey"`
	UnitID    ids.ItemID    `gorm:"primaryKey"`
	Until     train.Step
}

func (dependencyRow) TableName() string { return tableDependencies }

type segmentRow struct {
	tenant.Model
	ProjectID        ids.ProjectID `gorm:"primaryKey"`
	Number           int64         `gorm:"primaryKey"`
	EntrySeq         int64
	Target           string
	Position         int
	Base             train.Commit
	Tip              train.Commit
	Branch           string
	BranchLink       string
	State            train.SegmentState
	Urgent           bool
	CheckRequestRef  string
	CheckRequestLink string
	Retries          int
	WaiverReason     string
	WaiverBy         ids.RunID
	WaiverReport     train.ReportNumber
	WaitingForAhead  bool
	LandingKey       ids.IdempotencyKey
	CheckKey         ids.IdempotencyKey
	VoidReason       train.VoidReason
	StateTimes       StateTimes `gorm:"serializer:json"`
	BuildStartedAt   time.Time
	LandingUnknown   bool
	ChangedFiles     []string `gorm:"serializer:json"`
	PolledAt         *time.Time
	FailedChecks     []string `gorm:"serializer:json"`
	RetryDue         bool
}

func (segmentRow) TableName() string { return tableSegments }

type checkRunRow struct {
	tenant.Model
	ProjectID     ids.ProjectID `gorm:"primaryKey"`
	SegmentNumber int64         `gorm:"primaryKey"`
	Ordinal       int           `gorm:"primaryKey"`
	Name          string
	Link          string
	StartedAt     time.Time
	EndedAt       *time.Time
}

func (checkRunRow) TableName() string { return tableCheckRuns }

type reportRow struct {
	tenant.Model
	ProjectID     ids.ProjectID      `gorm:"primaryKey"`
	Number        train.ReportNumber `gorm:"primaryKey"`
	EntrySeq      int64
	SegmentNumber int64
	Kind          train.ReportKind
	Reason        train.ReportReason
	Evidence      train.Evidence `gorm:"serializer:json"`
	CanRetry      bool
	CanWaive      bool
	IssuedAt      time.Time
	StoppedNs     time.Duration
	AnswerKind    train.AnswerKind
	Answer        *ReportAnswer `gorm:"serializer:json"`
	AnsweredAt    *time.Time
	StoppedSince  *time.Time
}

func (reportRow) TableName() string { return tableReports }

type actionRow struct {
	tenant.Model
	ProjectID          ids.ProjectID      `gorm:"primaryKey"`
	Key                ids.IdempotencyKey `gorm:"primaryKey"`
	Seq                int64
	Kind               train.ActionKind
	Target             string
	EntrySeq           int64
	SegmentNumber      int64
	CommandID          ids.CommandID
	Step               string
	Payload            *string
	Result             *string
	Attempts           int
	NextTryAt          *time.Time
	FirstFailedAt      *time.Time
	BlockedClass       train.BlockedClass
	BlockedDirectory   string
	BlockedCredentials []string `gorm:"serializer:json"`
	LastError          string
	CreatedAt          time.Time `gorm:"autoCreateTime:false"`
	FinishedAt         *time.Time
}

func (actionRow) TableName() string { return tableActions }

type eventRow struct {
	tenant.Model
	ProjectID     ids.ProjectID `gorm:"primaryKey"`
	Seq           int64         `gorm:"primaryKey"`
	Kind          train.EventKind
	At            time.Time
	EntryUnit     ids.ItemID
	EntryApproval ids.ApprovalID
	EntryTarget   string
	SegmentID     train.SegmentID
	SegmentBase   train.Commit
	SegmentTip    train.Commit
	Payload       string
	EntrySeq      int64
}

func (eventRow) TableName() string { return tableEvents }

type periodRow struct {
	tenant.Model
	ProjectID ids.ProjectID `gorm:"primaryKey"`
	No        int64         `gorm:"primaryKey"`
	Target    string
	Reason    train.UnavailableReason
	StartedAt time.Time
	EndedAt   *time.Time
}

func (periodRow) TableName() string { return tablePeriods }

type baseCheckRow struct {
	tenant.Model
	ProjectID      ids.ProjectID `gorm:"primaryKey"`
	Base           train.Commit  `gorm:"primaryKey"`
	CommandDigest  string        `gorm:"primaryKey"`
	Passed         bool
	FailureSummary string
	RecordedAt     time.Time
}

func (baseCheckRow) TableName() string { return tableBaseChecks }

func newProjectRow(p ProjectRecord) projectRow {
	row := projectRow{
		ProjectID:         p.Project,
		Params:            &p.Params,
		PausedSince:       nullTime(p.PausedSince),
		NextEntrySeq:      p.Counters.NextEntrySeq,
		NextReportNumber:  p.Counters.NextReportNumber,
		NextSegmentNumber: p.Counters.NextSegmentNumber,
		NextEventSeq:      p.Counters.NextEventSeq,
	}
	if s := p.Sandbox; s != nil {
		row.SandboxCause, row.SandboxDirectory, row.SandboxCredentials = s.Cause, s.Directory, nilIfEmpty(s.Credentials)
	}
	return row
}

func (r projectRow) record() ProjectRecord {
	p := ProjectRecord{
		Project:     r.ProjectID,
		Known:       true,
		Params:      train.DefaultParams(),
		PausedSince: timeOf(r.PausedSince),
		Counters: Counters{
			NextEntrySeq:      r.NextEntrySeq,
			NextReportNumber:  r.NextReportNumber,
			NextSegmentNumber: r.NextSegmentNumber,
			NextEventSeq:      r.NextEventSeq,
		},
	}
	if r.Params != nil {
		p.Params = *r.Params
	}
	if r.SandboxCause != "" || r.SandboxDirectory != "" || len(r.SandboxCredentials) > 0 {
		p.Sandbox = &SandboxRecord{Cause: r.SandboxCause, Directory: r.SandboxDirectory, Credentials: r.SandboxCredentials}
	}
	return p
}

func newTargetRow(t TargetRecord) targetRow {
	return targetRow{
		ProjectID:         t.Project,
		Target:            t.Target,
		Tip:               t.Tip,
		TargetExists:      t.TargetExists,
		Broken:            t.Broken,
		FailingCommit:     t.FailingCommit,
		LastPassingCommit: t.LastPassingCommit,
		TipCheckRetries:   t.TipCheckRetries,
		WaiveRefused:      t.WaiveRefused,
		TipReadKey:        t.TipReadKey,
		TipUpdates:        t.TipUpdates,
		RollbackWalk:      t.RollbackWalk,
		CheckUsage:        t.CheckUsage,
		TipFailedChecks:   nilIfEmpty(t.TipFailedChecks),
		LandedSincePass:   nilIfEmpty(t.LandedSincePass),
		LandedWhileBroken: t.LandedWhileBroken,
		FetchedTip:        t.FetchedTip,
		FetchedAgainst:    t.FetchedAgainst,
		YieldPreparation:  t.YieldPreparation,
	}
}

func (r targetRow) record() TargetRecord {
	return TargetRecord{
		Project:           r.ProjectID,
		Target:            r.Target,
		Tip:               r.Tip,
		TargetExists:      r.TargetExists,
		Broken:            r.Broken,
		FailingCommit:     r.FailingCommit,
		LastPassingCommit: r.LastPassingCommit,
		TipCheckRetries:   r.TipCheckRetries,
		WaiveRefused:      r.WaiveRefused,
		TipReadKey:        r.TipReadKey,
		TipUpdates:        r.TipUpdates,
		RollbackWalk:      r.RollbackWalk,
		CheckUsage:        r.CheckUsage,
		TipFailedChecks:   r.TipFailedChecks,
		LandedSincePass:   r.LandedSincePass,
		LandedWhileBroken: r.LandedWhileBroken,
		FetchedTip:        r.FetchedTip,
		FetchedAgainst:    r.FetchedAgainst,
		YieldPreparation:  r.YieldPreparation,
	}
}

func newEntryRow(e EntryRecord) entryRow {
	return entryRow{
		ProjectID:        e.Project,
		Seq:              e.Seq,
		UnitID:           e.Unit,
		ApprovalID:       e.Approval,
		Target:           e.Target,
		Urgent:           e.Urgent,
		Priority:         e.Priority,
		RangeFrom:        e.Range.From,
		RangeTo:          e.Range.To,
		Location:         e.Location,
		State:            e.State,
		StateSince:       e.StateSince,
		Held:             e.Held,
		HeldAt:           nullTime(e.HeldAt),
		HoldYieldPending: e.HoldYieldPending,
		BlockingSince:    nullTime(e.BlockingSince),
		Fix:              e.Fix,
		ReportNumber:     e.Report,
		LandAsLandedBase: e.LandAsLandedBase,
		Build:            e.Build,
		LocalFailures:    e.LocalFailures,
		GoneReported:     e.GoneReported,
		SubmittedAt:      e.SubmittedAt,
		EndedAt:          nullTime(e.EndedAt),
		LandedTipUpdate:  e.LandedTipUpdate,
		RestorePending:   e.RestorePending,
	}
}

func newDependencyRows(e EntryRecord) []dependencyRow {
	return convertSlice(e.Dependencies, func(d train.Dependency) dependencyRow {
		return dependencyRow{ProjectID: e.Project, EntrySeq: e.Seq, UnitID: d.Unit, Until: d.Until}
	})
}

// record returns the entry without its dependencies.
func (r entryRow) record() EntryRecord {
	return EntryRecord{
		Project:          r.ProjectID,
		Seq:              r.Seq,
		Unit:             r.UnitID,
		Approval:         r.ApprovalID,
		Target:           r.Target,
		Urgent:           r.Urgent,
		Priority:         r.Priority,
		Range:            train.CommitRange{From: r.RangeFrom, To: r.RangeTo},
		Location:         r.Location,
		State:            r.State,
		StateSince:       r.StateSince,
		Held:             r.Held,
		HeldAt:           timeOf(r.HeldAt),
		HoldYieldPending: r.HoldYieldPending,
		BlockingSince:    timeOf(r.BlockingSince),
		Fix:              r.Fix,
		Report:           r.ReportNumber,
		LandAsLandedBase: r.LandAsLandedBase,
		Build:            r.Build,
		LocalFailures:    r.LocalFailures,
		GoneReported:     r.GoneReported,
		SubmittedAt:      r.SubmittedAt,
		EndedAt:          timeOf(r.EndedAt),
		LandedTipUpdate:  r.LandedTipUpdate,
		RestorePending:   r.RestorePending,
	}
}

func (r dependencyRow) dependency() train.Dependency {
	return train.Dependency{Unit: r.UnitID, Until: r.Until}
}

func newSegmentRow(s SegmentRecord) segmentRow {
	row := segmentRow{
		ProjectID:        s.Project,
		Number:           s.Number,
		EntrySeq:         s.Entry,
		Target:           s.Target,
		Position:         s.Position,
		Base:             s.Base,
		Tip:              s.Tip,
		Branch:           s.Branch,
		BranchLink:       s.BranchLink,
		State:            s.State,
		Urgent:           s.Urgent,
		CheckRequestRef:  s.CheckRequestRef,
		CheckRequestLink: s.CheckRequestLink,
		Retries:          s.Retries,
		WaiverReason:     s.WaiverReason,
		WaiverBy:         s.WaiverBy,
		WaiverReport:     s.WaiverReport,
		WaitingForAhead:  s.WaitingForAhead,
		LandingKey:       s.LandingKey,
		CheckKey:         s.CheckKey,
		VoidReason:       s.VoidReason,
		BuildStartedAt:   s.BuildStartedAt,
		LandingUnknown:   s.LandingUnknown,
		ChangedFiles:     nilIfEmpty(s.ChangedFiles),
		PolledAt:         nullTime(s.PolledAt),
		FailedChecks:     nilIfEmpty(s.FailedChecks),
		RetryDue:         s.RetryDue,
	}
	if len(s.StateTimes) > 0 {
		row.StateTimes = s.StateTimes
	}
	return row
}

// newCheckRunRows numbers the segment's check runs from 1 in their order.
func newCheckRunRows(s SegmentRecord) []checkRunRow {
	rows := make([]checkRunRow, len(s.Checks))
	for i, c := range s.Checks {
		rows[i] = checkRunRow{
			ProjectID:     s.Project,
			SegmentNumber: s.Number,
			Ordinal:       i + 1,
			Name:          c.Name,
			Link:          c.Link,
			StartedAt:     c.StartedAt,
			EndedAt:       nullTime(c.EndedAt),
		}
	}
	return rows
}

// record returns the segment without its check runs.
func (r segmentRow) record() SegmentRecord {
	return SegmentRecord{
		Project:          r.ProjectID,
		Number:           r.Number,
		Entry:            r.EntrySeq,
		Target:           r.Target,
		Position:         r.Position,
		Base:             r.Base,
		Tip:              r.Tip,
		Branch:           r.Branch,
		BranchLink:       r.BranchLink,
		State:            r.State,
		Urgent:           r.Urgent,
		CheckRequestRef:  r.CheckRequestRef,
		CheckRequestLink: r.CheckRequestLink,
		Retries:          r.Retries,
		WaiverReason:     r.WaiverReason,
		WaiverBy:         r.WaiverBy,
		WaiverReport:     r.WaiverReport,
		WaitingForAhead:  r.WaitingForAhead,
		LandingKey:       r.LandingKey,
		CheckKey:         r.CheckKey,
		VoidReason:       r.VoidReason,
		StateTimes:       r.StateTimes,
		BuildStartedAt:   r.BuildStartedAt,
		LandingUnknown:   r.LandingUnknown,
		ChangedFiles:     r.ChangedFiles,
		PolledAt:         timeOf(r.PolledAt),
		FailedChecks:     r.FailedChecks,
		RetryDue:         r.RetryDue,
	}
}

func (r checkRunRow) check() train.CheckRun {
	return train.CheckRun{Name: r.Name, Link: r.Link, StartedAt: r.StartedAt, EndedAt: timeOf(r.EndedAt)}
}

func newReportRow(p ReportRecord) reportRow {
	row := reportRow{
		ProjectID:     p.Project,
		Number:        p.Number,
		EntrySeq:      p.Entry,
		SegmentNumber: p.Segment,
		Kind:          p.Kind,
		Reason:        p.Reason,
		Evidence:      p.Evidence,
		CanRetry:      p.CanRetry,
		CanWaive:      p.CanWaive,
		IssuedAt:      p.IssuedAt,
		StoppedNs:     p.Stopped,
		AnswerKind:    p.AnswerKind,
		AnsweredAt:    nullTime(p.AnsweredAt),
		StoppedSince:  nullTime(p.StoppedSince),
	}
	if p.Answer.Fix != nil || p.Answer.Waiver != nil {
		row.Answer = &p.Answer
	}
	return row
}

func (r reportRow) record() ReportRecord {
	p := ReportRecord{
		Project:      r.ProjectID,
		Number:       r.Number,
		Entry:        r.EntrySeq,
		Segment:      r.SegmentNumber,
		Kind:         r.Kind,
		Reason:       r.Reason,
		Evidence:     r.Evidence,
		CanRetry:     r.CanRetry,
		CanWaive:     r.CanWaive,
		IssuedAt:     r.IssuedAt,
		Stopped:      r.StoppedNs,
		AnswerKind:   r.AnswerKind,
		AnsweredAt:   timeOf(r.AnsweredAt),
		StoppedSince: timeOf(r.StoppedSince),
	}
	if r.Answer != nil {
		p.Answer = *r.Answer
	}
	return p
}

func newActionRow(a ActionRecord) actionRow {
	return actionRow{
		ProjectID:          a.Project,
		Key:                a.Key,
		Seq:                a.Seq,
		Kind:               a.Kind,
		Target:             a.Target,
		EntrySeq:           a.Entry,
		SegmentNumber:      a.Segment,
		CommandID:          a.CommandID,
		Step:               a.Step,
		Payload:            rawColumn(a.Payload),
		Result:             rawColumn(a.Result),
		Attempts:           a.Attempts,
		NextTryAt:          nullTime(a.NextTryAt),
		FirstFailedAt:      nullTime(a.FirstFailedAt),
		BlockedClass:       a.BlockedClass,
		BlockedDirectory:   a.BlockedDirectory,
		BlockedCredentials: nilIfEmpty(a.BlockedCredentials),
		LastError:          a.LastError,
		CreatedAt:          a.CreatedAt,
		FinishedAt:         nullTime(a.FinishedAt),
	}
}

func (r actionRow) record() ActionRecord {
	return ActionRecord{
		Project:            r.ProjectID,
		Key:                r.Key,
		Seq:                r.Seq,
		Kind:               r.Kind,
		Target:             r.Target,
		Entry:              r.EntrySeq,
		Segment:            r.SegmentNumber,
		CommandID:          r.CommandID,
		Step:               r.Step,
		Payload:            rawField(r.Payload),
		Result:             rawField(r.Result),
		Attempts:           r.Attempts,
		NextTryAt:          timeOf(r.NextTryAt),
		FirstFailedAt:      timeOf(r.FirstFailedAt),
		BlockedClass:       r.BlockedClass,
		BlockedDirectory:   r.BlockedDirectory,
		BlockedCredentials: r.BlockedCredentials,
		LastError:          r.LastError,
		CreatedAt:          r.CreatedAt,
		FinishedAt:         timeOf(r.FinishedAt),
	}
}

// newEventRow encodes the event's payload as JSON; an Entry or Segment
// reference without a unit or an id reads back nil, and an entry id that
// names no entry reads back empty.
func newEventRow(e train.Event) (eventRow, error) {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return eventRow{}, fmt.Errorf("train store: encode the payload of event %d of project %s: %w", e.Seq, e.Project, err)
	}
	row := eventRow{ProjectID: e.Project, Seq: e.Seq, Kind: e.Kind, At: e.At, Payload: string(payload)}
	if ref := e.Entry; ref != nil {
		row.EntryUnit, row.EntryApproval, row.EntryTarget = ref.Unit, ref.Approval, ref.Target
		row.EntrySeq, _ = EntrySeqOf(ref.ID)
	}
	if ref := e.Segment; ref != nil {
		row.SegmentID, row.SegmentBase, row.SegmentTip = ref.ID, ref.Base, ref.Tip
	}
	return row, nil
}

// event decodes the row's payload with train.DecodePayload; the error of a
// payload that does not decode names the event.
func (r eventRow) event() (train.Event, error) {
	payload, err := train.DecodePayload(r.Kind, []byte(r.Payload))
	if err != nil {
		return train.Event{}, fmt.Errorf("train store: event %d of project %s: %w", r.Seq, r.ProjectID, err)
	}
	e := train.Event{Project: r.ProjectID, Seq: r.Seq, Kind: r.Kind, At: r.At, Payload: payload}
	if r.EntryUnit != "" {
		e.Entry = &train.EntryRef{ID: EntryIDOf(r.EntrySeq), Unit: r.EntryUnit, Approval: r.EntryApproval, Target: r.EntryTarget}
	}
	if r.SegmentID != "" {
		e.Segment = &train.SegmentRef{ID: r.SegmentID, Base: r.SegmentBase, Tip: r.SegmentTip}
	}
	return e, nil
}

func newPeriodRow(p PeriodRecord) periodRow {
	return periodRow{
		ProjectID: p.Project,
		No:        p.No,
		Target:    p.Target,
		Reason:    p.Reason,
		StartedAt: p.StartedAt,
		EndedAt:   nullTime(p.EndedAt),
	}
}

func (r periodRow) record() PeriodRecord {
	return PeriodRecord{
		Project:   r.ProjectID,
		No:        r.No,
		Target:    r.Target,
		Reason:    r.Reason,
		StartedAt: r.StartedAt,
		EndedAt:   timeOf(r.EndedAt),
	}
}

func newBaseCheckRow(b BaseCheckRecord) baseCheckRow {
	return baseCheckRow{
		ProjectID:      b.Project,
		Base:           b.Base,
		CommandDigest:  b.CommandDigest,
		Passed:         b.Passed,
		FailureSummary: b.FailureSummary,
		RecordedAt:     b.RecordedAt,
	}
}

func (r baseCheckRow) record() BaseCheckRecord {
	return BaseCheckRecord{
		Project:        r.ProjectID,
		Base:           r.Base,
		CommandDigest:  r.CommandDigest,
		Passed:         r.Passed,
		FailureSummary: r.FailureSummary,
		RecordedAt:     r.RecordedAt,
	}
}

func nullTime(t time.Time) *time.Time {
	if t.IsZero() {
		return nil
	}
	return &t
}

func timeOf(p *time.Time) time.Time {
	if p == nil {
		return time.Time{}
	}
	return *p
}

func nilIfEmpty[S ~[]E, E any](s S) S {
	if len(s) == 0 {
		return nil
	}
	return s
}

// rawColumn keeps the JSON text byte for byte: the serializer would compact it.
func rawColumn(m json.RawMessage) *string {
	if len(m) == 0 {
		return nil
	}
	s := string(m)
	return &s
}

func rawField(s *string) json.RawMessage {
	if s == nil {
		return nil
	}
	return json.RawMessage(*s)
}

func convertSlice[T, U any](in []T, convert func(T) U) []U {
	if in == nil {
		return nil
	}
	out := make([]U, len(in))
	for i, v := range in {
		out[i] = convert(v)
	}
	return out
}
