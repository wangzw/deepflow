package querykinds

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	entryKindName     = train.ModuleName + ".entry"
	entriesTable      = "train_entries"
	dependenciesTable = "train_entry_dependencies"
	// detailListBudget bounds one list field of an entry or report record,
	// and detailTextLimit one long text in it, so that a record stays well
	// below intake's answer size.
	detailListBudget = 4 << 10
	detailTextLimit  = 4 << 10
)

// entryKind is the query kind over the boarding entries, in project id and
// sequence order.
type entryKind struct{ s store.ReadRepository }

func (entryKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        entryKindName,
		Module:      train.ModuleName,
		Description: "Boarding entries of the trains: state, build, dependencies, segments and reports, in project and entry order.",
		Tables:      []string{entriesTable, dependenciesTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "id", Type: querykind.FieldString, Description: "The entry's id within the project."},
			{Name: "unit", Type: querykind.FieldID, Description: "The boarded unit."},
			{Name: "approval", Type: querykind.FieldID, Description: "The approval the unit boarded on."},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch."},
			{Name: "urgent", Type: querykind.FieldBoolean, Description: "True for an urgent entry."},
			{Name: "priority", Type: querykind.FieldString, Description: "high or normal."},
			{Name: "range", Type: querykind.FieldObject, Description: "The commits to replay: from and to."},
			{Name: "location", Type: querykind.FieldString, Description: "The unit's build location."},
			{Name: "state", Type: querykind.FieldString, Description: "The entry's state."},
			{Name: "state_since", Type: querykind.FieldTime, Description: "When the entry entered its state."},
			{Name: "held", Type: querykind.FieldBoolean, Description: "True while the entry is held."},
			{Name: "held_at", Type: querykind.FieldTime, Description: "When the hold began; null when not held."},
			{Name: "hold_yield_pending", Type: querykind.FieldBoolean, Description: "True while the hold waits for the script step on the build location to end."},
			{Name: "blocking_since", Type: querykind.FieldTime, Description: "Since when the entry blocks the train; null when it does not."},
			{Name: "fix", Type: querykind.FieldObject, Description: "The fixed segment of the last answer with a fix; null when none."},
			{Name: "report", Type: querykind.FieldInteger, Description: "Number of the entry's current report; null when none."},
			{Name: "land_as_landed_base", Type: querykind.FieldString, Description: "The base whose landing ends the entry as landed; empty when none."},
			{Name: "build", Type: querykind.FieldObject, Description: "The build in progress, with the basic check output as text; null when none."},
			{Name: "local_failures", Type: querykind.FieldInteger, Description: "Consecutive failed local script steps."},
			{Name: "gone_reported", Type: querykind.FieldBoolean, Description: "True when the landed content was reported gone from the target branch."},
			{Name: "submitted_at", Type: querykind.FieldTime, Description: "When the entry was submitted."},
			{Name: "ended_at", Type: querykind.FieldTime, Description: "When the entry ended; null while unfinished."},
			{Name: "landed_tip_update", Type: querykind.FieldInteger, Description: "The update of the recorded tip at which the entry landed; 0 unless it landed."},
			{Name: "restore_pending", Type: querykind.FieldBoolean, Description: "True when the build location is restored before the next step on it."},
			{Name: "dependencies", Type: querykind.FieldList, Description: "Boarding dependencies (unit and the step waited for); cut to a size budget."},
			{Name: "dependencies_total", Type: querykind.FieldInteger, Description: "Number of dependencies, cut or not."},
			{Name: "segments", Type: querykind.FieldList, Description: "The entry's segments (id and state); cut to a size budget."},
			{Name: "segments_total", Type: querykind.FieldInteger, Description: "Number of segments, cut or not."},
			{Name: "reports", Type: querykind.FieldList, Description: "The entry's reports (number, kind and answer kind); cut to a size budget."},
			{Name: "reports_total", Type: querykind.FieldInteger, Description: "Number of reports, cut or not."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch.", Multiple: true},
			{Name: "unit", Type: querykind.FieldID, Description: "The boarded unit.", Multiple: true},
			{Name: "state", Type: querykind.FieldString, Description: "The entry's state.", Multiple: true, Values: []string{
				string(train.EntryQueued), string(train.EntryBuilding), string(train.EntryOnTrain),
				string(train.EntryAwaitingAnswer), string(train.EntryLanded), string(train.EntryAlighted),
			}},
			{Name: "unfinished", Type: querykind.FieldBoolean, Description: "True keeps the entries that have not ended; false does not filter."},
			{Name: "ended_after", Type: querykind.FieldTime, Description: "Keeps the entries that ended after this instant."},
		},
	}
}

func (k entryKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	d := k.Descriptor()
	if err := checkLimit(req.Limit); err != nil {
		return querykind.Page{}, err
	}
	if err := querykind.CheckFilter(d, req.Filter); err != nil {
		return querykind.Page{}, err
	}
	after, err := decodeCursor(d.Name, req.Cursor)
	if err != nil {
		return querykind.Page{}, err
	}
	f, err := entryFilter(req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		records, total, readErr := k.s.EntryPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing entries: %w", readErr)
		}
		page.Total = total
		if len(records) > req.Limit {
			records = records[:req.Limit]
			last := records[len(records)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Number: last.Seq})
		}
		for _, e := range records {
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(e.Project, string(store.EntryIDOf(e.Seq))), Title: string(e.Unit), Status: string(e.State), Time: e.StateSince.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k entryKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, rest, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	seq, ok := store.EntrySeqOf(train.EntryID(rest))
	if !ok {
		return nil, missing("entry", id)
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		entries, readErr := k.s.Entries(ctx, tx, store.EntryFilter{Projects: []ids.ProjectID{project}, Seqs: []int64{seq}})
		if readErr != nil {
			return fmt.Errorf("train: reading an entry: %w", readErr)
		}
		if len(entries) == 0 {
			return missing("entry", id)
		}
		segments, readErr := k.s.Segments(ctx, tx, store.SegmentFilter{Projects: []ids.ProjectID{project}, Entries: []int64{seq}})
		if readErr != nil {
			return fmt.Errorf("train: reading the segments of an entry: %w", readErr)
		}
		reports, readErr := k.s.Reports(ctx, tx, store.ReportFilter{Projects: []ids.ProjectID{project}, Entries: []int64{seq}})
		if readErr != nil {
			return fmt.Errorf("train: reading the reports of an entry: %w", readErr)
		}
		rec, readErr = entryRecord(entries[0], segments, reports)
		return readErr
	})
	return rec, err
}

// missing returns the error for an id that names no record of the kind.
func missing(what, id string) error {
	return fmt.Errorf("%w: %s %q", querykind.ErrNotFound, what, id)
}

// entryFilter turns a checked filter of train.entry into the store's.
func entryFilter(filter map[string]any) (store.EntryFilter, error) {
	var f store.EntryFilter
	var err error
	if f.Projects, err = filterIDs[ids.ProjectID](filter, "project"); err != nil {
		return f, err
	}
	if f.Targets, err = filterStrings[string](filter, "target"); err != nil {
		return f, err
	}
	if f.Units, err = filterIDs[ids.ItemID](filter, "unit"); err != nil {
		return f, err
	}
	if f.States, err = filterStrings[train.EntryState](filter, "state"); err != nil {
		return f, err
	}
	unfinished, err := filterBool(filter, "unfinished")
	if err != nil {
		return f, err
	}
	f.Unfinished = unfinished != nil && *unfinished
	f.EndedAfter, err = filterTime(filter, "ended_after")
	return f, err
}

// fixRecord is the record of a fixed segment, nil for none.
func fixRecord(fix *store.FixedSegment) (any, error) {
	if fix == nil {
		return nil, nil
	}
	m := map[string]any{"base": string(fix.Base), "tip": string(fix.Tip)}
	if err := setTexts(m, "fixes", fix.Fixes, itemListBudget); err != nil {
		return nil, err
	}
	return m, nil
}

func buildRecord(b *store.Build) (any, error) {
	if b == nil {
		return nil, nil
	}
	m := map[string]any{
		"segment": b.Segment, "base": string(b.Base), "step": string(b.Step), "step_key": string(b.StepKey), "tip": string(b.Tip),
		"branch": cutText(b.Branch, entryTextLimit), "compare_fetched_tip": b.CompareFetchedTip, "redo": b.Redo,
		"basic_check_output": cutText(b.BasicCheckOutput, detailTextLimit), "contains_key": string(b.ContainsKey),
		"credentials_key": string(b.CredentialsKey), "urgent": b.Urgent, "on_base": b.OnBase, "base_check_digest": b.BaseCheckDigest,
	}
	if err := setTexts(m, "changed_files", b.ChangedFiles, detailListBudget); err != nil {
		return nil, err
	}
	return m, nil
}

func entryRecord(e store.EntryRecord, segments []store.SegmentRecord, reports []store.ReportRecord) (querykind.Record, error) {
	fix, err := fixRecord(e.Fix)
	if err != nil {
		return nil, err
	}
	build, err := buildRecord(e.Build)
	if err != nil {
		return nil, err
	}
	var report any
	if e.Report != 0 {
		report = int64(e.Report)
	}
	rec := querykind.Record{
		"project": string(e.Project), "id": string(store.EntryIDOf(e.Seq)), "unit": string(e.Unit), "approval": string(e.Approval),
		"target": cutText(e.Target, entryTextLimit), "urgent": e.Urgent, "priority": string(e.Priority),
		"range":    map[string]any{"from": string(e.Range.From), "to": string(e.Range.To)},
		"location": cutText(e.Location, entryTextLimit), "state": string(e.State), "state_since": timeText(e.StateSince),
		"held": e.Held, "held_at": optTime(e.HeldAt), "hold_yield_pending": e.HoldYieldPending,
		"blocking_since": optTime(e.BlockingSince), "fix": fix, "report": report, "land_as_landed_base": string(e.LandAsLandedBase),
		"build": build, "local_failures": e.LocalFailures, "gone_reported": e.GoneReported, "submitted_at": timeText(e.SubmittedAt),
		"ended_at": optTime(e.EndedAt), "landed_tip_update": e.LandedTipUpdate, "restore_pending": e.RestorePending,
	}
	deps := slices.Clone(e.Dependencies)
	slices.SortFunc(deps, func(a, b train.Dependency) int { return strings.Compare(string(a.Unit), string(b.Unit)) })
	depRecords := make([]map[string]any, len(deps))
	for i, dep := range deps {
		depRecords[i] = map[string]any{"unit": string(dep.Unit), "until": string(dep.Until)}
	}
	segmentRecords := make([]map[string]any, len(segments))
	for i, s := range segments {
		segmentRecords[i] = map[string]any{"id": string(store.SegmentIDOf(s.Number)), "state": string(s.State)}
	}
	reportRecords := make([]map[string]any, len(reports))
	for i, r := range reports {
		var answer any
		if r.AnswerKind != "" {
			answer = string(r.AnswerKind)
		}
		reportRecords[i] = map[string]any{"number": int64(r.Number), "kind": string(r.Kind), "answer_kind": answer}
	}
	for _, l := range []struct {
		key  string
		list []map[string]any
	}{{"dependencies", depRecords}, {"segments", segmentRecords}, {"reports", reportRecords}} {
		if err := setBounded(rec, l.key, l.list, detailListBudget); err != nil {
			return nil, err
		}
	}
	return rec, nil
}
