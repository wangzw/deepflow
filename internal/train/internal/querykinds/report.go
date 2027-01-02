package querykinds

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	reportKindName = train.ModuleName + ".report"
	reportsTable   = "train_reports"
	// The budgets of the parts of a report's evidence, which a waived
	// report's record holds twice, and the limit of a waiver's reason.
	evidenceConflictBudget = 1 << 10
	evidenceChecksBudget   = 3 << 10
	evidenceChangedBudget  = 2 << 10
	evidenceOutputLimit    = 3 << 10
	waiverReasonLimit      = 2 << 10
)

// reportKind is the query kind over the train reports, in project and report
// number order.
type reportKind struct{ s store.ReadRepository }

func (reportKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        reportKindName,
		Module:      train.ModuleName,
		Description: "Train reports: why one was issued, its evidence, and its answer with the fix or waiver, in project and report number order.",
		Tables:      []string{reportsTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "number", Type: querykind.FieldInteger, Description: "The report's number within the project."},
			{Name: "entry", Type: querykind.FieldString, Description: "Id of the reported entry."},
			{Name: "segment", Type: querykind.FieldString, Description: "Id of the reported segment; null when none."},
			{Name: "kind", Type: querykind.FieldString, Description: "needs-author or needs-judgement."},
			{Name: "reason", Type: querykind.FieldString, Description: "Why the report was issued."},
			{Name: "evidence", Type: querykind.FieldObject, Description: "What the report shows: base, conflict, basic check output as text, failed checks, changed files and basis; lists cut to a size budget with a total beside each."},
			{Name: "can_retry", Type: querykind.FieldBoolean, Description: "True when a retry may answer the report."},
			{Name: "can_waive", Type: querykind.FieldBoolean, Description: "True when a waiver may answer the report."},
			{Name: "issued_at", Type: querykind.FieldTime, Description: "When the report was issued."},
			{Name: "stopped", Type: querykind.FieldString, Description: "How long the failure deadline stopped counting, as duration text, up to stopped_since."},
			{Name: "stopped_since", Type: querykind.FieldTime, Description: "When the failure deadline stopped counting; null while it counts."},
			{Name: "answer_kind", Type: querykind.FieldString, Description: "The answer's kind; null while unanswered."},
			{Name: "answer", Type: querykind.FieldObject, Description: "What the answer carries: its fix and its waiver, each null when the answer has none; null while unanswered."},
			{Name: "answered_at", Type: querykind.FieldTime, Description: "When the report was answered; null while unanswered."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "unanswered", Type: querykind.FieldBoolean, Description: "True keeps the reports that have no answer; false does not filter."},
		},
	}
}

func (k reportKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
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
	var f store.ReportFilter
	if f.Projects, err = filterIDs[ids.ProjectID](req.Filter, "project"); err != nil {
		return querykind.Page{}, err
	}
	unanswered, err := filterBool(req.Filter, "unanswered")
	if err != nil {
		return querykind.Page{}, err
	}
	f.Unanswered = unanswered != nil && *unanswered
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		records, total, readErr := k.s.ReportPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing reports: %w", readErr)
		}
		page.Total = total
		if len(records) > req.Limit {
			records = records[:req.Limit]
			last := records[len(records)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Number: int64(last.Number)})
		}
		for _, r := range records {
			status := "unanswered"
			if r.AnswerKind != "" {
				status = string(r.AnswerKind)
			}
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(r.Project, fmt.Sprint(int64(r.Number))), Title: string(r.Reason), Status: status, Time: r.IssuedAt.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k reportKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, rest, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	number, ok := numberOf(rest)
	if !ok {
		return nil, missing("report", id)
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		reports, readErr := k.s.Reports(ctx, tx, store.ReportFilter{Projects: []ids.ProjectID{project}, Numbers: []train.ReportNumber{train.ReportNumber(number)}})
		if readErr != nil {
			return fmt.Errorf("train: reading a report: %w", readErr)
		}
		if len(reports) == 0 {
			return missing("report", id)
		}
		rec, readErr = reportRecord(reports[0])
		return readErr
	})
	return rec, err
}

// evidenceRecord is the record of a report's evidence: its lists cut to
// budgets with totals beside them, and its output cut to a limit.
func evidenceRecord(e train.Evidence) (map[string]any, error) {
	m := map[string]any{
		"base": string(e.Base), "conflict_commit": string(e.ConflictCommit),
		"basic_check_output": cutText(e.BasicCheckOutput, evidenceOutputLimit), "basis": cutText(e.Basis, entryTextLimit),
		"unlanded_in_base": e.UnlandedInBase, "not_restored": e.NotRestored,
	}
	if err := setTexts(m, "conflict_files", e.ConflictFiles, evidenceConflictBudget); err != nil {
		return nil, err
	}
	if err := setTexts(m, "changed_files", e.ChangedFiles, evidenceChangedBudget); err != nil {
		return nil, err
	}
	checks := make([]map[string]any, len(e.FailedChecks))
	for i, c := range e.FailedChecks {
		checks[i] = map[string]any{
			"name": cutText(c.Name, entryTextLimit), "test": cutText(c.Test, entryTextLimit), "link": cutText(c.Link, entryTextLimit),
			"class": string(c.Class), "retryable": c.Retryable, "files_known": c.FilesKnown,
		}
		if err := setTexts(checks[i], "files", c.Files, entryTextLimit); err != nil {
			return nil, err
		}
	}
	if err := setBounded(m, "failed_checks", checks, evidenceChecksBudget); err != nil {
		return nil, err
	}
	return m, nil
}

func reportRecord(r store.ReportRecord) (querykind.Record, error) {
	evidence, err := evidenceRecord(r.Evidence)
	if err != nil {
		return nil, err
	}
	var segment, answerKind, answer any
	if r.Segment != 0 {
		segment = string(store.SegmentIDOf(r.Segment))
	}
	if r.AnswerKind != "" {
		answerKind = string(r.AnswerKind)
		fix, err := fixRecord(r.Answer.Fix)
		if err != nil {
			return nil, err
		}
		var waiver any
		if w := r.Answer.Waiver; w != nil {
			waiverEvidence, err := evidenceRecord(w.Evidence)
			if err != nil {
				return nil, err
			}
			waiver = map[string]any{
				"reason": cutText(w.Reason, waiverReasonLimit), "by": string(w.By), "report": int64(w.Report), "evidence": waiverEvidence,
			}
		}
		answer = map[string]any{"fix": fix, "waiver": waiver}
	}
	return querykind.Record{
		"project": string(r.Project), "number": int64(r.Number), "entry": string(store.EntryIDOf(r.Entry)), "segment": segment,
		"kind": string(r.Kind), "reason": string(r.Reason), "evidence": evidence, "can_retry": r.CanRetry, "can_waive": r.CanWaive,
		"issued_at": timeText(r.IssuedAt), "stopped": r.Stopped.String(), "stopped_since": optTime(r.StoppedSince),
		"answer_kind": answerKind, "answer": answer, "answered_at": optTime(r.AnsweredAt),
	}, nil
}
