package querykinds

import (
	"context"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	segmentKindName = train.ModuleName + ".segment"
	segmentsTable   = "train_segments"
	checkRunsTable  = "train_check_runs"
)

// segmentKind is the query kind over the merge segments, in project and
// segment number order. Their build and first-check durations come from r.
type segmentKind struct {
	s store.ReadRepository
	r train.Reader
}

func (segmentKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        segmentKindName,
		Module:      train.ModuleName,
		Description: "Merge segments of the trains: state and its times, check runs, durations, and for a waived segment the waiver with the evidence it answered, in project and segment order.",
		Tables:      []string{segmentsTable, checkRunsTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "id", Type: querykind.FieldString, Description: "The segment's id within the project."},
			{Name: "entry", Type: querykind.FieldString, Description: "Id of the segment's boarding entry."},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch."},
			{Name: "position", Type: querykind.FieldInteger, Description: "The segment's position on the train of its target branch, counted from 1; 0 once the segment ended."},
			{Name: "base", Type: querykind.FieldString, Description: "The commit the segment is built on."},
			{Name: "tip", Type: querykind.FieldString, Description: "The segment's tip commit."},
			{Name: "branch", Type: querykind.FieldString, Description: "The segment's branch."},
			{Name: "branch_link", Type: querykind.FieldString, Description: "The platform's link to the branch."},
			{Name: "state", Type: querykind.FieldString, Description: "The segment's state."},
			{Name: "state_times", Type: querykind.FieldObject, Description: "When the segment last entered each state it has been in, by state."},
			{Name: "urgent", Type: querykind.FieldBoolean, Description: "True for an urgent segment."},
			{Name: "check_request_ref", Type: querykind.FieldString, Description: "The platform's reference of the check request."},
			{Name: "check_request_link", Type: querykind.FieldString, Description: "The platform's link to the check request."},
			{Name: "retries", Type: querykind.FieldInteger, Description: "How many times the check was retried."},
			{Name: "waiver", Type: querykind.FieldObject, Description: "How the segment was waived: reason, run, report number and the evidence of that report; null when it was not waived."},
			{Name: "waiting_for_ahead", Type: querykind.FieldBoolean, Description: "True while the segment waits for the segment ahead."},
			{Name: "landing_key", Type: querykind.FieldString, Description: "The key of the landing intent; empty when none."},
			{Name: "landing_unknown", Type: querykind.FieldBoolean, Description: "True when the fast-forward of the landing came back without a known outcome."},
			{Name: "check_key", Type: querykind.FieldString, Description: "The key of the check action in flight; empty when none."},
			{Name: "void_reason", Type: querykind.FieldString, Description: "Why the segment was voided; empty unless it was."},
			{Name: "build_started_at", Type: querykind.FieldTime, Description: "When the segment's build started; null when unknown."},
			{Name: "build_duration", Type: querykind.FieldObject, Description: "The build's start, end and duration as text, when the duration rule counts this segment; null otherwise."},
			{Name: "check_duration", Type: querykind.FieldObject, Description: "The first check's start, end and duration as text, when the duration rule counts this segment; null otherwise."},
			{Name: "check_runs", Type: querykind.FieldList, Description: "The check runs of the check request in order (name, link, start, end); cut to a size budget."},
			{Name: "check_runs_total", Type: querykind.FieldInteger, Description: "Number of check runs, cut or not."},
			{Name: "changed_files", Type: querykind.FieldList, Description: "The files the segment changes; cut to a size budget."},
			{Name: "changed_files_total", Type: querykind.FieldInteger, Description: "Number of changed files, cut or not."},
			{Name: "failed_checks", Type: querykind.FieldList, Description: "The checks failing by the latest conclusion; cut to a size budget."},
			{Name: "failed_checks_total", Type: querykind.FieldInteger, Description: "Number of failed checks, cut or not."},
			{Name: "polled_at", Type: querykind.FieldTime, Description: "When a read of the conclusion last found it pending; null when none has."},
			{Name: "retry_due", Type: querykind.FieldBoolean, Description: "True when the failed segment's check is retried once capacity allows."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch.", Multiple: true},
			{Name: "state", Type: querykind.FieldString, Description: "The segment's state.", Multiple: true, Values: []string{
				string(train.SegmentAwaitingCheck), string(train.SegmentChecking), string(train.SegmentPassed),
				string(train.SegmentFailed), string(train.SegmentLanded), string(train.SegmentVoided),
			}},
			{Name: "on_train", Type: querykind.FieldBoolean, Description: "True keeps the segments that are neither landed nor voided; false does not filter."},
		},
	}
}

func (k segmentKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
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
	var f store.SegmentFilter
	if f.Projects, err = filterIDs[ids.ProjectID](req.Filter, "project"); err != nil {
		return querykind.Page{}, err
	}
	if f.Targets, err = filterStrings[string](req.Filter, "target"); err != nil {
		return querykind.Page{}, err
	}
	if f.States, err = filterStrings[train.SegmentState](req.Filter, "state"); err != nil {
		return querykind.Page{}, err
	}
	onTrain, err := filterBool(req.Filter, "on_train")
	if err != nil {
		return querykind.Page{}, err
	}
	f.OnTrain = onTrain != nil && *onTrain
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		records, total, readErr := k.s.SegmentPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing segments: %w", readErr)
		}
		page.Total = total
		if len(records) > req.Limit {
			records = records[:req.Limit]
			last := records[len(records)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Number: last.Number})
		}
		for _, sg := range records {
			since := sg.StateTimes[sg.State]
			if since.IsZero() {
				since = sg.BuildStartedAt
			}
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(sg.Project, string(store.SegmentIDOf(sg.Number))), Title: sg.Target, Status: string(sg.State), Time: since.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k segmentKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, rest, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	number, ok := store.SegmentNumberOf(train.SegmentID(rest))
	if !ok {
		return nil, missing("segment", id)
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		segments, readErr := k.s.Segments(ctx, tx, store.SegmentFilter{Projects: []ids.ProjectID{project}, Numbers: []int64{number}})
		if readErr != nil {
			return fmt.Errorf("train: reading a segment: %w", readErr)
		}
		if len(segments) == 0 {
			return missing("segment", id)
		}
		sg := segments[0]
		var waiver any
		if sg.WaiverReport != 0 {
			if waiver, readErr = k.waiverRecord(ctx, tx, sg); readErr != nil {
				return readErr
			}
		}
		window := train.Filter{Project: project, Target: sg.Target}
		builds, readErr := k.r.BuildDurations(ctx, tx, window)
		if readErr != nil {
			return fmt.Errorf("train: reading build durations: %w", readErr)
		}
		checks, readErr := k.r.CheckDurations(ctx, tx, window)
		if readErr != nil {
			return fmt.Errorf("train: reading check durations: %w", readErr)
		}
		segmentID := store.SegmentIDOf(sg.Number)
		var build, check any
		for _, b := range builds {
			if b.Segment == segmentID {
				build = durationRecord(b.Start, b.End)
			}
		}
		for _, c := range checks {
			if c.Segment == segmentID {
				check = durationRecord(c.Start, c.End)
			}
		}
		position, readErr := k.trainPosition(ctx, tx, sg)
		if readErr != nil {
			return readErr
		}
		rec, readErr = segmentRecord(sg, position, waiver, build, check)
		return readErr
	})
	return rec, err
}

// trainPosition counts sg from 1 among the segments on the train of its
// target branch in the core's order, and is 0 once sg ended.
func (k segmentKind) trainPosition(ctx context.Context, tx *gorm.DB, sg store.SegmentRecord) (int, error) {
	if sg.State == train.SegmentLanded || sg.State == train.SegmentVoided {
		return 0, nil
	}
	onTrain, err := k.s.Segments(ctx, tx, store.SegmentFilter{Projects: []ids.ProjectID{sg.Project}, Targets: []string{sg.Target}, OnTrain: true})
	if err != nil {
		return 0, fmt.Errorf("train: reading the segments on the train: %w", err)
	}
	position := 1
	for _, g := range onTrain {
		if g.Position < sg.Position {
			position++
		}
	}
	return position, nil
}

// waiverRecord is the record of a segment's waiver with the evidence of the
// report the waiver answered, which is null when that report is gone.
func (k segmentKind) waiverRecord(ctx context.Context, tx *gorm.DB, sg store.SegmentRecord) (any, error) {
	reports, err := k.s.Reports(ctx, tx, store.ReportFilter{Projects: []ids.ProjectID{sg.Project}, Numbers: []train.ReportNumber{sg.WaiverReport}})
	if err != nil {
		return nil, fmt.Errorf("train: reading the report of a waiver: %w", err)
	}
	var evidence any
	if len(reports) > 0 {
		if evidence, err = evidenceRecord(reports[0].Evidence); err != nil {
			return nil, err
		}
	}
	return map[string]any{
		"reason": cutText(sg.WaiverReason, waiverReasonLimit), "by": string(sg.WaiverBy), "report": int64(sg.WaiverReport), "evidence": evidence,
	}, nil
}

// durationRecord is the record of a duration from start to end.
func durationRecord(start, end time.Time) map[string]any {
	return map[string]any{"started_at": timeText(start), "ended_at": timeText(end), "duration": end.Sub(start).String()}
}

func segmentRecord(sg store.SegmentRecord, position int, waiver, build, check any) (querykind.Record, error) {
	times := make(map[string]any, len(sg.StateTimes))
	for state, at := range sg.StateTimes {
		times[string(state)] = timeText(at)
	}
	runs := make([]map[string]any, len(sg.Checks))
	for i, c := range sg.Checks {
		runs[i] = map[string]any{
			"name": cutText(c.Name, entryTextLimit), "link": cutText(c.Link, entryTextLimit),
			"started_at": optTime(c.StartedAt), "ended_at": optTime(c.EndedAt),
		}
	}
	rec := querykind.Record{
		"project": string(sg.Project), "id": string(store.SegmentIDOf(sg.Number)), "entry": string(store.EntryIDOf(sg.Entry)),
		"target": cutText(sg.Target, entryTextLimit), "position": position, "base": string(sg.Base), "tip": string(sg.Tip),
		"branch": cutText(sg.Branch, entryTextLimit), "branch_link": cutText(sg.BranchLink, entryTextLimit), "state": string(sg.State),
		"state_times": times, "urgent": sg.Urgent, "check_request_ref": cutText(sg.CheckRequestRef, entryTextLimit),
		"check_request_link": cutText(sg.CheckRequestLink, entryTextLimit), "retries": sg.Retries, "waiver": waiver,
		"waiting_for_ahead": sg.WaitingForAhead, "landing_key": string(sg.LandingKey), "landing_unknown": sg.LandingUnknown,
		"check_key": string(sg.CheckKey), "void_reason": string(sg.VoidReason), "build_started_at": optTime(sg.BuildStartedAt),
		"build_duration": build, "check_duration": check, "polled_at": optTime(sg.PolledAt), "retry_due": sg.RetryDue,
	}
	if err := setBounded(rec, "check_runs", runs, detailListBudget); err != nil {
		return nil, err
	}
	if err := setTexts(rec, "changed_files", sg.ChangedFiles, detailListBudget); err != nil {
		return nil, err
	}
	if err := setTexts(rec, "failed_checks", sg.FailedChecks, detailListBudget); err != nil {
		return nil, err
	}
	return rec, nil
}
