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
	viewKindName = train.ModuleName + ".view"
	// viewListBudget bounds each list field of a view, so that the five
	// together stay far below intake's limit for an answer.
	viewListBudget = 4 << 10
)

// viewKind is the query kind over the train view of each project. It has no
// table of its own.
type viewKind struct {
	s store.ReadRepository
	r train.Reader
}

func (viewKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        viewKindName,
		Module:      train.ModuleName,
		Description: "The train of each project as train.Reader gives it: target branches, segments on the train, unfinished entries with what they wait for, blockers and urgent waits.",
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "paused", Type: querykind.FieldBoolean, Description: "True while the project's train is paused."},
			{Name: "paused_since", Type: querykind.FieldTime, Description: "When the pause began; null when not paused."},
			{Name: "sandbox", Type: querykind.FieldObject, Description: "Why the project sandbox cannot be used; null when it can."},
			{Name: "branches", Type: querykind.FieldList, Description: "State of each target branch: tip, breakage, next base and last landing, and train_count, entries_count, blockers_count and urgent_waits_count, the branch's whole numbers of segments, entries, blockers and urgent waits whatever the cut of those lists; cut to a size budget."},
			{Name: "branches_total", Type: querykind.FieldInteger, Description: "Number of target branches, cut or not."},
			{Name: "train", Type: querykind.FieldList, Description: "Unfinished segments of every target branch in train order, each with its target and what it waits for; the size budget applies to the whole list in target-branch order, so later branches are cut first."},
			{Name: "train_total", Type: querykind.FieldInteger, Description: "Number of unfinished segments, cut or not."},
			{Name: "entries", Type: querykind.FieldList, Description: "Unfinished entries of every target branch in train order, each with its target, waiting, waits and queue position; the size budget applies to the whole list in target-branch order, so later branches are cut first."},
			{Name: "entries_total", Type: querykind.FieldInteger, Description: "Number of unfinished entries, cut or not."},
			{Name: "blockers", Type: querykind.FieldList, Description: "Entries that hold up a train, each with its target; the size budget applies to the whole list in target-branch order, so later branches are cut first."},
			{Name: "blockers_total", Type: querykind.FieldInteger, Description: "Number of blockers, cut or not."},
			{Name: "urgent_waits", Type: querykind.FieldList, Description: "Urgent entries whose dependencies have not landed during a breakage, with their target; the size budget applies to the whole list in target-branch order, so later branches are cut first."},
			{Name: "urgent_waits_total", Type: querykind.FieldInteger, Description: "Number of urgent waits, cut or not."},
		},
		Filters: projectFilters(),
	}
}

func (k viewKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	return listProjects(ctx, k.s, tx, k.Descriptor(), req)
}

func (k viewKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, err := projectIDOf(id)
	if err != nil {
		return nil, err
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		// The reader gives an empty view for a project it does not know.
		if _, readErr := readProject(ctx, k.s, tx, project); readErr != nil {
			return readErr
		}
		v, readErr := k.r.TrainView(ctx, tx, project)
		if readErr != nil {
			return fmt.Errorf("train: reading the view of a project: %w", readErr)
		}
		rec, readErr = viewRecord(project, v)
		return readErr
	})
	return rec, err
}

func viewRecord(project ids.ProjectID, v train.TrainView) (querykind.Record, error) {
	var sandbox any
	if c := v.Sandbox; c != nil {
		m := map[string]any{"cause": c.Cause, "directory": c.Directory}
		if err := setTexts(m, "credentials", c.Credentials, itemListBudget); err != nil {
			return nil, err
		}
		sandbox = m
	}
	rec := querykind.Record{
		"project":      string(project),
		"paused":       v.Paused,
		"paused_since": optTime(v.PausedSince),
		"sandbox":      sandbox,
	}
	var branches, segments, entries, blockers, urgent []map[string]any
	for _, b := range v.Branches {
		target := cutText(b.Target, entryTextLimit)
		var landed any
		if l := b.LastLanded; l != nil {
			landed = map[string]any{"unit": l.Unit, "approval": l.Approval, "segment": l.Segment, "at": timeText(l.At), "as_landed": l.AsLanded}
		}
		branches = append(branches, map[string]any{
			"target": target, "tip": b.Tip, "exists": b.Exists, "broken": b.Broken, "failed_commit": b.FailedCommit,
			"last_passed": b.LastPassed, "broken_since": optTime(b.BrokenSince), "next_base": b.NextBase, "last_landed": landed,
			"train_count": len(b.Train), "entries_count": len(b.Entries), "blockers_count": len(b.Blockers), "urgent_waits_count": len(b.UrgentWaits),
		})
		for _, s := range b.Train {
			m, err := segmentEntry(target, s)
			if err != nil {
				return nil, err
			}
			segments = append(segments, m)
		}
		for _, e := range b.Entries {
			m, err := entryEntry(target, e)
			if err != nil {
				return nil, err
			}
			entries = append(entries, m)
		}
		for _, bl := range b.Blockers {
			blockers = append(blockers, map[string]any{
				"target": target, "unit": bl.Unit, "place": bl.Place, "since": optTime(bl.Since),
				"segments_behind": bl.SegmentsBehind, "entries_behind": bl.EntriesBehind,
			})
		}
		for _, u := range b.UrgentWaits {
			urgent = append(urgent, map[string]any{"target": target, "unit": u.Unit, "waits_for": u.WaitsFor})
		}
	}
	for _, l := range []struct {
		key  string
		list []map[string]any
	}{{"branches", branches}, {"train", segments}, {"entries", entries}, {"blockers", blockers}, {"urgent_waits", urgent}} {
		if err := setBounded(rec, l.key, l.list, viewListBudget); err != nil {
			return nil, err
		}
	}
	return rec, nil
}

// setWaits stores the waits of a segment or an entry in m, cut to a size
// budget with their total.
func setWaits(m map[string]any, waits []train.Wait) error {
	list := make([]map[string]any, len(waits))
	for i, w := range waits {
		list[i] = map[string]any{
			"on": w.On, "unit": w.Unit, "until": w.Until, "segment": w.Segment,
			"action": cutText(w.Action, entryTextLimit), "action_kind": w.ActionKind, "since": optTime(w.Since),
		}
	}
	return setBounded(m, "waits", list, itemListBudget)
}

func segmentEntry(target string, s train.SegmentView) (map[string]any, error) {
	m := map[string]any{
		"id": s.ID, "entry": s.Entry, "unit": s.Unit, "approval": s.Approval, "target": target, "position": s.Position,
		"base": s.Base, "tip": s.Tip, "branch": cutText(s.Branch, entryTextLimit), "state": s.State, "urgent": s.Urgent,
		"retries": s.Retries, "waiting_for_ahead": s.WaitingForAhead, "landing_intent": s.LandingIntent,
		"void_reason": s.VoidReason, "build_started_at": optTime(s.BuildStartedAt), "check_queue_position": s.CheckQueuePosition,
	}
	return m, setWaits(m, s.Waits)
}

func entryEntry(target string, e train.EntryView) (map[string]any, error) {
	var waiting, report any
	if w := e.Waiting; w != nil {
		waiting = map[string]any{"kind": w.Kind, "behind": w.Behind, "since": optTime(w.Since)}
	}
	if r := e.OpenReport; r != nil {
		report = r.Number
	}
	m := map[string]any{
		"id": e.ID, "unit": e.Unit, "approval": e.Approval, "target": target, "state": e.State,
		"state_since": timeText(e.StateSince), "urgent": e.Urgent, "priority": e.Priority, "seq": e.Seq,
		"queue_position": e.QueuePosition, "waiting": waiting, "held": e.Held, "held_since": optTime(e.HeldSince),
		"blocking_since": optTime(e.BlockingSince), "open_report": report, "segment": e.Segment,
		"submitted_at": timeText(e.SubmittedAt),
	}
	return m, setWaits(m, e.Waits)
}
