package querykinds

import (
	"context"
	"encoding/json"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	eventKindName = train.ModuleName + ".event"
	eventsTable   = "train_events"
)

// eventKind is the query kind over the events of the projects' logs, in
// project and sequence order.
type eventKind struct{ s store.ReadRepository }

func (eventKind) Descriptor() querykind.Descriptor {
	kinds := []train.EventKind{
		train.EventBoarded, train.EventVoided, train.EventLanded, train.EventNeedsAuthor, train.EventNeedsJudgement,
		train.EventYielded, train.EventTargetBroken, train.EventTargetRecovered, train.EventLandedContentGone, train.EventSandboxUnusable,
	}
	values := make([]string, len(kinds))
	for i, k := range kinds {
		values[i] = string(k)
	}
	return querykind.Descriptor{
		Name:        eventKindName,
		Module:      train.ModuleName,
		Description: "Train events: what the train reported about entries, segments, target branches and the project's sandbox, in project and sequence order.",
		Tables:      []string{eventsTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "seq", Type: querykind.FieldInteger, Description: "The event's number within the project, from 1."},
			{Name: "kind", Type: querykind.FieldString, Description: "What the event reports."},
			{Name: "at", Type: querykind.FieldTime, Description: "When the event happened."},
			{Name: "entry", Type: querykind.FieldObject, Description: "The boarding entry the event concerns (id, unit, approval, target); null for target branch and project events."},
			{Name: "segment", Type: querykind.FieldObject, Description: "The segment the event concerns (id, base, tip); null when none."},
			{Name: "payload", Type: querykind.FieldString, Description: "The kind-specific part of the event as JSON text, cut when long."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "kind", Type: querykind.FieldString, Description: "What the event reports.", Multiple: true, Values: values},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch: matches the events of boarding entries on it and the target-broken, target-recovered and landed-content-gone events of the branch; never a sandbox event.", Multiple: true},
		},
	}
}

func (k eventKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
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
	var f store.EventFilter
	if f.Projects, err = filterIDs[ids.ProjectID](req.Filter, "project"); err != nil {
		return querykind.Page{}, err
	}
	if f.Kinds, err = filterStrings[train.EventKind](req.Filter, "kind"); err != nil {
		return querykind.Page{}, err
	}
	if f.Targets, err = filterStrings[string](req.Filter, "target"); err != nil {
		return querykind.Page{}, err
	}
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		events, total, readErr := k.s.EventPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing events: %w", readErr)
		}
		page.Total = total
		if len(events) > req.Limit {
			events = events[:req.Limit]
			last := events[len(events)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Number: last.Seq})
		}
		for _, e := range events {
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(e.Project, fmt.Sprint(e.Seq)), Title: string(e.Kind), Time: e.At.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

func (k eventKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, rest, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	seq, ok := numberOf(rest)
	if !ok {
		return nil, missing("event", id)
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		events, readErr := k.s.Events(ctx, tx, project, seq-1, 1)
		if readErr != nil {
			return fmt.Errorf("train: reading an event: %w", readErr)
		}
		if len(events) == 0 || events[0].Seq != seq {
			return missing("event", id)
		}
		rec, readErr = eventRecord(events[0])
		return readErr
	})
	return rec, err
}

func eventRecord(e train.Event) (querykind.Record, error) {
	payload, err := json.Marshal(e.Payload)
	if err != nil {
		return nil, fmt.Errorf("train: encoding the payload of an event: %w", err)
	}
	var entry, segment any
	if ref := e.Entry; ref != nil {
		entry = map[string]any{
			"id": string(ref.ID), "unit": string(ref.Unit), "approval": string(ref.Approval), "target": cutText(ref.Target, entryTextLimit),
		}
	}
	if ref := e.Segment; ref != nil {
		segment = map[string]any{"id": string(ref.ID), "base": string(ref.Base), "tip": string(ref.Tip)}
	}
	return querykind.Record{
		"project": string(e.Project), "seq": e.Seq, "kind": string(e.Kind), "at": timeText(e.At),
		"entry": entry, "segment": segment, "payload": cutText(string(payload), detailTextLimit),
	}, nil
}
