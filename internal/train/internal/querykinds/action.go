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
	actionKindName = train.ModuleName + ".action"
	actionsTable   = "train_actions"
)

// actionKind is the query kind over the action records, in project and
// recording order.
type actionKind struct{ s store.ReadRepository }

func (actionKind) Descriptor() querykind.Descriptor {
	kinds := train.ActionKinds()
	values := make([]string, len(kinds))
	for i, k := range kinds {
		values[i] = string(k)
	}
	return querykind.Descriptor{
		Name:        actionKindName,
		Module:      train.ModuleName,
		Description: "Train actions: what the engine asked the platform or a sandbox to do, with its progress, its retries and, for one that keeps failing, why it is blocked, in project and recording order.",
		Tables:      []string{actionsTable},
		Fields: []querykind.Field{
			{Name: "project", Type: querykind.FieldID, Description: "The project."},
			{Name: "key", Type: querykind.FieldString, Description: "The action's idempotency key, unique within the project; it is the id after the project."},
			{Name: "seq", Type: querykind.FieldInteger, Description: "The action's number in the project's recording order."},
			{Name: "kind", Type: querykind.FieldString, Description: "The action's kind."},
			{Name: "stage", Type: querykind.FieldString, Description: "The stage the kind belongs to: build, land or other."},
			{Name: "uses_platform", Type: querykind.FieldBoolean, Description: "True when an action of the kind calls the code hosting platform."},
			{Name: "uses_sandbox", Type: querykind.FieldBoolean, Description: "True when an action of the kind runs in a sandbox."},
			{Name: "target", Type: querykind.FieldString, Description: "The target branch; empty when none."},
			{Name: "entry", Type: querykind.FieldString, Description: "Id of the boarding entry; null when none."},
			{Name: "segment", Type: querykind.FieldString, Description: "Id of the segment; null when none."},
			{Name: "command_id", Type: querykind.FieldString, Description: "The command the action started; null when none."},
			{Name: "step", Type: querykind.FieldString, Description: "The action's own progress text."},
			{Name: "payload", Type: querykind.FieldString, Description: "What the action was asked to do, as JSON text, cut when long."},
			{Name: "result", Type: querykind.FieldString, Description: "What the action produced, as JSON text, cut when long; null until it has."},
			{Name: "attempts", Type: querykind.FieldInteger, Description: "How many tries there have been."},
			{Name: "next_try_at", Type: querykind.FieldTime, Description: "When the next try is due; null when it is due at once."},
			{Name: "first_failed_at", Type: querykind.FieldTime, Description: "When the consecutive failures began; null unless the action fails consecutively."},
			{Name: "blocked_class", Type: querykind.FieldString, Description: "Why the action keeps failing; empty unless it does."},
			{Name: "blocked_directory", Type: querykind.FieldString, Description: "The directory a blocked action concerns; empty when none."},
			{Name: "blocked_credentials", Type: querykind.FieldList, Description: "Names of the credentials a blocked action concerns, never values."},
			{Name: "last_error", Type: querykind.FieldString, Description: "The class of the last failure; empty when none."},
			{Name: "created_at", Type: querykind.FieldTime, Description: "When the action was recorded."},
			{Name: "finished_at", Type: querykind.FieldTime, Description: "When the action finished; null while it has not."},
		},
		Filters: []querykind.Filter{
			{Name: "project", Type: querykind.FieldID, Description: "The project.", Multiple: true},
			{Name: "kind", Type: querykind.FieldString, Description: "The action's kind.", Multiple: true, Values: values},
			{Name: "unfinished", Type: querykind.FieldBoolean, Description: "True keeps the actions that have not finished; false does not filter."},
			{Name: "blocked", Type: querykind.FieldBoolean, Description: "True keeps the actions that carry a blocked class; false does not filter."},
		},
	}
}

func (k actionKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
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
	var f store.ActionFilter
	if f.Projects, err = filterIDs[ids.ProjectID](req.Filter, "project"); err != nil {
		return querykind.Page{}, err
	}
	if f.Kinds, err = filterStrings[train.ActionKind](req.Filter, "kind"); err != nil {
		return querykind.Page{}, err
	}
	unfinished, err := filterBool(req.Filter, "unfinished")
	if err != nil {
		return querykind.Page{}, err
	}
	blocked, err := filterBool(req.Filter, "blocked")
	if err != nil {
		return querykind.Page{}, err
	}
	f.Unfinished = unfinished != nil && *unfinished
	f.Blocked = blocked != nil && *blocked
	var page querykind.Page
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		records, total, readErr := k.s.ActionPage(ctx, tx, f, after, req.Limit+1)
		if readErr != nil {
			return fmt.Errorf("train: listing actions: %w", readErr)
		}
		page.Total = total
		if len(records) > req.Limit {
			records = records[:req.Limit]
			last := records[len(records)-1]
			page.Next = encodeCursor(d.Name, store.Position{Project: last.Project, Number: last.Seq})
		}
		for _, a := range records {
			page.Items = append(page.Items, querykind.Summary{
				ID: recordID(a.Project, string(a.Key)), Title: string(a.Kind), Status: actionStatus(a), Time: a.CreatedAt.UTC(),
			})
		}
		return nil
	})
	if err != nil {
		return querykind.Page{}, err
	}
	return page, nil
}

// actionStatus is finished, blocked or unfinished.
func actionStatus(a store.ActionRecord) string {
	switch {
	case !a.FinishedAt.IsZero():
		return "finished"
	case a.BlockedClass != "":
		return "blocked"
	default:
		return "unfinished"
	}
}

func (k actionKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	project, key, err := splitRecordID(id)
	if err != nil {
		return nil, err
	}
	var rec querykind.Record
	err = inTx(ctx, k.s, tx, func(tx *gorm.DB) error {
		actions, readErr := k.s.Actions(ctx, tx, store.ActionFilter{Projects: []ids.ProjectID{project}, Keys: []ids.IdempotencyKey{ids.IdempotencyKey(key)}})
		if readErr != nil {
			return fmt.Errorf("train: reading an action: %w", readErr)
		}
		if len(actions) == 0 {
			return missing("action", id)
		}
		rec = actionRecord(actions[0])
		return nil
	})
	return rec, err
}

func actionRecord(a store.ActionRecord) querykind.Record {
	var entry, segment, command any
	if a.Entry != 0 {
		entry = string(store.EntryIDOf(a.Entry))
	}
	if a.Segment != 0 {
		segment = string(store.SegmentIDOf(a.Segment))
	}
	if a.CommandID != "" {
		command = string(a.CommandID)
	}
	var result any
	if len(a.Result) > 0 {
		result = cutText(string(a.Result), detailTextLimit)
	}
	credentials := make([]string, len(a.BlockedCredentials))
	for i, c := range a.BlockedCredentials {
		credentials[i] = cutText(c, entryTextLimit)
	}
	return querykind.Record{
		"project": string(a.Project), "key": string(a.Key), "seq": a.Seq, "kind": string(a.Kind),
		"stage": string(a.Kind.Stage()), "uses_platform": a.Kind.UsesPlatform(), "uses_sandbox": a.Kind.UsesSandbox(),
		"target": cutText(a.Target, entryTextLimit), "entry": entry, "segment": segment, "command_id": command,
		"step": cutText(a.Step, entryTextLimit), "payload": cutText(string(a.Payload), detailTextLimit), "result": result,
		"attempts": a.Attempts, "next_try_at": optTime(a.NextTryAt), "first_failed_at": optTime(a.FirstFailedAt),
		"blocked_class": string(a.BlockedClass), "blocked_directory": cutText(a.BlockedDirectory, entryTextLimit),
		"blocked_credentials": credentials, "last_error": cutText(a.LastError, entryTextLimit),
		"created_at": timeText(a.CreatedAt), "finished_at": optTime(a.FinishedAt),
	}
}
