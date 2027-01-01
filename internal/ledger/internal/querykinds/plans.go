package querykinds

import (
	"context"
	"fmt"
	"slices"
	"strconv"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/ledger"
)

const (
	planVersionKindName = ledger.ModuleName + ".plan_version"
	submissionKindName  = ledger.ModuleName + ".submission"
)

// planVersionKind is the kind over plan versions, identified as
// "<item>/<version>" and read through Reader.Plans. A list names the items.
type planVersionKind struct{ r ledger.Reader }

func (planVersionKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        planVersionKindName,
		Module:      ledger.ModuleName,
		Description: "Plan versions of units and interface list versions of tasks with their state. A list needs the filter item.",
		Fields: []querykind.Field{
			{Name: "item", Type: querykind.FieldID, Description: "item the version belongs to"},
			{Name: "version", Type: querykind.FieldInteger, Description: "version number, from 1 per item"},
			{Name: "copy_path", Type: querykind.FieldText, Description: "path of the plan copy"},
			{Name: "digest", Type: querykind.FieldString, Description: "digest of the plan"},
			{Name: "needs_worktree", Type: querykind.FieldBoolean, Description: "whether the plan needs a worktree"},
			{Name: "changes_code", Type: querykind.FieldBoolean, Description: "whether the plan changes code"},
			{Name: "credentials", Type: querykind.FieldList, Description: "names of the credentials the plan names"},
			{Name: "registered_at", Type: querykind.FieldTime, Description: "time the version was registered"},
			{Name: "registered_by", Type: querykind.FieldObject, Description: "who registered the version"},
			{Name: "state", Type: querykind.FieldString, Description: "derived state of the version"},
			{Name: "current", Type: querykind.FieldBoolean, Description: "whether this is the item's current version"},
		},
		Filters: []querykind.Filter{
			{Name: "item", Type: querykind.FieldID, Description: "items whose versions are listed; required", Multiple: true},
			{Name: "state", Type: querykind.FieldString, Description: "version state", Values: texts(ledger.PlanVersionState("").Values()), Multiple: true},
		},
		Tables: []string{"ledger_plan_versions"},
	}
}

func (k planVersionKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	items, err := requiredItems(req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	states, err := enumValues(req.Filter, "state", ledger.PlanVersionState("").Values())
	if err != nil {
		return querykind.Page{}, err
	}
	plans, err := k.r.Plans(ctx, tx, items)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	var versions []ledger.PlanVersion
	for _, p := range plans {
		for _, v := range p.Versions {
			if len(states) == 0 || slices.Contains(states, v.State) {
				versions = append(versions, v)
			}
		}
	}
	page, total, next, err := itemWindow(planVersionKindName, versions, items, req.Cursor, req.Limit,
		func(v ledger.PlanVersion) ids.ItemID { return v.Item }, func(v ledger.PlanVersion) int { return v.Version })
	if err != nil {
		return querykind.Page{}, err
	}
	out := make([]querykind.Summary, len(page))
	for i, v := range page {
		out[i] = querykind.Summary{
			ID: scopedName(v.Item, strconv.Itoa(v.Version)), Title: fmt.Sprintf("version %d", v.Version),
			Status: string(v.State), Time: v.RegisteredAt,
		}
	}
	return querykind.Page{Items: out, Total: total, Next: next}, nil
}

func (k planVersionKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	item, rest, ok := scopedID(id)
	version, numeric := canonicalInt(rest)
	if !ok || !numeric {
		return nil, querykind.ErrNotFound
	}
	plans, err := k.r.Plans(ctx, tx, []ids.ItemID{item})
	if err != nil {
		return nil, getError(err)
	}
	for _, p := range plans {
		for _, v := range p.Versions {
			if p.Item == item && v.Version == version {
				rec, _ := encodeValue(v).(map[string]any)
				rec["current"] = p.Current == version
				return rec, nil
			}
		}
	}
	return nil, querykind.ErrNotFound
}

// submissionKind is the kind over submissions, identified as
// "<item>/<submission>" and read through Reader.Plans. A list names the
// units.
type submissionKind struct{ r ledger.Reader }

func (submissionKind) Descriptor() querykind.Descriptor {
	return querykind.Descriptor{
		Name:        submissionKindName,
		Module:      ledger.ModuleName,
		Description: "Submissions of units with their returns and approvals. A list needs the filter item.",
		Fields: []querykind.Field{
			{Name: "id", Type: querykind.FieldID, Description: "submission identifier"},
			{Name: "unit", Type: querykind.FieldID, Description: "unit the submission belongs to"},
			{Name: "plan_version", Type: querykind.FieldInteger, Description: "plan version the submission is for"},
			{Name: "commits", Type: querykind.FieldObject, Description: "commit range, null for none"},
			{Name: "evidence", Type: querykind.FieldObject, Description: "evidence file, null for none"},
			{Name: "report", Type: querykind.FieldObject, Description: "report file, null for none"},
			{Name: "export", Type: querykind.FieldObject, Description: "export file, null for none"},
			{Name: "size", Type: querykind.FieldObject, Description: "change size, null for none"},
			{Name: "registered_at", Type: querykind.FieldTime, Description: "time the submission was registered"},
			{Name: "registered_by", Type: querykind.FieldObject, Description: "who registered the submission"},
			{Name: "deleted", Type: querykind.FieldBoolean, Description: "whether the submitted event was deleted"},
			{Name: "valid", Type: querykind.FieldBoolean, Description: "whether this is the unit's valid submission"},
			{Name: "returns", Type: querykind.FieldList, Description: "returns aimed at the submission: event, time, kind, issues"},
			{Name: "approvals", Type: querykind.FieldList, Description: "approvals aimed at the submission"},
			{Name: "approved", Type: querykind.FieldBoolean, Description: "whether the unit's valid approval is aimed at this submission"},
		},
		Filters: []querykind.Filter{
			{Name: "item", Type: querykind.FieldID, Description: "units whose submissions are listed; required", Multiple: true},
			{Name: "valid", Type: querykind.FieldBoolean, Description: "true for the valid submissions, false for the others"},
		},
		Tables: []string{"ledger_submissions"},
	}
}

// submissionRow is a submission with its position among its unit's
// submissions and what the unit's plans say about it.
type submissionRow struct {
	ledger.Submission
	ordinal  int
	valid    bool
	approved bool
}

// submissionRows lists the submissions of plans in their order.
func submissionRows(plans ledger.ItemPlans) []submissionRow {
	rows := make([]submissionRow, len(plans.Submissions))
	for i, s := range plans.Submissions {
		rows[i] = submissionRow{
			Submission: s, ordinal: i + 1, valid: s.ID == plans.ValidSubmission,
			approved: plans.ValidApproval != nil && plans.ValidApproval.Submission == s.ID,
		}
	}
	return rows
}

func (k submissionKind) List(ctx context.Context, tx *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	if err := querykind.CheckFilter(k.Descriptor(), req.Filter); err != nil {
		return querykind.Page{}, err
	}
	items, err := requiredItems(req.Filter)
	if err != nil {
		return querykind.Page{}, err
	}
	valid, err := boolValue(req.Filter, "valid")
	if err != nil {
		return querykind.Page{}, err
	}
	plans, err := k.r.Plans(ctx, tx, items)
	if err != nil {
		return querykind.Page{}, readError(err)
	}
	var rows []submissionRow
	for _, p := range plans {
		for _, r := range submissionRows(p) {
			if valid == nil || r.valid == *valid {
				rows = append(rows, r)
			}
		}
	}
	page, total, next, err := itemWindow(submissionKindName, rows, items, req.Cursor, req.Limit,
		func(r submissionRow) ids.ItemID { return r.Unit }, func(r submissionRow) int { return r.ordinal })
	if err != nil {
		return querykind.Page{}, err
	}
	out := make([]querykind.Summary, len(page))
	for i, r := range page {
		status := "not-valid"
		switch {
		case r.Deleted:
			status = "deleted"
		case r.valid:
			status = "valid"
		}
		out[i] = querykind.Summary{
			ID: scopedName(r.Unit, string(r.ID)), Title: fmt.Sprintf("version %d", r.PlanVersion),
			Status: status, Time: r.RegisteredAt,
		}
	}
	return querykind.Page{Items: out, Total: total, Next: next}, nil
}

func (k submissionKind) Get(ctx context.Context, tx *gorm.DB, id string) (querykind.Record, error) {
	item, rest, ok := scopedID(id)
	if !ok {
		return nil, querykind.ErrNotFound
	}
	sub, err := ids.Parse[ids.SubmissionID](rest)
	if err != nil {
		return nil, querykind.ErrNotFound
	}
	plans, err := k.r.Plans(ctx, tx, []ids.ItemID{item})
	if err != nil {
		return nil, getError(err)
	}
	for _, p := range plans {
		for _, r := range submissionRows(p) {
			if p.Item == item && r.ID == sub {
				rec, _ := encodeValue(r.Submission).(map[string]any)
				rec["valid"], rec["approved"] = r.valid, r.approved
				return rec, nil
			}
		}
	}
	return nil, querykind.ErrNotFound
}
