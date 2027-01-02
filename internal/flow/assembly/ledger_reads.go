package assembly

import (
	"context"
	"fmt"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/ledger"
)

// pageLimit is the largest page of a paged ledger read and the largest limit
// Changes takes.
const pageLimit = 1000

func (a *ledgerAdapter) ChangeSeq() uint64 { return a.ledger.ChangeSeq() }

// WaitChange returns the ledger's error unchanged, so that ctx.Err() stays
// itself as changeseq.Waiter requires.
func (a *ledgerAdapter) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return a.ledger.WaitChange(ctx, seen)
}

func (a *ledgerAdapter) Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]port.ItemInfo, error) {
	got, err := a.ledger.Items(ctx, tx, items)
	if err != nil {
		return nil, portError("items", err)
	}
	infos, err := convertAll(got, portItemInfo)
	if err != nil {
		return nil, unmappedResult("items", err)
	}
	return infos, nil
}

func (a *ledgerAdapter) OpenItems(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.ItemInfo, error) {
	notEnded := false
	return a.listItems(ctx, tx, ledger.ItemFilter{
		Project: project, Kinds: []ledger.ItemKind{ledger.ItemTask, ledger.ItemUnit}, Ended: &notEnded,
	})
}

// listItems reads every page of the items f selects.
func (a *ledgerAdapter) listItems(ctx context.Context, tx *gorm.DB, f ledger.ItemFilter) ([]port.ItemInfo, error) {
	f.Limit = pageLimit
	out := []port.ItemInfo{}
	for {
		page, err := a.ledger.ListItems(ctx, tx, f)
		if err != nil {
			return nil, portError("list items", err)
		}
		infos, err := convertAll(page.Items, portItemInfo)
		if err != nil {
			return nil, unmappedResult("list items", err)
		}
		out = append(out, infos...)
		if page.Next == "" {
			return out, nil
		}
		f.Cursor = page.Next
	}
}

func (a *ledgerAdapter) Waiters(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	got, err := a.ledger.Waiters(ctx, tx, items)
	if err != nil {
		return nil, portError("waiters", err)
	}
	return got, nil
}

// HoldsNaming reduces the ledger's unreleased holds naming each item to the
// items that carry them.
func (a *ledgerAdapter) HoldsNaming(ctx context.Context, tx *gorm.DB, items []ids.ItemID) (map[ids.ItemID][]ids.ItemID, error) {
	got, err := a.ledger.HoldsNaming(ctx, tx, items)
	if err != nil {
		return nil, portError("holds naming", err)
	}
	out := make(map[ids.ItemID][]ids.ItemID, len(got))
	for named, holds := range got {
		holders := make([]ids.ItemID, 0, len(holds))
		for _, h := range holds {
			holders = append(holders, h.Item)
		}
		slices.Sort(holders)
		out[named] = slices.Compact(holders)
	}
	return out, nil
}

// ProjectPendings reads every page of the project's pending items, answered
// and withdrawn ones included, and keeps those about no item.
func (a *ledgerAdapter) ProjectPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]port.PendingValue, error) {
	records, err := a.pendingRecords(ctx, tx, ledger.PendingFilter{Project: project})
	if err != nil {
		return nil, err
	}
	out := []port.PendingValue{}
	for _, p := range records {
		if p.Subject.Item != "" {
			continue
		}
		v, convErr := portPendingValue(p)
		if convErr != nil {
			return nil, unmappedResult("pendings", convErr)
		}
		out = append(out, v)
	}
	return out, nil
}

// pendingRecords reads every page of the pending items f selects.
func (a *ledgerAdapter) pendingRecords(ctx context.Context, tx *gorm.DB, f ledger.PendingFilter) ([]ledger.PendingRecord, error) {
	f.Limit = pageLimit
	var out []ledger.PendingRecord
	for {
		page, err := a.ledger.Pendings(ctx, tx, f)
		if err != nil {
			return nil, portError("pendings", err)
		}
		out = append(out, page.Pendings...)
		if page.Next == "" {
			return out, nil
		}
		f.Cursor = page.Next
	}
}

// Pending gives *port.NotFoundError itself when the ledger selects nothing
// for id.
func (a *ledgerAdapter) Pending(ctx context.Context, tx *gorm.DB, id ids.PendingID) (port.PendingValue, error) {
	page, err := a.ledger.Pendings(ctx, tx, ledger.PendingFilter{IDs: []ids.PendingID{id}, Limit: 1})
	if err != nil {
		return port.PendingValue{}, portError("pendings", err)
	}
	if len(page.Pendings) == 0 {
		return port.PendingValue{}, &port.NotFoundError{Kind: port.RecordKindPending, ID: string(id)}
	}
	v, err := portPendingValue(page.Pendings[0])
	if err != nil {
		return port.PendingValue{}, unmappedResult("pendings", err)
	}
	return v, nil
}

func (a *ledgerAdapter) EventItem(ctx context.Context, tx *gorm.DB, id ids.EventID) (port.ItemInfo, error) {
	event, err := a.ledger.Event(ctx, tx, id)
	if err != nil {
		return port.ItemInfo{}, portError("event", err)
	}
	infos, err := a.Items(ctx, tx, []ids.ItemID{event.Item})
	if err != nil {
		return port.ItemInfo{}, err
	}
	if len(infos) != 1 {
		return port.ItemInfo{}, fmt.Errorf("ledger items: %d items for one identifier", len(infos))
	}
	return infos[0], nil
}

// DecisionSubject gives *port.NotFoundError itself when the ledger selects
// nothing for id.
func (a *ledgerAdapter) DecisionSubject(ctx context.Context, tx *gorm.DB, id ids.DecisionID) (ids.ProjectID, ids.ItemID, error) {
	page, err := a.ledger.Decisions(ctx, tx, ledger.DecisionFilter{IDs: []ids.DecisionID{id}, Limit: 1})
	if err != nil {
		return "", "", portError("decisions", err)
	}
	if len(page.Decisions) == 0 {
		return "", "", &port.NotFoundError{Kind: port.RecordKindDecision, ID: string(id)}
	}
	d := page.Decisions[0]
	return d.Project, d.Item, nil
}

// Decisions reads every page of the decisions of each item once, one item
// at a time since the ledger's filter takes one; an empty item is skipped,
// since the filter would read it as no filter.
func (a *ledgerAdapter) Decisions(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]port.DecisionValue, error) {
	out := []port.DecisionValue{}
	seen := make(map[ids.ItemID]bool, len(items))
	for _, item := range items {
		if item == "" || seen[item] {
			continue
		}
		seen[item] = true
		f := ledger.DecisionFilter{Item: item, Limit: pageLimit}
		for {
			page, err := a.ledger.Decisions(ctx, tx, f)
			if err != nil {
				return nil, portError("decisions", err)
			}
			values, err := convertAll(page.Decisions, portDecisionValue)
			if err != nil {
				return nil, unmappedResult("decisions", err)
			}
			out = append(out, values...)
			if page.Next == "" {
				break
			}
			f.Cursor = page.Next
		}
	}
	return out, nil
}

func (a *ledgerAdapter) OriginTasks(ctx context.Context, tx *gorm.DB, origin port.Origin) ([]port.ItemInfo, error) {
	if (origin.Requirement == "") == (origin.Report == "") {
		return nil, fmt.Errorf("%w: an origin sets exactly one of requirement and report", port.ErrInvalid)
	}
	return a.listItems(ctx, tx, ledger.ItemFilter{
		Kinds: []ledger.ItemKind{ledger.ItemTask}, Requirement: origin.Requirement, Report: origin.Report,
	})
}

func (a *ledgerAdapter) CheckCycle(ctx context.Context, tx *gorm.DB, p port.CycleProposal) (port.CycleResult, error) {
	proposal, err := ledgerProposal(p)
	if err != nil {
		return port.CycleResult{}, err
	}
	got, err := a.ledger.CheckCycle(ctx, tx, proposal)
	if err != nil {
		return port.CycleResult{}, portError("check cycle", err)
	}
	return port.CycleResult(got), nil
}

func (a *ledgerAdapter) Changes(ctx context.Context, tx *gorm.DB, project ids.ProjectID, after int64, limit int) ([]port.LedgerChange, error) {
	if limit < 1 || limit > pageLimit {
		return nil, fmt.Errorf("%w: a change limit is from 1 to %d", port.ErrInvalid, pageLimit)
	}
	page, err := a.ledger.Changes(ctx, tx, ledger.ChangeQuery{Project: project, After: after, Limit: limit})
	if err != nil {
		return nil, portError("changes", err)
	}
	changes, err := convertAll(page.Changes, portChange)
	if err != nil {
		return nil, unmappedResult("changes", err)
	}
	return changes, nil
}

func (a *ledgerAdapter) Change(ctx context.Context, tx *gorm.DB, number int64) (port.LedgerChange, error) {
	got, err := a.ledger.Change(ctx, tx, number)
	if err != nil {
		return port.LedgerChange{}, portError("change", err)
	}
	c, err := portChange(got)
	if err != nil {
		return port.LedgerChange{}, unmappedResult("change", err)
	}
	return c, nil
}

func (a *ledgerAdapter) LatestChange(ctx context.Context, tx *gorm.DB, project ids.ProjectID) (int64, error) {
	n, err := a.ledger.LatestChange(ctx, tx, project)
	if err != nil {
		return 0, portError("latest change", err)
	}
	return n, nil
}

// unmappedResult is the error of a read whose answer holds a value the
// tables lack; its text names the read and the value.
func unmappedResult(op string, err error) error {
	return &ledgerFailure{text: "ledger " + op + ": " + err.Error(), errs: []error{err}}
}

func convertAll[L, P any](in []L, conv func(L) (P, error)) ([]P, error) {
	out := make([]P, 0, len(in))
	for _, v := range in {
		p, err := conv(v)
		if err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	return out, nil
}

// portItemInfo converts an item; Unit is the item itself for a unit and its
// parent for a work item.
func portItemInfo(it ledger.Item) (port.ItemInfo, error) {
	kind, err := itemKindTable.portOf(it.Kind)
	if err != nil {
		return port.ItemInfo{}, err
	}
	status, err := statusTable.portOf(it.Status)
	if err != nil {
		return port.ItemInfo{}, err
	}
	info := port.ItemInfo{ID: it.ID, Kind: kind, Project: it.Project, Parent: it.Parent, Task: it.Task, Status: status}
	switch kind {
	case port.ItemKindUnit:
		info.Unit = it.ID
	case port.ItemKindWorkItem:
		info.Unit = it.Parent
	}
	return info, nil
}

func portPendingValue(p ledger.PendingRecord) (port.PendingValue, error) {
	kind, err := pendingKindTable.portOf(p.Kind)
	if err != nil {
		return port.PendingValue{}, err
	}
	stops, err := pendingStopsTable.portOf(p.Stops)
	if err != nil {
		return port.PendingValue{}, err
	}
	v := port.PendingValue{
		ID: p.ID, Subject: port.PendingSubject(p.Subject), Kind: kind, Raiser: p.Raiser, Stops: stops,
		RaisedAt: p.RaisedAt, Withdrawn: p.Withdrawn != nil,
	}
	if p.Answer != nil {
		at := p.Answer.At
		v.Answered, v.AnsweredAt, v.Answer = true, &at, p.Answer.Text
	}
	return v, nil
}

// portDecisionValue converts a decision as corrected; the corrections and
// the registrant are dropped.
func portDecisionValue(d ledger.DecisionRecord) (port.DecisionValue, error) {
	source, err := decisionSourceTable.portOf(d.Source)
	if err != nil {
		return port.DecisionValue{}, err
	}
	return port.DecisionValue{
		ID: d.ID, Project: d.Project, Item: d.Item, Source: source, Question: d.Question, Options: slices.Clone(d.Options),
		Choice: d.Choice, Rationale: d.Rationale, Undo: d.Undo, Basis: portBasis(d.Basis),
		RejectedIssues: slices.Clone(d.RejectedIssues), At: d.RegisteredAt,
	}, nil
}

// ledgerProposal converts a cycle proposal; a value outside the port's enums
// fails with port.ErrInvalid.
func ledgerProposal(p port.CycleProposal) (ledger.CycleProposal, error) {
	var out ledger.CycleProposal
	for _, it := range p.Items {
		kind, err := itemKindTable.ledgerOf(it.Kind)
		if err != nil {
			return ledger.CycleProposal{}, err
		}
		out.Items = append(out.Items, ledger.ProposedItem{Ref: it.Ref, Kind: kind, Parent: ledger.ItemRef(it.Parent)})
	}
	for _, c := range p.Constraints {
		key, err := ledgerConstraint(port.Dependency{Kind: c.Kind, Until: c.Until, Blocks: c.Blocks})
		if err != nil {
			return ledger.CycleProposal{}, err
		}
		out.Constraints = append(out.Constraints, ledger.ProposedConstraint{
			Kind: key.Kind, Waiting: ledger.ItemRef(c.Waiting), Counterpart: ledger.ItemRef(c.Counterpart),
			Until: key.Until, Blocks: key.Blocks,
		})
	}
	return out, nil
}

func portChange(c ledger.Change) (port.LedgerChange, error) {
	kind, err := changeKindTable.portOf(c.Kind)
	if err != nil {
		return port.LedgerChange{}, err
	}
	records, err := convertAll(c.Records, portRecordRef)
	if err != nil {
		return port.LedgerChange{}, err
	}
	by, err := portRegistrant(c.By)
	if err != nil {
		return port.LedgerChange{}, err
	}
	detail, err := portChangeDetail(c.Detail)
	if err != nil {
		return port.LedgerChange{}, err
	}
	return port.LedgerChange{
		Number: c.Number, Project: c.Project, Item: c.Item, Kind: kind, Records: records, At: c.At, By: by, Detail: detail,
	}, nil
}

func portRecordRef(r ledger.RecordRef) (port.RecordRef, error) {
	kind, err := recordKindTable.portOf(r.Kind)
	if err != nil {
		return port.RecordRef{}, err
	}
	return port.RecordRef{Kind: kind, ID: r.ID}, nil
}

func portRegistrant(r ledger.Registrant) (port.Registrant, error) {
	kind, err := registrantKindTable.portOf(r.Kind)
	if err != nil {
		return port.Registrant{}, err
	}
	return port.Registrant{Kind: kind, Run: r.Run, Control: r.Control}, nil
}

// portChangeDetail converts the part of a change's detail the port carries:
// the item attributes and a hold's awaiting before and after are dropped.
func portChangeDetail(d ledger.ChangeDetail) (port.ChangeDetail, error) {
	eventKind, err := eventKindTable.portOptional(d.EventKind)
	if err != nil {
		return port.ChangeDetail{}, err
	}
	source, err := decisionSourceTable.portOptional(d.Source)
	if err != nil {
		return port.ChangeDetail{}, err
	}
	status, err := statusTable.portOptional(d.CounterpartStatus)
	if err != nil {
		return port.ChangeDetail{}, err
	}
	out := port.ChangeDetail{
		EventKind: eventKind, Fields: slices.Clone(d.Fields),
		PlanVersionBefore: d.PlanVersionBefore, PlanVersionAfter: d.PlanVersionAfter, Reason: d.Reason,
		Counterpart: d.Counterpart, HoldReason: d.HoldReason, Hold: port.HoldID(d.Hold), Source: source,
		CounterpartStatus: status,
	}
	if d.Constraint != nil {
		dependency, depErr := portDependency(*d.Constraint)
		if depErr != nil {
			return port.ChangeDetail{}, depErr
		}
		out.Constraint = &dependency
	}
	if d.CausedBy != nil {
		ref := port.EventRef(*d.CausedBy)
		out.CausedBy = &ref
	}
	return out, nil
}
