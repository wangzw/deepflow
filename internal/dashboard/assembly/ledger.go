package assembly

import (
	"context"
	"errors"
	"slices"
	"strconv"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ledgerPage is the page size of the ledger's paged queries, the most it
// takes.
const ledgerPage = 1000

var (
	itemKinds = map[ledger.ItemKind]dashboard.ItemKind{
		ledger.ItemTask: dashboard.ItemTask,
		ledger.ItemUnit: dashboard.ItemUnit,
	}
	eventEndKinds = map[ledger.EventKind]dashboard.EndKind{
		ledger.EventCompleted: dashboard.EndCompleted,
		ledger.EventCancelled: dashboard.EndCancelled,
	}
	recentChangeKinds = []ledger.ChangeKind{ledger.ChangeEvent, ledger.ChangePendingRaised, ledger.ChangePendingAnswered}
	recentEventKinds  = []ledger.EventKind{ledger.EventLanded, ledger.EventCompleted, ledger.EventCancelled}
)

// unmapped is the failure of a ledger value that a table does not know; its
// text names the field, never the value.
func unmapped(field string) error { return failure("ledger", "map "+field, errUnknownValue) }

// readItems returns the items among want that the ledger knows, in ascending
// order of identifier without repeats. Reader.Items fails on an unknown identifier, so each
// one it names is dropped and the call repeated.
func readItems(ctx context.Context, tx *gorm.DB, r ledger.Reader, want []ids.ItemID) ([]ledger.Item, error) {
	want = slices.Clone(want)
	slices.Sort(want)
	want = slices.Compact(want)
	for len(want) > 0 {
		items, err := r.Items(ctx, tx, want)
		var missing *ledger.NotFoundError
		if !errors.As(err, &missing) || missing.Kind != ledger.RecordKindItem {
			return items, err
		}
		i := slices.Index(want, ids.ItemID(missing.ID))
		if i < 0 {
			return nil, err
		}
		want = slices.Delete(want, i, i+1)
	}
	return nil, nil
}

// readPendings reads every page of the pending items f selects.
func readPendings(ctx context.Context, tx *gorm.DB, r ledger.Reader, f ledger.PendingFilter) ([]ledger.PendingRecord, error) {
	f.Limit = ledgerPage
	var out []ledger.PendingRecord
	for {
		page, err := r.Pendings(ctx, tx, f)
		if err != nil {
			return nil, failure("ledger", "read pending items", err)
		}
		out = append(out, page.Pendings...)
		if page.Next == "" {
			return out, nil
		}
		f.Cursor = page.Next
	}
}

type itemLookup struct{ ledger ledger.Reader }

func newItemLookup(r ledger.Reader) dashboard.ItemLookup { return itemLookup{ledger: r} }

// Items labels the tasks and units among items; a work item and an item the
// ledger does not know are left out. The result is in ascending order of
// identifier.
func (a itemLookup) Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]dashboard.ItemLabel, error) {
	found, err := readItems(ctx, tx, a.ledger, items)
	if err != nil {
		return nil, failure("ledger", "read items", err)
	}
	out := make([]dashboard.ItemLabel, 0, len(found))
	for _, it := range found {
		kind, ok := itemKinds[it.Kind]
		if !ok {
			if it.Kind == ledger.ItemWorkItem {
				continue
			}
			return nil, unmapped("item kind")
		}
		label := dashboard.ItemLabel{ID: it.ID, Kind: kind, Project: it.Project, Title: it.Title}
		if it.Issue != nil {
			label.Issue = &dashboard.Ref{Text: it.Issue.Ref, URL: it.Issue.Link}
		}
		out = append(out, label)
	}
	return out, nil
}

type pendings struct{ ledger ledger.Reader }

func newPendings(r ledger.Reader) pendings { return pendings{ledger: r} }

// PendingQuestions returns the question and item of each pending item among
// list that the ledger knows.
func (a pendings) PendingQuestions(ctx context.Context, tx *gorm.DB, list []ids.PendingID) ([]dashboard.PendingQuestion, error) {
	if len(list) == 0 {
		return nil, nil
	}
	records, err := readPendings(ctx, tx, a.ledger, ledger.PendingFilter{IDs: list})
	if err != nil {
		return nil, err
	}
	out := make([]dashboard.PendingQuestion, 0, len(records))
	for _, p := range records {
		out = append(out, dashboard.PendingQuestion{ID: p.ID, Item: p.Subject.Item, Question: p.Question})
	}
	return out, nil
}

// OpenPendings returns the pending items of project, of every project when it
// is empty, that are neither answered nor withdrawn.
func (a pendings) OpenPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.PendingFact, error) {
	no := false
	records, err := readPendings(ctx, tx, a.ledger, ledger.PendingFilter{Project: project, Answered: &no, Withdrawn: &no})
	if err != nil {
		return nil, err
	}
	out := make([]dashboard.PendingFact, 0, len(records))
	for _, p := range records {
		out = append(out, dashboard.PendingFact{
			ID: p.ID, Question: p.Question, Background: p.Background, Options: p.Options,
			Recommendation: p.Recommendation, Raiser: p.Raiser, Project: p.Subject.Project,
			Item: p.Subject.Item, TargetBranch: p.Subject.TargetBranch, Credential: p.Subject.Credential,
			Report: p.Subject.Report, RaisedAt: p.RaisedAt,
		})
	}
	return out, nil
}

// HeldForPending returns the unreleased holds of project, of every project when
// it is empty, that wait for the answer to a pending item.
func (a pendings) HeldForPending(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]dashboard.PendingHoldFact, error) {
	holds, err := a.ledger.Holds(ctx, tx, ledger.HoldFilter{Project: project})
	if err != nil {
		return nil, failure("ledger", "read holds", err)
	}
	var out []dashboard.PendingHoldFact
	for _, h := range holds {
		if h.Released == nil && h.Awaiting.Pending != "" {
			out = append(out, dashboard.PendingHoldFact{Pending: h.Awaiting.Pending, Item: h.Item})
		}
	}
	return out, nil
}

type recentLedger struct{ ledger ledger.Reader }

func newRecentLedger(r ledger.Reader) dashboard.RecentLedgerPort { return recentLedger{ledger: r} }

// recentCandidate is a fact and the event whose reason becomes its detail.
type recentCandidate struct {
	fact  dashboard.LedgerEventFact
	event ids.EventID
}

// RecentLedger returns the newest unit landed, unit ended, pending raised and
// pending answered changes. Events of tasks and work items, and deleted
// events, count among the ledger's latest changes but are not facts, so the
// query widens until it has limit facts or the ledger has no more.
func (a recentLedger) RecentLedger(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]dashboard.LedgerEventFact, error) {
	if limit <= 0 {
		return nil, nil
	}
	events := make(map[ids.EventID]ledger.EventRecord)
	var cands []recentCandidate
	for n := min(limit, ledgerPage); ; n = min(n*2, ledgerPage) {
		changes, err := a.ledger.RecentChanges(ctx, tx, ledger.RecentQuery{
			Project: project, Kinds: recentChangeKinds, EventKinds: recentEventKinds, Limit: n,
		})
		if err != nil {
			return nil, failure("ledger", "read recent changes", err)
		}
		if cands, err = a.candidates(ctx, tx, changes); err != nil {
			return nil, err
		}
		if cands, err = a.withoutDeleted(ctx, tx, cands, limit, events); err != nil {
			return nil, err
		}
		if len(cands) >= limit || len(changes) < n || n >= ledgerPage {
			break
		}
	}
	return a.withDetails(ctx, tx, cands)
}

// withoutDeleted keeps at most limit of cands, in order, leaving out those
// whose event was deleted; the reason of a kept event becomes its detail.
// events holds the events already read, so each is read once.
func (a recentLedger) withoutDeleted(ctx context.Context, tx *gorm.DB, cands []recentCandidate, limit int, events map[ids.EventID]ledger.EventRecord) ([]recentCandidate, error) {
	out := make([]recentCandidate, 0, min(len(cands), limit))
	for _, c := range cands {
		if len(out) == limit {
			break
		}
		if c.event != "" {
			ev, ok := events[c.event]
			if !ok {
				var err error
				if ev, err = a.ledger.Event(ctx, tx, c.event); err != nil {
					return nil, failure("ledger", "read event", err)
				}
				events[c.event] = ev
			}
			if ev.Deleted != nil {
				continue
			}
			c.fact.Detail = ev.By.Reason
		}
		out = append(out, c)
	}
	return out, nil
}

func (a recentLedger) candidates(ctx context.Context, tx *gorm.DB, changes []ledger.Change) ([]recentCandidate, error) {
	var items []ids.ItemID
	for _, c := range changes {
		if c.Kind == ledger.ChangeEvent {
			items = append(items, c.Item)
		}
	}
	found, err := readItems(ctx, tx, a.ledger, items)
	if err != nil {
		return nil, failure("ledger", "read items", err)
	}
	units := make(map[ids.ItemID]bool)
	for _, it := range found {
		units[it.ID] = it.Kind == ledger.ItemUnit
	}
	var out []recentCandidate
	for _, c := range changes {
		fact := dashboard.LedgerEventFact{ID: strconv.FormatInt(c.Number, 10), At: c.At, Project: c.Project, Item: c.Item}
		cand := recentCandidate{}
		switch c.Kind {
		case ledger.ChangeEvent:
			if !units[c.Item] {
				continue
			}
			if c.Detail.EventKind == ledger.EventLanded {
				fact.Kind = dashboard.RecentUnitLanded
			} else {
				end, ok := eventEndKinds[c.Detail.EventKind]
				if !ok {
					return nil, unmapped("event kind")
				}
				fact.Kind, fact.Outcome = dashboard.RecentUnitEnded, string(end)
			}
			cand.event = ids.EventID(recordID(c, ledger.RecordKindEvent))
		case ledger.ChangePendingRaised:
			fact.Kind, fact.Pending = dashboard.RecentPendingRaised, ids.PendingID(recordID(c, ledger.RecordKindPending))
		case ledger.ChangePendingAnswered:
			fact.Kind, fact.Pending = dashboard.RecentPendingAnswered, ids.PendingID(recordID(c, ledger.RecordKindPending))
		default:
			return nil, unmapped("change kind")
		}
		cand.fact = fact
		out = append(out, cand)
	}
	return out, nil
}

func recordID(c ledger.Change, kind ledger.RecordKind) string {
	for _, r := range c.Records {
		if r.Kind == kind {
			return r.ID
		}
	}
	return ""
}

// withDetails fills in the detail of each fact of a pending item: the reason
// of a raised one, the user's answer to an answered one.
func (a recentLedger) withDetails(ctx context.Context, tx *gorm.DB, cands []recentCandidate) ([]dashboard.LedgerEventFact, error) {
	var want []ids.PendingID
	for _, c := range cands {
		if c.fact.Pending != "" {
			want = append(want, c.fact.Pending)
		}
	}
	byID := make(map[ids.PendingID]ledger.PendingRecord)
	if len(want) > 0 {
		records, err := readPendings(ctx, tx, a.ledger, ledger.PendingFilter{IDs: want})
		if err != nil {
			return nil, err
		}
		for _, p := range records {
			byID[p.ID] = p
		}
	}
	out := make([]dashboard.LedgerEventFact, 0, len(cands))
	for _, c := range cands {
		f := c.fact
		if p, ok := byID[f.Pending]; ok {
			f.Detail = p.By.Reason
			if f.Kind == dashboard.RecentPendingAnswered && p.Answer != nil {
				f.Detail = p.Answer.Text
			}
		}
		out = append(out, f)
	}
	return out, nil
}
