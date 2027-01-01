package assembly

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/intake"
	"github.com/wangzw/deepflow/internal/ledger"
)

// ledgerPage is the size of the pages read from ledger, its largest limit.
const ledgerPage = 1000

// ledgerAdapter implements intake's ports over ledger.Reader.
type ledgerAdapter struct{ reader ledger.Reader }

func newDigestLedger(r ledger.Reader) intake.DigestLedger { return ledgerAdapter{reader: r} }

func newQueryLedgerOverview(r ledger.Reader) intake.QueryLedgerOverview {
	return ledgerAdapter{reader: r}
}

// PendingTail is the latest change of any kind, which bounds every pending
// change.
func (a ledgerAdapter) PendingTail(ctx context.Context, tx *gorm.DB) (uint64, error) {
	n, err := a.reader.LatestChange(ctx, tx, "")
	if err != nil {
		return 0, failure("ledger", "read latest change", err)
	}
	return changePos(n, "read latest change")
}

// PendingChanges reads pages until it has limit pending changes or passes
// upTo, so that it returns none only when none lies in range.
func (a ledgerAdapter) PendingChanges(ctx context.Context, tx *gorm.DB, after, upTo uint64, project ids.ProjectID, limit int) ([]intake.PendingChange, error) {
	next, last := changeNumber(after), changeNumber(upTo)
	var out []intake.PendingChange
	for len(out) < limit && next < last {
		page, err := a.reader.Changes(ctx, tx, ledger.ChangeQuery{Project: project, After: next, Limit: ledgerPage})
		if err != nil {
			return nil, failure("ledger", "read changes", err)
		}
		var kept []ledger.Change
		done := !page.More || page.Next <= next
		for _, c := range page.Changes {
			if c.Number > last {
				done = true
				break
			}
			if c.Kind != ledger.ChangePendingRaised && c.Kind != ledger.ChangePendingWithdrawn {
				continue
			}
			if kept = append(kept, c); len(out)+len(kept) == limit {
				done = true
				break
			}
		}
		changes, err := a.pendingChanges(ctx, tx, kept)
		if err != nil {
			return nil, err
		}
		if out = append(out, changes...); done {
			break
		}
		next = page.Next
	}
	return out, nil
}

// pendingChanges reads the pending items of changes with one Pendings.
func (a ledgerAdapter) pendingChanges(ctx context.Context, tx *gorm.DB, changes []ledger.Change) ([]intake.PendingChange, error) {
	if len(changes) == 0 {
		return nil, nil
	}
	refs := make([]ids.PendingID, len(changes))
	var wanted []ids.PendingID
	for i, c := range changes {
		for _, r := range c.Records {
			if r.Kind == ledger.RecordKindPending {
				refs[i] = ids.PendingID(r.ID)
				break
			}
		}
		if refs[i] == "" {
			return nil, failure("ledger", "read changes", fmt.Errorf("change %d names no pending item", c.Number))
		}
		if !slices.Contains(wanted, refs[i]) {
			wanted = append(wanted, refs[i])
		}
	}
	page, err := a.reader.Pendings(ctx, tx, ledger.PendingFilter{IDs: wanted, Limit: len(wanted)})
	if err != nil {
		return nil, failure("ledger", "read pending items", err)
	}
	out := make([]intake.PendingChange, len(changes))
	for i, c := range changes {
		at := slices.IndexFunc(page.Pendings, func(p ledger.PendingRecord) bool { return p.ID == refs[i] })
		if at < 0 {
			return nil, failure("ledger", "read pending items", fmt.Errorf("pending item %s missing", refs[i]))
		}
		pos, err := changePos(c.Number, "read changes")
		if err != nil {
			return nil, err
		}
		p := page.Pendings[at]
		kind := intake.PendingRaised
		if c.Kind == ledger.ChangePendingWithdrawn {
			kind = intake.PendingWithdrawn
		}
		out[i] = intake.PendingChange{
			Pos: pos, Kind: kind, Pending: string(p.ID), Item: p.Subject.Item,
			Project: p.Subject.Project, Title: p.Question, Open: p.Answer == nil && p.Withdrawn == nil,
		}
	}
	return out, nil
}

// StateCounts counts every item of the project, ended ones included.
func (a ledgerAdapter) StateCounts(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]intake.QueryStateCount, error) {
	counts := map[intake.QueryStateCount]int{}
	f := ledger.ItemFilter{Project: project, Limit: ledgerPage}
	for {
		page, err := a.reader.ListItems(ctx, tx, f)
		if err != nil {
			return nil, failure("ledger", "list items", err)
		}
		for _, it := range page.Items {
			counts[intake.QueryStateCount{Kind: string(it.Kind), State: string(it.Status)}]++
		}
		if page.Next == "" || page.Next == f.Cursor {
			break
		}
		f.Cursor = page.Next
	}
	out := make([]intake.QueryStateCount, 0, len(counts))
	for s, n := range counts {
		s.Count = n
		out = append(out, s)
	}
	slices.SortFunc(out, func(x, y intake.QueryStateCount) int {
		return cmp.Or(cmp.Compare(x.Kind, y.Kind), cmp.Compare(x.State, y.State))
	})
	return out, nil
}

func (a ledgerAdapter) OpenPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]intake.QueryPending, int, error) {
	page, err := a.reader.Pendings(ctx, tx, ledger.PendingFilter{Project: project, Answered: new(false), Withdrawn: new(false), Limit: limit})
	if err != nil {
		return nil, 0, failure("ledger", "read pending items", err)
	}
	out := make([]intake.QueryPending, len(page.Pendings))
	for i, p := range page.Pendings {
		out[i] = intake.QueryPending{ID: string(p.ID), Title: p.Question, Project: p.Subject.Project, Item: p.Subject.Item, RaisedAt: p.RaisedAt}
	}
	return out, page.Total, nil
}

// changeNumber is n as a ledger change number, the largest one when n is
// beyond it.
func changeNumber(n uint64) int64 {
	if n > math.MaxInt64 {
		return math.MaxInt64
	}
	return int64(n)
}

// changePos is the change number n as an intake position; a negative n is a
// failure of op.
func changePos(n int64, op string) (uint64, error) {
	if n < 0 {
		return 0, failure("ledger", op, fmt.Errorf("change number %d", n))
	}
	return uint64(n), nil
}
