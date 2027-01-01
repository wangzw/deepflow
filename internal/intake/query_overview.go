package intake

import (
	"context"
	"fmt"
	"net/http"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryMaxOverviewList bounds each list of a query_overview answer, so that
// the answer stays well below the output limit of the MCP client; the list's
// total tells how many there are.
const queryMaxOverviewList = 100

// QueryStateCount is the number of items of one kind in one derived state.
type QueryStateCount struct {
	Kind, State string
	Count       int
}

// QueryPending is a pending item that has no answer yet.
type QueryPending struct {
	ID, Title string
	Project   ids.ProjectID
	Item      ids.ItemID
	RaisedAt  time.Time
}

// QueryAnomaly is a current anomaly.
type QueryAnomaly struct {
	Key, Summary  string
	Since         time.Time
	StopsDispatch bool
	Affected      []string
}

// QueryWaitingUnit is a unit that waits, with what it waits for.
type QueryWaitingUnit struct {
	Unit    ids.ItemID
	Project ids.ProjectID
	Waits   []string
}

// QueryDispatch tells whether dispatch is stopped for Project, or for the
// whole service when Project is empty.
type QueryDispatch struct {
	Project ids.ProjectID
	Stopped bool
	Reasons []string
	Since   time.Time
}

// QueryLedgerOverview reads the ledger's part of the overview. It is exported
// for intake's assembly, whose adapter over ledger implements it. An empty
// project means every project; tx is the query's read-only transaction;
// OpenPendings returns at most limit entries and the total.
type QueryLedgerOverview interface {
	StateCounts(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]QueryStateCount, error)
	OpenPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]QueryPending, int, error)
}

// QueryReconcileOverview reads the anomalies and the waiting units. It is
// exported for intake's assembly, whose adapter over reconcile implements it.
// An empty project means every project; tx is the query's read-only
// transaction; each method returns at most limit entries and the total.
type QueryReconcileOverview interface {
	Anomalies(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]QueryAnomaly, int, error)
	WaitingUnits(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]QueryWaitingUnit, int, error)
}

// QueryFlowOverview reads whether dispatch is stopped. It is exported for
// intake's assembly, whose adapter over flow implements it. An empty project
// gives every project and the service-wide entry; tx is the query's read-only
// transaction.
type QueryFlowOverview interface {
	Dispatch(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]QueryDispatch, error)
}

// queryOverviewIn is the body of query_overview.
type queryOverviewIn struct {
	Project string `json:"project,omitempty" description:"The project; empty for every project."`
}

// queryOverviewOut is the answer of query_overview.
type queryOverviewOut struct {
	Project string          `json:"project"`
	States  []queryStateOut `json:"states"`
	// StatesTruncated and DispatchTruncated report that entries of the two
	// lists without a total were left out.
	StatesTruncated   bool                `json:"states_truncated,omitempty"`
	Pending           queryPendingListOut `json:"pending"`
	Anomalies         queryAnomalyListOut `json:"anomalies"`
	Waiting           queryWaitingListOut `json:"waiting"`
	Dispatch          []queryDispatchOut  `json:"dispatch"`
	DispatchTruncated bool                `json:"dispatch_truncated,omitempty"`
	// Truncated reports that lists were cut to keep the answer within
	// queryMaxReply; each cut list carries its own marker.
	Truncated bool `json:"truncated,omitempty"`
}

type queryStateOut struct {
	Kind  string `json:"kind"`
	State string `json:"state"`
	Count int    `json:"count"`
}

type queryPendingListOut struct {
	Items []queryPendingOut `json:"items"`
	Total int               `json:"total"`
	// Truncated reports that Items holds fewer entries than Total.
	Truncated bool `json:"truncated,omitempty"`
}

type queryPendingOut struct {
	ID       string    `json:"id"`
	Title    string    `json:"title"`
	Project  string    `json:"project"`
	Item     string    `json:"item"`
	RaisedAt time.Time `json:"raised_at"`
}

type queryAnomalyListOut struct {
	Items []queryAnomalyOut `json:"items"`
	Total int               `json:"total"`
	// Truncated reports that Items holds fewer entries than Total.
	Truncated bool `json:"truncated,omitempty"`
}

type queryAnomalyOut struct {
	Key           string    `json:"key"`
	Summary       string    `json:"summary"`
	Since         time.Time `json:"since"`
	StopsDispatch bool      `json:"stops_dispatch"`
	Affected      []string  `json:"affected"`
}

type queryWaitingListOut struct {
	Items []queryWaitingOut `json:"items"`
	Total int               `json:"total"`
	// Truncated reports that Items holds fewer entries than Total.
	Truncated bool `json:"truncated,omitempty"`
}

type queryWaitingOut struct {
	Unit    string   `json:"unit"`
	Project string   `json:"project"`
	Waits   []string `json:"waits"`
}

type queryDispatchOut struct {
	// Project is empty for the service-wide entry.
	Project string   `json:"project"`
	Stopped bool     `json:"stopped"`
	Reasons []string `json:"reasons"`
	// Since is left out when the module gives no time.
	Since time.Time `json:"since,omitzero"`
}

// queryOverviewOperation declares query_overview.
func queryOverviewOperation() speedhttp.Operation[queryOverviewIn, queryOverviewOut] {
	return speedhttp.NewOperation[queryOverviewIn, queryOverviewOut](
		"query_overview", http.MethodPost, "/api/tools/intake/query/overview",
		"Overview of a project or of every project",
		"Returns item counts by state, pending items without an answer, current anomalies, waiting units and whether dispatch is stopped.",
		&speedhttp.RequestBody{MediaType: "application/json", Description: "The project; no body or an empty project for every project."},
		speedhttp.Failures(toolFailures(AudienceAll),
			speedhttp.Response{
				Status: http.StatusOK, Description: "The overview.",
				Body: &speedhttp.Body{MediaType: "application/json"},
			},
			speedhttp.ProblemResponseOf(http.StatusBadGateway, "A module the overview reads failed; the detail names the module.", queryProblemModuleFailed),
		),
		speedhttp.ExportTool(speedhttp.Tool{
			Servers: []string{mcpServer},
			Description: "Overview of one project, or of every project when project is empty: item counts by state, " +
				"pending items without an answer, current anomalies, the waiting units and what each waits for, " +
				"and whether dispatch is stopped. Each list holds at most 100 entries, titles and summaries at most 200 characters, and the " +
				"answer at most 32 KiB; a list that lost entries carries truncated true, and the answer does too when the size cut it.",
			ReadOnly:   new(true),
			Idempotent: new(true),
		}),
	)
}

// queryOverviewHandler returns the handler of query_overview, which reads
// every part through the three ports in one read-only transaction on db.
func queryOverviewHandler(db *gorm.DB, ledger QueryLedgerOverview, reconcile QueryReconcileOverview, flow QueryFlowOverview) func(context.Context, Caller, queryOverviewIn) (queryOverviewOut, error) {
	return func(ctx context.Context, _ Caller, in queryOverviewIn) (queryOverviewOut, error) {
		var project ids.ProjectID
		if in.Project != "" {
			var err error
			if project, err = ids.Parse[ids.ProjectID](in.Project); err != nil {
				return queryOverviewOut{}, fmt.Errorf("%w: project: %w", ErrInvalidRequest, err)
			}
		}
		var (
			states                                []QueryStateCount
			pending                               []QueryPending
			anomalies                             []QueryAnomaly
			waiting                               []QueryWaitingUnit
			dispatch                              []QueryDispatch
			pendingTotal, anomalyTotal, waitTotal int
		)
		err := dbtx.ReadOnly(ctx, db, nil, func(tx *gorm.DB) error {
			const limit = queryMaxOverviewList
			parts := []struct {
				module string
				read   func() error
			}{
				{"ledger", func() (err error) { states, err = ledger.StateCounts(ctx, tx, project); return err }},
				{"ledger", func() (err error) {
					pending, pendingTotal, err = ledger.OpenPendings(ctx, tx, project, limit)
					return err
				}},
				{"reconcile", func() (err error) {
					anomalies, anomalyTotal, err = reconcile.Anomalies(ctx, tx, project, limit)
					return err
				}},
				{"reconcile", func() (err error) {
					waiting, waitTotal, err = reconcile.WaitingUnits(ctx, tx, project, limit)
					return err
				}},
				{"flow", func() (err error) { dispatch, err = flow.Dispatch(ctx, tx, project); return err }},
			}
			for _, p := range parts {
				if err := p.read(); err != nil {
					return queryModuleFailure(querykind.Descriptor{Module: p.module}, err)
				}
			}
			return nil
		})
		if err != nil {
			return queryOverviewOut{}, err
		}
		out := queryOverviewOut{Project: in.Project}
		states, out.StatesTruncated = queryCapList(states, len(states))
		out.States = queryMapAll(states, func(s QueryStateCount) queryStateOut { return queryStateOut(s) })
		dispatch, out.DispatchTruncated = queryCapList(dispatch, len(dispatch))
		out.Dispatch = queryMapAll(dispatch, func(d QueryDispatch) queryDispatchOut {
			return queryDispatchOut{Project: string(d.Project), Stopped: d.Stopped, Reasons: append([]string{}, d.Reasons...), Since: d.Since.UTC()}
		})
		pending, out.Pending.Total, out.Pending.Truncated = queryCapTotal(pending, pendingTotal)
		out.Pending.Items = queryMapAll(pending, func(p QueryPending) queryPendingOut {
			return queryPendingOut{ID: p.ID, Title: queryCut(p.Title, queryMaxTitle), Project: string(p.Project), Item: string(p.Item), RaisedAt: p.RaisedAt.UTC()}
		})
		anomalies, out.Anomalies.Total, out.Anomalies.Truncated = queryCapTotal(anomalies, anomalyTotal)
		out.Anomalies.Items = queryMapAll(anomalies, func(a QueryAnomaly) queryAnomalyOut {
			return queryAnomalyOut{Key: a.Key, Summary: queryCut(a.Summary, queryMaxTitle), Since: a.Since.UTC(), StopsDispatch: a.StopsDispatch, Affected: append([]string{}, a.Affected...)}
		})
		waiting, out.Waiting.Total, out.Waiting.Truncated = queryCapTotal(waiting, waitTotal)
		out.Waiting.Items = queryMapAll(waiting, func(w QueryWaitingUnit) queryWaitingOut {
			return queryWaitingOut{Unit: string(w.Unit), Project: string(w.Project), Waits: append([]string{}, w.Waits...)}
		})
		if err := queryBoundOverview(&out); err != nil {
			return queryOverviewOut{}, queryModuleFailure(querykind.Descriptor{Module: "intake"}, err)
		}
		return out, nil
	}
}

// queryCapList keeps at most queryMaxOverviewList items and reports whether
// it left some out.
func queryCapList[T any](items []T, total int) ([]T, bool) {
	return items[:min(len(items), queryMaxOverviewList)], len(items) > queryMaxOverviewList || total > len(items)
}

// queryCapTotal is queryCapList for a list that has a total: the total it
// returns is never below the number of items the port gave.
func queryCapTotal[T any](items []T, total int) ([]T, int, bool) {
	kept, cut := queryCapList(items, total)
	return kept, max(total, len(items)), cut
}

// queryBoundOverview takes entries off the end of the longest list, ten
// percent at a time, until the encoded answer fits queryMaxReply. It marks
// each list it shortens and the answer.
func queryBoundOverview(out *queryOverviewOut) error {
	lists := []struct {
		length func() int
		drop   func(n int)
	}{
		{func() int { return len(out.States) }, func(n int) { out.States, out.StatesTruncated = out.States[:len(out.States)-n], true }},
		{func() int { return len(out.Dispatch) }, func(n int) { out.Dispatch, out.DispatchTruncated = out.Dispatch[:len(out.Dispatch)-n], true }},
		{func() int { return len(out.Pending.Items) }, func(n int) {
			out.Pending.Items, out.Pending.Truncated = out.Pending.Items[:len(out.Pending.Items)-n], true
		}},
		{func() int { return len(out.Anomalies.Items) }, func(n int) {
			out.Anomalies.Items, out.Anomalies.Truncated = out.Anomalies.Items[:len(out.Anomalies.Items)-n], true
		}},
		{func() int { return len(out.Waiting.Items) }, func(n int) {
			out.Waiting.Items, out.Waiting.Truncated = out.Waiting.Items[:len(out.Waiting.Items)-n], true
		}},
	}
	for {
		size, err := queryEncodedLen(out)
		if err != nil {
			return err
		}
		if size <= queryMaxReply {
			return nil
		}
		longest := &lists[0]
		for i := range lists {
			if lists[i].length() > longest.length() {
				longest = &lists[i]
			}
		}
		n := longest.length()
		if n == 0 {
			return fmt.Errorf("the overview has %d bytes without any list entry, limit %d", size, queryMaxReply)
		}
		longest.drop(max(1, n/10))
		out.Truncated = true
	}
}

// queryMapAll applies f to every element of in; the result is never nil.
func queryMapAll[T, U any](in []T, f func(T) U) []U {
	out := make([]U, 0, len(in))
	for _, v := range in {
		out = append(out, f(v))
	}
	return out
}
