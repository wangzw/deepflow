package intake

import (
	"context"
	"fmt"
	"net/http"
	"time"

	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/querykind"
)

const (
	// queryDefaultLimit is the page size when the caller gives none.
	queryDefaultLimit = 50
	// queryMaxLimit bounds one page so that the answer stays well below the
	// output limit of the MCP client.
	queryMaxLimit = 100
	// queryMaxTitle bounds a summary title in characters.
	queryMaxTitle = 200
)

// queryListIn is the body of query_list.
type queryListIn struct {
	Kind   string         `json:"kind" description:"The kind to list, as query_kinds names it."`
	Filter map[string]any `json:"filter,omitempty" description:"Filter keys and values as the kind's filters declare them."`
	Cursor string         `json:"cursor,omitempty" description:"The next value of the previous page; empty for the first page."`
	Limit  int            `json:"limit,omitempty" description:"Page size: 0 means 50, at most 100."`
}

// queryListOut is the answer of query_list.
type queryListOut struct {
	Items []queryItemOut `json:"items"`
	// Total counts every match, not only this page.
	Total int `json:"total"`
	// Next is the cursor of the next page, empty on the last.
	Next string `json:"next"`
}

// queryItemOut is the short form of one record.
type queryItemOut struct {
	ID     string    `json:"id"`
	Title  string    `json:"title"`
	Status string    `json:"status"`
	Time   time.Time `json:"time"`
}

// queryListOperation declares query_list.
func queryListOperation() speedhttp.Operation[queryListIn, queryListOut] {
	return speedhttp.NewOperation[queryListIn, queryListOut](
		"query_list", http.MethodPost, "/api/tools/intake/query/list",
		"List the records of a kind",
		"Returns one page of short summaries of the records of a kind that match the filter.",
		&speedhttp.RequestBody{MediaType: "application/json", Description: "The kind, the filter and the page.", Required: true},
		queryFailures(speedhttp.Response{
			Status: http.StatusOK, Description: "One page of summaries.",
			Body: &speedhttp.Body{MediaType: "application/json"},
		}),
		speedhttp.ExportTool(speedhttp.Tool{
			Servers: []string{mcpServer},
			Description: "List the records of one kind, newest first where the kind has an order, as short summaries " +
				"(id, title, status, time). Use query_kinds for the kinds and their filters, and query_get for a whole record.",
			ReadOnly:   new(true),
			Idempotent: new(true),
		}),
	)
}

// queryRead runs fn in a read-only transaction on db, or with a nil
// transaction for a kind that opens its own.
func queryRead(ctx context.Context, db *gorm.DB, d querykind.Descriptor, fn func(tx *gorm.DB) error) error {
	if d.OwnTransaction {
		return fn(nil)
	}
	return dbtx.ReadOnly(ctx, db, nil, fn)
}

// queryListHandler returns the handler of query_list, which reads through db
// the kinds of r.
func queryListHandler(db *gorm.DB, r *queryKindRegistry) func(context.Context, Caller, queryListIn) (queryListOut, error) {
	return func(ctx context.Context, _ Caller, in queryListIn) (queryListOut, error) {
		if in.Kind == "" {
			return queryListOut{}, fmt.Errorf("%w: kind is required", ErrInvalidRequest)
		}
		limit := in.Limit
		switch {
		case limit < 0:
			return queryListOut{}, fmt.Errorf("%w: limit %d is negative", ErrInvalidRequest, limit)
		case limit == 0:
			limit = queryDefaultLimit
		case limit > queryMaxLimit:
			limit = queryMaxLimit
		}
		kind, desc, err := queryResolve(r, in.Kind)
		if err != nil {
			return queryListOut{}, err
		}
		if err = querykind.CheckFilter(desc, in.Filter); err != nil {
			return queryListOut{}, queryInvalidFilter(err)
		}
		var page querykind.Page
		err = queryRead(ctx, db, desc, func(tx *gorm.DB) error {
			var listErr error
			page, listErr = kind.List(ctx, tx, querykind.ListRequest{Filter: in.Filter, Cursor: in.Cursor, Limit: limit})
			return listErr
		})
		if err != nil {
			return queryListOut{}, queryModuleFailure(desc, err)
		}
		out := queryListOut{Items: make([]queryItemOut, 0, len(page.Items)), Total: page.Total, Next: page.Next}
		for _, s := range page.Items {
			out.Items = append(out.Items, queryItemOut{ID: s.ID, Title: queryCut(s.Title, queryMaxTitle), Status: s.Status, Time: s.Time.UTC()})
		}
		return out, nil
	}
}

// queryCut shortens s to at most n characters, ending in an ellipsis when it
// cut anything.
func queryCut(s string, n int) string {
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	return string(rs[:n-1]) + "…"
}
