package intake

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	speedhttp "github.com/vislake/speed/pkg/http"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryGetIn is the body of query_get.
type queryGetIn struct {
	Kind  string `json:"kind" description:"The kind of the record, as query_kinds names it."`
	ID    string `json:"id" description:"The id of the record, as query_list shows it."`
	Field string `json:"field,omitempty" description:"A text field to read on from a cut; with from."`
	From  int    `json:"from,omitempty" description:"Byte offset in field to continue from, as a truncated entry gives it as next."`
}

// queryGetOut is the answer of query_get.
type queryGetOut struct {
	Record querykind.Record `json:"record"`
	// Truncated lists the text fields that were cut, each with its size and
	// the offset to continue from.
	Truncated []queryTruncated `json:"truncated"`
}

// queryGetOperation declares query_get.
func queryGetOperation() speedhttp.Operation[queryGetIn, queryGetOut] {
	return speedhttp.NewOperation[queryGetIn, queryGetOut](
		"query_get", http.MethodPost, "/api/tools/intake/query/get",
		"Read one record of a kind",
		"Returns the whole record; long text fields are cut and listed in truncated, and an answer over 32 KiB is cut further.",
		&speedhttp.RequestBody{MediaType: "application/json", Description: "The kind, the id and, to read on from a cut, the field and offset.", Required: true},
		queryFailures(speedhttp.Response{
			Status: http.StatusOK, Description: "The record.",
			Body: &speedhttp.Body{MediaType: "application/json"},
		}),
		speedhttp.ExportTool(speedhttp.Tool{
			Servers: []string{mcpServer},
			Description: "Read one whole record of a kind by id. A text field longer than 8 KiB is cut; truncated lists " +
				"each cut field with its size and next, and a second call with field and from=next returns the rest. An answer " +
				"over 32 KiB is cut further: a large value that is not text is left out and listed in truncated with omitted true.",
			ReadOnly:   new(true),
			Idempotent: new(true),
		}),
	)
}

// queryGetHandler returns the handler of query_get, which reads through db
// the kinds of r.
func queryGetHandler(db *gorm.DB, r *queryKindRegistry) func(context.Context, Caller, queryGetIn) (queryGetOut, error) {
	return func(ctx context.Context, _ Caller, in queryGetIn) (queryGetOut, error) {
		switch {
		case in.Kind == "":
			return queryGetOut{}, fmt.Errorf("%w: kind is required", ErrInvalidRequest)
		case in.ID == "":
			return queryGetOut{}, fmt.Errorf("%w: id is required", ErrInvalidRequest)
		case in.Field == "" && in.From != 0:
			return queryGetOut{}, fmt.Errorf("%w: from needs a field", ErrInvalidRequest)
		}
		kind, desc, err := queryResolve(r, in.Kind)
		if err != nil {
			return queryGetOut{}, err
		}
		var rec querykind.Record
		err = queryRead(ctx, db, desc, func(tx *gorm.DB) error {
			var getErr error
			rec, getErr = kind.Get(ctx, tx, in.ID)
			return getErr
		})
		if errors.Is(err, querykind.ErrNotFound) {
			return queryGetOut{}, speedhttp.Fault{
				Status: http.StatusNotFound,
				Type:   queryProblemNotFound,
				Detail: fmt.Sprintf("kind %s has no record %q", in.Kind, in.ID),
			}
		}
		if err != nil {
			return queryGetOut{}, queryModuleFailure(desc, err)
		}
		var out queryGetOut
		from, total := map[string]int{}, map[string]int{}
		if in.Field != "" {
			out.Record, out.Truncated, err = queryContinueField(desc, rec, in.Field, in.From)
			if err != nil {
				return queryGetOut{}, err
			}
		} else {
			out.Record, out.Truncated = queryTruncateRecord(desc, rec)
		}
		for _, f := range desc.Fields {
			if full, ok := rec[f.Name].(string); ok && f.Type == querykind.FieldText {
				total[f.Name] = len(full)
				if f.Name == in.Field {
					from[f.Name] = in.From
				}
			}
		}
		if err = queryBoundGet(&out, from, total); err != nil {
			return queryGetOut{}, queryModuleFailure(desc, fmt.Errorf("record %q: %w", in.ID, err))
		}
		return out, nil
	}
}
