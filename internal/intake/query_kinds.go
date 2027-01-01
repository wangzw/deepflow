package intake

import (
	"context"
	"net/http"

	speedhttp "github.com/vislake/speed/pkg/http"
)

// queryKindsOut is the answer of query_kinds.
type queryKindsOut struct {
	// Kinds is sorted by name.
	Kinds []queryKindOut `json:"kinds"`
}

// queryKindOut describes one kind to a session.
type queryKindOut struct {
	Name        string           `json:"name"`
	Module      string           `json:"module"`
	Description string           `json:"description"`
	Fields      []queryFieldOut  `json:"fields"`
	Filters     []queryFilterOut `json:"filters"`
}

// queryFieldOut is one field of a kind's full record.
type queryFieldOut struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description"`
}

// queryFilterOut is one key query_list accepts in its filter for a kind.
type queryFilterOut struct {
	Name        string `json:"name"`
	Type        string `json:"type"`
	Description string `json:"description"`
	// Values is omitted when the filter takes any value of its type.
	Values []string `json:"values,omitempty"`
	// Multiple reports that the filter also takes an array of its type.
	Multiple bool `json:"multiple"`
}

// queryKindsOperation declares query_kinds: GET, no input.
func queryKindsOperation() speedhttp.Operation[struct{}, queryKindsOut] {
	return speedhttp.NewOperation[struct{}, queryKindsOut](
		"query_kinds", http.MethodGet, "/api/tools/intake/query/kinds",
		"List the query kinds",
		"Returns every kind the query tools accept, sorted by name, with the fields of its records and the filters it accepts.",
		nil,
		speedhttp.Failures(toolFailures(AudienceAll), speedhttp.Response{Status: http.StatusOK, Description: "Every kind."}),
		speedhttp.ExportTool(speedhttp.Tool{
			Servers: []string{mcpServer},
			Description: "List every kind of record the query tools can reach: its name, the module that keeps it, " +
				"the fields of a full record and the filters query_list accepts. Call it before query_list and query_get.",
			ReadOnly:   new(true),
			Idempotent: new(true),
		}),
	)
}

// queryKindsHandler returns the handler of query_kinds, which answers every
// caller alike from r.
func queryKindsHandler(r *queryKindRegistry) func(context.Context, Caller, struct{}) (queryKindsOut, error) {
	return func(context.Context, Caller, struct{}) (queryKindsOut, error) {
		descs := r.descriptors()
		out := queryKindsOut{Kinds: make([]queryKindOut, 0, len(descs))}
		for _, d := range descs {
			k := queryKindOut{
				Name:        d.Name,
				Module:      d.Module,
				Description: d.Description,
				Fields:      make([]queryFieldOut, 0, len(d.Fields)),
				Filters:     make([]queryFilterOut, 0, len(d.Filters)),
			}
			for _, f := range d.Fields {
				k.Fields = append(k.Fields, queryFieldOut{Name: f.Name, Type: string(f.Type), Description: f.Description})
			}
			for _, f := range d.Filters {
				k.Filters = append(k.Filters, queryFilterOut{
					Name:        f.Name,
					Type:        string(f.Type),
					Description: f.Description,
					Values:      f.Values,
					Multiple:    f.Multiple,
				})
			}
			out.Kinds = append(out.Kinds, k)
		}
		return out, nil
	}
}
