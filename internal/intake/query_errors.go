package intake

import (
	"errors"
	"fmt"
	"net/http"

	speedhttp "github.com/vislake/speed/pkg/http"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// The problem types of the query tools, beside the ones every tool shares.
const (
	queryProblemUnknownKind   = "intake.unknown-kind"
	queryProblemNotFound      = "intake.not-found"
	queryProblemInvalidFilter = "intake.invalid-filter"
	queryProblemModuleFailed  = "intake.module-failed"
)

// queryFailures returns the failure responses of a query operation, with ok as
// its success response. Two problem types share 404 and two share 422: the
// declaration names the first of each, and a handler answers with the other
// as an http.Fault of the same status.
func queryFailures(ok speedhttp.Response) []speedhttp.Response {
	return speedhttp.Failures(toolFailures(AudienceAll), ok,
		speedhttp.ProblemResponseOf(http.StatusNotFound, "The kind is unknown (intake.unknown-kind), or the record does not exist (intake.not-found).", queryProblemUnknownKind),
		speedhttp.ProblemResponseOf(http.StatusBadGateway, "The module that keeps the kind failed; the detail names the module.", queryProblemModuleFailed),
	)
}

// queryResolve looks a kind up by name. An unknown name is a 404 that points
// to query_kinds.
func queryResolve(r *queryKindRegistry, name string) (querykind.Kind, querykind.Descriptor, error) {
	k, d, err := r.lookup(name)
	if err != nil {
		return nil, querykind.Descriptor{}, speedhttp.Fault{
			Status: http.StatusNotFound,
			Type:   queryProblemUnknownKind,
			Detail: fmt.Sprintf("unknown kind %q; query_kinds lists the kinds", name),
		}
	}
	return k, d, nil
}

// queryInvalidFilter is the 422 for a filter, cursor or value a kind does not
// accept.
func queryInvalidFilter(err error) error {
	return speedhttp.Fault{Status: http.StatusUnprocessableEntity, Type: queryProblemInvalidFilter, Detail: err.Error()}
}

// queryModuleError is the error of a kind that failed. It reads as the
// kind's own error and reaches both the 502 fault that answers the session,
// which names only the module, and the original error, so that the tool-call
// log keeps the cause.
type queryModuleError struct {
	fault speedhttp.Fault
	err   error
}

func (e *queryModuleError) Error() string { return e.err.Error() }

func (e *queryModuleError) Unwrap() []error { return []error{e.fault, e.err} }

// queryModuleFailure maps an error of a kind's List or Get. A kind's
// ErrInvalidFilter is a 422 caused by the caller. Any other error is a 502
// naming d.Module and leaving out the error's text.
func queryModuleFailure(d querykind.Descriptor, err error) error {
	if errors.Is(err, querykind.ErrInvalidFilter) {
		return queryInvalidFilter(err)
	}
	return &queryModuleError{
		fault: speedhttp.Fault{
			Status: http.StatusBadGateway,
			Type:   queryProblemModuleFailed,
			Detail: fmt.Sprintf("module %s failed to answer; try again later", d.Module),
		},
		err: err,
	}
}
