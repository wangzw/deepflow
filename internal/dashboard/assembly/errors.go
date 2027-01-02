package assembly

import (
	"strings"

	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/intake"
)

// adapterError is an error with a fixed text that matches errs with errors.Is
// and errors.As.
type adapterError struct {
	text string
	errs []error
}

func (e *adapterError) Error() string { return e.text }

func (e *adapterError) Unwrap() []error { return e.errs }

// failure is the error of a lower module's operation that no dashboard
// sentinel stands for. Its text never holds the cause's: speed logs an
// undeclared failure of an operation with its text.
func failure(module, op string, cause error) error {
	return &adapterError{text: "dashboard: " + module + ": " + op, errs: []error{cause}}
}

// mapped is dashboard's sentinel standing for cause, with the sentinel's text.
func mapped(sentinel, cause error) error {
	return &adapterError{text: sentinel.Error(), errs: []error{sentinel, cause}}
}

// invalid is dashboard.ErrInvalidRequest standing for an intake error that
// matches intake.ErrInvalidRequest. Its text adds the field and the reason
// that follow intake's sentinel text, as the port promises.
func invalid(cause error) error {
	detail := strings.TrimPrefix(cause.Error(), intake.ErrInvalidRequest.Error())
	if detail == cause.Error() {
		detail = ""
	}
	return &adapterError{text: dashboard.ErrInvalidRequest.Error() + detail, errs: []error{dashboard.ErrInvalidRequest, cause}}
}
