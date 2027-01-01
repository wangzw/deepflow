package assembly

// adapterError is an error with a fixed text that matches errs with errors.Is
// and errors.As.
type adapterError struct {
	text string
	errs []error
}

func (e *adapterError) Error() string { return e.text }

func (e *adapterError) Unwrap() []error { return e.errs }

// failure is the error of a lower module's operation that no intake error
// stands for. Keep the cause's text out of it: speed's HTTP entry records the
// error a tool returns with its text in the service log, which sessions read.
func failure(module, op string, cause error) error {
	return &adapterError{text: "intake: " + module + ": " + op, errs: []error{cause}}
}

// mapped is intake's sentinel standing for cause, with the sentinel's text.
func mapped(sentinel, cause error) error {
	return &adapterError{text: sentinel.Error(), errs: []error{sentinel, cause}}
}
