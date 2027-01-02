package assembly

// opError is an error with a fixed text that unwraps to its cause; the text carries nothing of the cause, which can
// hold host paths or the platform's words.
type opError struct {
	text  string
	cause error
}

func (e *opError) Error() string { return e.text }

func (e *opError) Unwrap() error { return e.cause }
