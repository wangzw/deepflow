// Package errclass names the class of an error so that a log record can
// carry the class and never the text of an error returned by speed, the
// database driver, the operating system or a platform client.
package errclass

import (
	"context"
	"errors"
)

// Named pairs an error that a site distinguishes with the class name logged
// for it.
type Named struct {
	Err  error
	Name string
}

// Of returns "" for nil, "canceled" for a context cancellation, "deadline"
// for an expired deadline, the Name of the first known entry that err
// matches, and "failed" otherwise. It never returns any text of err.
func Of(err error, known ...Named) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	}
	for _, k := range known {
		if errors.Is(err, k.Err) {
			return k.Name
		}
	}
	return "failed"
}
