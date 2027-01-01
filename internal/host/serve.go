package host

import (
	"context"
	"errors"
	"io"
)

// runService runs the service for a validated configuration.
func runService(_ context.Context, _ Config, _, _ io.Writer) error {
	return errors.New("the service assembly is not implemented yet")
}
