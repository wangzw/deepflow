package line

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Parts, Line and the functions below give the external tests a line's
// entry for its next input and its start-up pass.
type (
	Parts = parts
	Line  = line
)

// NewLine returns the line of project, the service line for the empty
// project, with the zero Options.
func NewLine(pt Parts, project ids.ProjectID) *Line { return newLine(pt, Options{}, project) }

func (ln *line) Next(ctx context.Context) (Entry, bool, error) { return ln.next(ctx) }

func (ln *line) Settle(ctx context.Context) error { return ln.proc.settle(ctx) }
