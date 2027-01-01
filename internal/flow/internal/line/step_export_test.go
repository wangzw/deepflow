package line

import (
	"context"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Parts, Processor and the functions below give the external tests the
// lines' processors.
type (
	Parts     = parts
	Processor = processor
)

func NewProjectLine(pt Parts, project ids.ProjectID) *Processor { return pt.projectLine(project) }

func NewServiceLine(pt Parts) *Processor { return pt.serviceLine() }

func (p *processor) Step(ctx context.Context) (Entry, bool, error) { return p.step(ctx) }

func (p *processor) Settle(ctx context.Context) error { return p.settle(ctx) }
