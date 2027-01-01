package host

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"

	"github.com/vislake/speed/pkg/core"
	"github.com/vislake/speed/pkg/log"
)

// msgPhaseEnded is host's record of one module callback a drive ended.
const msgPhaseEnded = "a module phase ended"

// The classes of a failed callback in its phase record.
const (
	phasePanicked = "panic"
	phaseCanceled = "canceled"
	phaseFailed   = "failed"
)

// phaseLog is the phase observer of one drive of reg: one record per module
// callback that ends, held until log.NamedFor answers and then written through
// the service log, oldest first. Records of callbacks that end once the log
// module's Close has begun, and records still held when the drive returns, are
// left for flush, which writes them only when one of them records a failure.
type phaseLog struct {
	reg     *core.Registry
	logger  *slog.Logger
	closing bool
	pending []core.PhaseEvent
}

func (p *phaseLog) observe(e core.PhaseEvent) {
	if e.Module == log.ModuleName && e.Phase == core.PhaseClose {
		p.closing = true
	}
	if !e.Done {
		return
	}
	if p.logger == nil && !p.closing {
		if l, err := log.NamedFor(p.reg, ModuleName); err == nil {
			p.logger = l
		}
	}
	if p.logger == nil || p.closing {
		p.pending = append(p.pending, e)
		return
	}
	for _, held := range p.pending {
		phaseRecord(p.logger, held)
	}
	p.pending = nil
	phaseRecord(p.logger, e)
}

// flush writes the records left after the drive to w as JSON lines when at
// least one of them records a failure, and drops them otherwise, so that a
// normal run writes nothing.
func (p *phaseLog) flush(w io.Writer) {
	if !slices.ContainsFunc(p.pending, func(e core.PhaseEvent) bool { return e.Err != nil }) {
		return
	}
	logger := slog.New(slog.NewJSONHandler(w, nil)).With(slog.String("module", ModuleName))
	for _, e := range p.pending {
		phaseRecord(logger, e)
	}
}

// phaseRecord writes the record of e: the module, the phase, the time the
// callback took and, when it failed, only the class of the failure, since the
// error's text may carry speed's text and host paths.
func phaseRecord(logger *slog.Logger, e core.PhaseEvent) {
	attrs := []slog.Attr{
		slog.String("phase-module", e.Module),
		slog.String("phase", e.Phase.String()),
		slog.String("elapsed", e.Elapsed.String()),
	}
	if e.Err != nil {
		attrs = append(attrs, slog.String("error", phaseClass(e.Err)))
	}
	logger.LogAttrs(context.Background(), slog.LevelInfo, msgPhaseEnded, attrs...)
}

// phaseClass returns the class of a callback's failure err.
func phaseClass(err error) string {
	switch {
	case errors.Is(err, core.ErrCallbackPanicked):
		return phasePanicked
	case errors.Is(err, context.Canceled):
		return phaseCanceled
	default:
		return phaseFailed
	}
}
