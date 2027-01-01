package line

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// entry is what a source holds at Position: the input it converts to, or a
// nil Input for an entry that is no input of the line.
type entry struct {
	Source   flow.InputSource
	Position int64
	Input    *core.Input
}

// source is one input source of a line. Its reads run in the caller's
// transaction, or without one when tx is nil, and write nothing. The bool
// reports an entry and is false with every error; the entry returned with an
// error names the source, and the position when the failing entry has one.
type source interface {
	name() flow.InputSource
	// next returns the first entry after position after.
	next(ctx context.Context, tx *gorm.DB, after int64) (entry, bool, error)
	// at returns the entry at position.
	at(ctx context.Context, tx *gorm.DB, position int64) (entry, bool, error)
}

// sources are the sources of one line, asked in turn. Not safe for
// concurrent use.
type sources struct {
	list []source
	// turn is the index of the source next asks first.
	turn int
}

// projectSources returns the sources of project's line: its own inputs, and
// the ledger's, external's, the train's and its runs' changes of the
// project.
func projectSources(project ids.ProjectID, st store.Processing, l port.Ledger, x port.External, t port.Train, a port.Agent) *sources {
	return &sources{list: []source{
		ownSource{store: st, project: project},
		changeSource[port.LedgerChange]{
			source: flow.SourceLedger,
			read: func(ctx context.Context, tx *gorm.DB, after int64) ([]port.LedgerChange, error) {
				return l.Changes(ctx, tx, project, after, 1)
			},
			position: func(c port.LedgerChange) (int64, error) { return c.Number, nil },
			convert: func(_ context.Context, _ *gorm.DB, c port.LedgerChange) (*core.Input, error) {
				return newInput(core.LedgerInputKind(c.Kind), project, c.At, core.LedgerInput{Change: c})
			},
		},
		changeSource[port.ExternalChange]{
			source: flow.SourceExternal,
			read: func(ctx context.Context, tx *gorm.DB, after int64) ([]port.ExternalChange, error) {
				return x.Changes(ctx, tx, project, after, 1)
			},
			position: func(c port.ExternalChange) (int64, error) { return c.Number, nil },
			convert: func(_ context.Context, _ *gorm.DB, c port.ExternalChange) (*core.Input, error) {
				return newInput(core.ExternalInputKind(c.Kind), project, c.At, core.ExternalInput{Change: c})
			},
		},
		changeSource[port.TrainEvent]{
			source: flow.SourceTrain,
			read: func(ctx context.Context, tx *gorm.DB, after int64) ([]port.TrainEvent, error) {
				return t.Events(ctx, tx, project, after, 1)
			},
			position: func(e port.TrainEvent) (int64, error) { return e.Seq, nil },
			convert: func(_ context.Context, _ *gorm.DB, e port.TrainEvent) (*core.Input, error) {
				return newInput(core.TrainInputKind(e.Kind), project, e.At, core.TrainInput{Event: e})
			},
		},
		newAgentSource(a, project),
	}}
}

// serviceSources returns the sources of the service line: the service
// level's own inputs and agent's changes of the assistant's runs.
func serviceSources(st store.Processing, a port.Agent) *sources {
	return &sources{list: []source{ownSource{store: st}, newAgentSource(a, "")}}
}

// next returns the first entry after positions, asking the sources in turn:
// own first, then from the source after the one that gave the last entry or
// error, so an entry that keeps failing holds up only its own source. A
// source missing from positions is at 0. The bool is false when no source
// has an entry.
func (s *sources) next(ctx context.Context, tx *gorm.DB, positions map[flow.InputSource]int64) (entry, bool, error) {
	for range s.list {
		src := s.list[s.turn]
		s.turn = (s.turn + 1) % len(s.list)
		e, ok, err := src.next(ctx, tx, positions[src.name()])
		if ok || err != nil {
			return e, ok, err
		}
	}
	return entry{}, false, nil
}

// at returns the entry of source src at position; the bool is false when
// there is none. A source the line does not read is core.ErrInvalid.
func (s *sources) at(ctx context.Context, tx *gorm.DB, src flow.InputSource, position int64) (entry, bool, error) {
	for _, r := range s.list {
		if r.name() == src {
			return r.at(ctx, tx, position)
		}
	}
	return entry{Source: src}, false, fmt.Errorf("%w: the line does not read source %q", core.ErrInvalid, src)
}

// ownSource reads the engine's own inputs of project, numbered from 1.
type ownSource struct {
	store   store.Processing
	project ids.ProjectID
}

func (ownSource) name() flow.InputSource { return flow.SourceOwn }

func (s ownSource) next(ctx context.Context, tx *gorm.DB, after int64) (entry, bool, error) {
	recs, err := s.store.Inputs(ctx, tx, s.project, after, 1)
	if err != nil || len(recs) == 0 {
		return entry{Source: flow.SourceOwn}, false, err
	}
	return s.entry(recs[0])
}

func (s ownSource) at(ctx context.Context, tx *gorm.DB, position int64) (entry, bool, error) {
	rec, err := s.store.Input(ctx, tx, s.project, position)
	switch {
	case errors.Is(err, store.ErrNotFound):
		return entry{Source: flow.SourceOwn}, false, nil
	case err != nil:
		return entry{Source: flow.SourceOwn}, false, err
	}
	return s.entry(rec)
}

func (ownSource) entry(rec store.Input) (entry, bool, error) {
	e := entry{Source: flow.SourceOwn, Position: rec.Seq}
	in, err := inputs.Decode(rec)
	if err != nil {
		return e, false, err
	}
	e.Input = &in
	return e, true, nil
}

// changeSource reads a lower module's changes of C through its port, one at
// a time. convert returns a nil input for a change that is no input.
type changeSource[C any] struct {
	source   flow.InputSource
	read     func(ctx context.Context, tx *gorm.DB, after int64) ([]C, error)
	position func(C) (int64, error)
	convert  func(ctx context.Context, tx *gorm.DB, c C) (*core.Input, error)
}

func (s changeSource[C]) name() flow.InputSource { return s.source }

func (s changeSource[C]) next(ctx context.Context, tx *gorm.DB, after int64) (entry, bool, error) {
	cs, err := s.read(ctx, tx, after)
	if err != nil || len(cs) == 0 {
		return entry{Source: s.source}, false, err
	}
	position, err := s.position(cs[0])
	if err != nil {
		return entry{Source: s.source}, false, err
	}
	return s.entry(ctx, tx, position, cs[0])
}

// at reads the change after position-1, which is the one at position unless
// the stream has none there.
func (s changeSource[C]) at(ctx context.Context, tx *gorm.DB, position int64) (entry, bool, error) {
	cs, err := s.read(ctx, tx, position-1)
	if err != nil || len(cs) == 0 {
		return entry{Source: s.source}, false, err
	}
	got, err := s.position(cs[0])
	if err != nil || got != position {
		return entry{Source: s.source}, false, err
	}
	return s.entry(ctx, tx, position, cs[0])
}

func (s changeSource[C]) entry(ctx context.Context, tx *gorm.DB, position int64, c C) (entry, bool, error) {
	e := entry{Source: s.source, Position: position}
	in, err := s.convert(ctx, tx, c)
	if err != nil {
		return e, false, err
	}
	e.Input = in
	return e, true, nil
}

// newInput returns the input of kind k with payload p, or the error of
// Input.Validate.
func newInput(k core.InputKind, project ids.ProjectID, at time.Time, p core.Payload) (*core.Input, error) {
	in := core.Input{Kind: k, Identity: p.Identity(), Project: project, At: at, Payload: p}
	if err := in.Validate(); err != nil {
		return nil, err
	}
	return &in, nil
}
