package service

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
	"github.com/wangzw/deepflow/internal/train/internal/line"
	"github.com/wangzw/deepflow/internal/train/internal/mapping"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// Config is what New needs; every field is required.
type Config struct {
	Store store.Repository
	Lines *line.Lines
}

// Service implements train.Operations and train.Reader's ReadEvents and
// change wait. Every operation runs in one processing of its project on the
// project's line and returns once it has committed.
type Service struct {
	store store.Repository
	lines *line.Lines
}

var _ train.Operations = (*Service)(nil)

// New returns the service of c, or an error naming each nil field.
func New(c Config) (*Service, error) {
	switch {
	case c.Store == nil && c.Lines == nil:
		return nil, errors.New("train service: nil Config.Store, Config.Lines")
	case c.Store == nil:
		return nil, errors.New("train service: nil Config.Store")
	case c.Lines == nil:
		return nil, errors.New("train service: nil Config.Lines")
	}
	return &Service{store: c.Store, lines: c.Lines}, nil
}

// SetParams stores p for the project and runs the rounds with it; params
// equal to those in effect change nothing.
func (s *Service) SetParams(ctx context.Context, project ids.ProjectID, p train.Params) error {
	if err := p.Validate(); err != nil {
		return err
	}
	if err := checkIDs(project); err != nil {
		return err
	}
	return s.lines.Handle(ctx, project, nil, func(_ context.Context, _ *gorm.DB, pr *line.Processing) error {
		if sameParams(pr.Params(), p) {
			return nil
		}
		return pr.SetParams(p)
	})
}

func sameParams(a, b train.Params) bool {
	if !slices.Equal(a.BuildCredentials, b.BuildCredentials) {
		return false
	}
	a.BuildCredentials, b.BuildCredentials = nil, nil
	return reflect.DeepEqual(a, b)
}

// Submit hands the unit to the train. A unit whose latest entry is on
// another target branch is answered here, because the core sees one branch:
// an unfinished entry rejects the submit, a landed entry is OutcomeLanded
// whatever the approval, and an alighted one is left behind for a new entry
// on the requested target.
func (s *Service) Submit(ctx context.Context, req train.SubmitRequest) (train.SubmitResult, error) {
	if err := req.Validate(); err != nil {
		return train.SubmitResult{}, err
	}
	var res train.SubmitResult
	err := s.lines.Handle(ctx, req.Project, withDependencies(req.Unit, req.Dependencies), func(ctx context.Context, tx *gorm.DB, p *line.Processing) error {
		latest, found, err := s.latest(ctx, tx, req.Project, req.Unit)
		if err != nil {
			return err
		}
		if found && latest.Target != req.Target {
			switch {
			case latest.EndedAt.IsZero() && latest.State == train.EntryAlighted:
				return train.ErrNotYielded
			case latest.EndedAt.IsZero():
				return train.ErrOtherActiveEntry
			case latest.State == train.EntryLanded:
				res = train.SubmitResult{Outcome: train.OutcomeLanded}
				return nil
			}
		}
		outcome, d, err := apply(ctx, p, req.Target, coreSubmit(req))
		if err != nil {
			return err
		}
		seq := int64(d.Reply.Sequence)
		res = train.SubmitResult{Outcome: outcome, Seq: seq, Entry: store.EntryIDOf(seq)}
		return nil
	})
	if err != nil {
		return train.SubmitResult{}, err
	}
	return res, nil
}

// withDependencies returns unit followed by the units of deps.
func withDependencies(unit ids.ItemID, deps []train.Dependency) []ids.ItemID {
	units := []ids.ItemID{unit}
	for _, d := range deps {
		units = append(units, d.Unit)
	}
	return units
}

func coreSubmit(req train.SubmitRequest) core.Submit {
	return core.Submit{
		Unit: core.UnitRef(req.Unit), Approval: core.ApprovalRef(req.Approval), Urgent: req.Urgent,
		Priority:     corePriority(req.Priority),
		Commits:      core.CommitRange{From: core.CommitRef(req.Range.From), To: core.CommitRef(req.Range.To)},
		Location:     core.BuildLocationRef(req.BuildLocation),
		Dependencies: coreDependencies(req.Dependencies),
	}
}

func coreDependencies(deps []train.Dependency) []core.Dependency {
	var out []core.Dependency
	for _, d := range deps {
		step := core.DependencyLanded
		if d.Until == train.StepBoarded {
			step = core.DependencyBoarded
		}
		out = append(out, core.Dependency{Unit: core.UnitRef(d.Unit), Step: step})
	}
	return out
}

func corePriority(p train.Priority) core.Priority {
	if p == train.PriorityHigh {
		return core.PriorityHigh
	}
	return core.PriorityRegular
}

// Update changes the urgency, priority and dependencies of the unit's latest
// entry on its target branch.
func (s *Service) Update(ctx context.Context, req train.UpdateRequest) (train.Outcome, error) {
	if err := req.Validate(); err != nil {
		return "", err
	}
	in := core.Update{
		Unit: core.UnitRef(req.Unit), Urgent: req.Urgent, Priority: corePriority(req.Priority),
		Dependencies: coreDependencies(req.Dependencies),
	}
	return s.onLatestEntry(ctx, req.Project, withDependencies(req.Unit, req.Dependencies), in)
}

// Answer answers a train report on the target branch of the report's entry.
func (s *Service) Answer(ctx context.Context, req train.AnswerRequest) (train.Outcome, error) {
	if err := req.Validate(); err != nil {
		return "", err
	}
	in, answerErr := coreAnswer(req)
	if answerErr != nil {
		return "", answerErr
	}
	var out train.Outcome
	err := s.lines.Handle(ctx, req.Project, nil, func(ctx context.Context, tx *gorm.DB, p *line.Processing) error {
		reports, err := s.store.Reports(ctx, tx, store.ReportFilter{
			Projects: []ids.ProjectID{req.Project}, Numbers: []train.ReportNumber{req.Report},
		})
		if err != nil {
			return err
		}
		if len(reports) == 0 {
			return fmt.Errorf("%w: %d", train.ErrReportUnknown, req.Report)
		}
		entries, err := s.store.Entries(ctx, tx, store.EntryFilter{
			Projects: []ids.ProjectID{req.Project}, Seqs: []int64{reports[0].Entry},
		})
		if err != nil {
			return err
		}
		if len(entries) == 0 {
			return fmt.Errorf("train service: report %d names entry %d, which does not exist", req.Report, reports[0].Entry)
		}
		e := entries[0]
		if e.EndedAt.IsZero() {
			out, _, err = apply(ctx, p, e.Target, in)
			return err
		}
		// A processing loads an ended entry only as the latest entry of a unit
		// it is given or depends on, so the core may not find this report.
		out = train.OutcomeAlighted
		if e.State == train.EntryLanded {
			out = train.OutcomeLanded
		}
		return nil
	})
	return out, err
}

// coreAnswer returns the core's input for the answer of req, valid by
// train.AnswerRequest.Validate.
func coreAnswer(req train.AnswerRequest) (core.Input, error) {
	n := core.ReportNumber(req.Report)
	switch a := req.Answer.(type) {
	case train.FixAnswer:
		fix := core.FixedSegment{Base: core.CommitRef(a.Base), Tip: core.CommitRef(a.Tip)}
		for _, c := range a.Fixes {
			fix.Fixes = append(fix.Fixes, core.CommitRef(c))
		}
		return core.FixAnswer{Report: n, Fix: fix}, nil
	case train.RebuildAnswer:
		return core.RebuildAnswer{Report: n}, nil
	case train.RetryAnswer:
		return core.RetryAnswer{Report: n}, nil
	case train.WaiveAnswer:
		return core.WaiveAnswer{Report: n, Reason: a.Reason, By: core.RunRef(a.By)}, nil
	case train.WaitAheadAnswer:
		return core.WaitForAheadAnswer{Report: n}, nil
	case train.LandAsLandedAnswer:
		return core.LandAsLandedAnswer{Report: n}, nil
	}
	return nil, fmt.Errorf("train service: an answer of type %T", req.Answer)
}

// Alight ends the unit's latest boarding entry by alighting.
func (s *Service) Alight(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error) {
	return s.onLatestEntry(ctx, project, []ids.ItemID{unit}, core.Alight{Unit: core.UnitRef(unit)})
}

// Hold puts the unit's latest boarding entry on hold.
func (s *Service) Hold(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error) {
	return s.onLatestEntry(ctx, project, []ids.ItemID{unit}, core.Hold{Unit: core.UnitRef(unit)})
}

// Release lifts the hold of the unit's latest boarding entry.
func (s *Service) Release(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (train.Outcome, error) {
	return s.onLatestEntry(ctx, project, []ids.ItemID{unit}, core.Release{Unit: core.UnitRef(unit)})
}

// Pause pauses the project on every target branch; a repeat changes nothing.
func (s *Service) Pause(ctx context.Context, project ids.ProjectID) error {
	return s.onProject(ctx, project, core.Pause{})
}

// Resume lifts the project's pause on every target branch; a repeat changes
// nothing.
func (s *Service) Resume(ctx context.Context, project ids.ProjectID) error {
	return s.onProject(ctx, project, core.Resume{})
}

// onProject applies in to the whole project.
func (s *Service) onProject(ctx context.Context, project ids.ProjectID, in core.Input) error {
	if err := checkIDs(project); err != nil {
		return err
	}
	return s.lines.Handle(ctx, project, nil, func(ctx context.Context, _ *gorm.DB, p *line.Processing) error {
		return p.ApplyProject(ctx, in)
	})
}

// onLatestEntry applies in to the target branch of the latest entry of the
// first of units, in a processing that loads the latest entries of units.
func (s *Service) onLatestEntry(ctx context.Context, project ids.ProjectID, units []ids.ItemID, in core.Input) (train.Outcome, error) {
	if err := checkIDs(project, units...); err != nil {
		return "", err
	}
	unit := units[0]
	var out train.Outcome
	err := s.lines.Handle(ctx, project, units, func(ctx context.Context, tx *gorm.DB, p *line.Processing) error {
		latest, found, err := s.latest(ctx, tx, project, unit)
		if err != nil {
			return err
		}
		if !found {
			return train.ErrUnitNotSubmitted
		}
		out, _, err = apply(ctx, p, latest.Target, in)
		return err
	})
	return out, err
}

// latest returns the unit's latest entry in the project.
func (s *Service) latest(ctx context.Context, tx *gorm.DB, project ids.ProjectID, unit ids.ItemID) (store.EntryRecord, bool, error) {
	got, err := s.store.Entries(ctx, tx, store.EntryFilter{
		Projects: []ids.ProjectID{project}, Units: []ids.ItemID{unit}, NewestFirst: true, Limit: 1,
	})
	if err != nil || len(got) == 0 {
		return store.EntryRecord{}, false, err
	}
	return got[0], true, nil
}

// apply applies in to target in p and returns the contract's outcome and the
// decision, whose reply is set; the contract's rejection is the error.
func apply(ctx context.Context, p *line.Processing, target string, in core.Input) (train.Outcome, core.Decision, error) {
	before, d, err := p.Apply(ctx, target, in)
	if err != nil {
		return "", core.Decision{}, err
	}
	out, err := mapping.Outcome(before, d)
	if err != nil {
		return "", core.Decision{}, err
	}
	return out, d, nil
}

// checkIDs returns train.ErrInvalidRequest when project or one of units is
// not a canonical identifier.
func checkIDs(project ids.ProjectID, units ...ids.ItemID) error {
	if _, err := ids.Parse[ids.ProjectID](string(project)); err != nil {
		return fmt.Errorf("%w: the project is not a canonical identifier", train.ErrInvalidRequest)
	}
	for _, u := range units {
		if _, err := ids.Parse[ids.ItemID](string(u)); err != nil {
			return fmt.Errorf("%w: the unit is not a canonical identifier", train.ErrInvalidRequest)
		}
	}
	return nil
}
