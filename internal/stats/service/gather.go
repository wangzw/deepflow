package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

// gather reads the facts in.Scope needs into in, with a fixed number of port
// calls per scope. in.Scope and in.Dates have been validated.
func (s *Service) gather(ctx context.Context, tx *gorm.DB, in *tally.Input) error {
	sel := port.RunSelect{Running: includesToday(in)}
	if in.Dates != nil {
		sel.EndedFrom, sel.EndedTo = instants(*in.Dates, in.Location)
	}
	if err := s.scopeFacts(ctx, tx, in, &sel); err != nil {
		return err
	}
	runs, err := s.cfg.Runs.Runs(ctx, tx, sel)
	if err != nil {
		return readFailed("runs", err)
	}
	in.Runs = runs
	return s.fillDetails(ctx, tx, in)
}

// scopeFacts reads the projects and items of in.Scope into in and restricts
// sel to the scope's runs.
func (s *Service) scopeFacts(ctx context.Context, tx *gorm.DB, in *tally.Input, sel *port.RunSelect) error {
	switch in.Scope.Kind {
	case stats.ScopeService:
		ps, err := s.cfg.Projects.Projects(ctx, tx)
		if err != nil {
			return readFailed("projects", err)
		}
		in.Projects = ps
	case stats.ScopeProject:
		id := in.Scope.Project
		p, err := s.cfg.Projects.Project(ctx, tx, id)
		if errors.Is(err, port.ErrNotFound) {
			return fmt.Errorf("%w: project %s", stats.ErrNotFound, id)
		}
		if err != nil {
			return readFailed("project "+string(id), err)
		}
		items, err := s.cfg.Items.ProjectItems(ctx, tx, id)
		if err != nil {
			return readFailed("items of project "+string(id), err)
		}
		in.Projects, in.Items = []tally.ProjectFact{p}, items
		sel.Projects = []ids.ProjectID{id}
	case stats.ScopeTask:
		t, err := s.item(ctx, tx, in.Scope.Item, tally.ItemTask)
		if err != nil {
			return err
		}
		units, err := s.cfg.Items.UnitsOf(ctx, tx, t.ID)
		if err != nil {
			return readFailed("units of task "+string(t.ID), err)
		}
		in.Items = append([]tally.ItemFact{t}, units...)
		for _, it := range in.Items {
			sel.Items = append(sel.Items, it.ID)
		}
	case stats.ScopeUnit:
		u, err := s.item(ctx, tx, in.Scope.Item, tally.ItemUnit)
		if err != nil {
			return err
		}
		in.Items = []tally.ItemFact{u}
		sel.Items = []ids.ItemID{u.ID}
	}
	return nil
}

// item reads the task or unit id and requires it to have kind; anything else
// is stats.ErrNotFound.
func (s *Service) item(ctx context.Context, tx *gorm.DB, id ids.ItemID, kind tally.ItemKind) (tally.ItemFact, error) {
	it, err := s.cfg.Items.Item(ctx, tx, id)
	switch {
	case errors.Is(err, port.ErrNotFound):
		return tally.ItemFact{}, fmt.Errorf("%w: %s %s", stats.ErrNotFound, kind, id)
	case err != nil:
		return tally.ItemFact{}, readFailed("item "+string(id), err)
	case it.Kind != kind:
		return tally.ItemFact{}, fmt.Errorf("%w: %s %s: the item is a %s", stats.ErrNotFound, kind, id, it.Kind)
	}
	return it, nil
}

// fillDetails asks telemetry once about the running runs, and in the unit
// scope about every run, for the running runs' Provisional and, where the
// detail is complete, the finished runs' Subagents.
func (s *Service) fillDetails(ctx context.Context, tx *gorm.DB, in *tally.Input) error {
	unit := in.Scope.Kind == stats.ScopeUnit
	var ask []ids.RunID
	for _, r := range in.Runs {
		if unit || running(r) {
			ask = append(ask, r.ID)
		}
	}
	if len(ask) == 0 {
		return nil
	}
	details, err := s.cfg.Details.RunDetails(ctx, tx, ask)
	if err != nil {
		return readFailed("run details", err)
	}
	for i := range in.Runs {
		r := &in.Runs[i]
		d, ok := details[r.ID]
		switch {
		case !ok:
		case running(*r):
			r.Provisional = &d.Total
		case unit && d.Complete:
			r.Subagents = &d.Subagents
		}
	}
	return nil
}

func running(r tally.RunFact) bool { return r.EndedAt.IsZero() && !r.NotStarted }

func instants(r stats.DateRange, loc *time.Location) (from, to time.Time) {
	return time.Date(r.From.Year, r.From.Month, r.From.Day, 0, 0, 0, 0, loc),
		time.Date(r.To.Year, r.To.Month, r.To.Day+1, 0, 0, 0, 0, loc)
}

func includesToday(in *tally.Input) bool {
	if in.Dates == nil {
		return true
	}
	now := in.Now.In(in.Location)
	today := stats.Date{Year: now.Year(), Month: now.Month(), Day: now.Day()}
	return !today.Before(in.Dates.From) && !in.Dates.To.Before(today)
}
