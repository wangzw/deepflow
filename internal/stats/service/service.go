package service

import (
	"context"
	"fmt"
	"time"

	"github.com/vislake/speed/pkg/clock"
	"github.com/vislake/speed/pkg/tenant"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/stats"
	"github.com/wangzw/deepflow/internal/stats/port"
	"github.com/wangzw/deepflow/internal/stats/tally"
)

// Config holds what a Service reads with; every field is required.
type Config struct {
	// DB opens the read-only transaction of a call whose caller gives none.
	DB *gorm.DB
	// Clock gives the instant that decides which day is today.
	Clock clock.Clock
	// Location is the zone local dates are taken in.
	Location *time.Location
	// Projects, Items, Runs and Details are the ports the facts are read
	// through.
	Projects port.Projects
	Items    port.Items
	Runs     port.Runs
	Details  port.Details
}

// Service implements stats.Service. It keeps no state between calls and is
// safe for concurrent use when its ports are.
type Service struct{ cfg Config }

var _ stats.Service = (*Service)(nil)

// New returns a Service over cfg, or an error naming the first missing field.
func New(cfg Config) (*Service, error) {
	for _, f := range []struct {
		name    string
		missing bool
	}{
		{"DB", cfg.DB == nil},
		{"Clock", cfg.Clock == nil},
		{"Location", cfg.Location == nil},
		{"Projects", cfg.Projects == nil},
		{"Items", cfg.Items == nil},
		{"Runs", cfg.Runs == nil},
		{"Details", cfg.Details == nil},
	} {
		if f.missing {
			return nil, fmt.Errorf("stats: service config has no %s", f.name)
		}
	}
	return &Service{cfg: cfg}, nil
}

// Usage implements stats.Service. A context without a tenant gives an error
// wrapping tenant.ErrNoTenantInContext, and an invalid scope or range one
// wrapping stats.ErrInvalid, both before any port is called. Every port call
// of one Usage gets the same handle: the caller's tx itself, or one read-only
// transaction Usage opens on Config.DB and commits before it returns.
func (s *Service) Usage(ctx context.Context, tx *gorm.DB, scope stats.Scope, dates *stats.DateRange) (stats.Result, error) {
	if _, ok := tenant.FromContext(ctx); !ok {
		return stats.Result{}, fmt.Errorf("stats: usage: %w", tenant.ErrNoTenantInContext)
	}
	if err := scope.Validate(); err != nil {
		return stats.Result{}, err
	}
	if dates != nil {
		if err := dates.Validate(); err != nil {
			return stats.Result{}, err
		}
	}
	in := tally.Input{Scope: scope, Dates: dates, Now: s.cfg.Clock.Now(), Location: s.cfg.Location}
	err := dbtx.ReadOnly(ctx, s.cfg.DB, tx, func(own *gorm.DB) error {
		if tx == nil {
			tx = own
		}
		return s.gather(ctx, tx, &in)
	})
	if err != nil {
		return stats.Result{}, fmt.Errorf("stats: %s usage: %w", scope.Kind, err)
	}
	res, err := tally.Compute(in)
	if err != nil {
		return stats.Result{}, fmt.Errorf("stats: %s usage: %w", scope.Kind, err)
	}
	return res, nil
}

func readFailed(what string, err error) error {
	return fmt.Errorf("read %s: %w", what, err)
}
