package stats

import (
	"fmt"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ScopeKind is the level a usage query is made at.
type ScopeKind string

// The scope kinds, from widest to narrowest.
const (
	ScopeService ScopeKind = "service"
	ScopeProject ScopeKind = "project"
	ScopeTask    ScopeKind = "task"
	ScopeUnit    ScopeKind = "unit"
)

// Scope names what a query covers. Project is set for ScopeProject only, Item
// for ScopeTask and ScopeUnit only, and neither for ScopeService.
type Scope struct {
	Kind    ScopeKind
	Project ids.ProjectID
	Item    ids.ItemID
}

// ServiceScope covers the whole service.
func ServiceScope() Scope { return Scope{Kind: ScopeService} }

// ProjectScope covers one project.
func ProjectScope(p ids.ProjectID) Scope { return Scope{Kind: ScopeProject, Project: p} }

// TaskScope covers one task item.
func TaskScope(id ids.ItemID) Scope { return Scope{Kind: ScopeTask, Item: id} }

// UnitScope covers one unit item.
func UnitScope(id ids.ItemID) Scope { return Scope{Kind: ScopeUnit, Item: id} }

// Validate checks the identifier rules of each kind; its errors wrap ErrInvalid.
func (s Scope) Validate() error {
	switch s.Kind {
	case ScopeService:
		if s.Project != "" || s.Item != "" {
			return fmt.Errorf("%w: service scope takes no identifier", ErrInvalid)
		}
	case ScopeProject:
		if s.Project == "" {
			return fmt.Errorf("%w: project scope needs a project", ErrInvalid)
		}
		if s.Item != "" {
			return fmt.Errorf("%w: project scope takes no item", ErrInvalid)
		}
	case ScopeTask, ScopeUnit:
		if s.Item == "" {
			return fmt.Errorf("%w: %s scope needs an item", ErrInvalid, s.Kind)
		}
		if s.Project != "" {
			return fmt.Errorf("%w: %s scope takes no project", ErrInvalid, s.Kind)
		}
	default:
		return fmt.Errorf("%w: unknown scope kind %q", ErrInvalid, string(s.Kind))
	}
	return nil
}

const dateLayout = "2006-01-02"

// Date is a calendar date with no zone. The implementation derives it from a
// run's end time in the host's local zone.
type Date struct {
	Year  int
	Month time.Month
	Day   int
}

// ParseDate accepts only the text form 2006-01-02 of a real calendar date.
func ParseDate(s string) (Date, error) {
	t, err := time.Parse(dateLayout, s)
	if err != nil {
		return Date{}, fmt.Errorf("%w: date %q: %w", ErrInvalid, s, err)
	}
	d := Date{Year: t.Year(), Month: t.Month(), Day: t.Day()}
	if d.String() != s {
		return Date{}, fmt.Errorf("%w: date %q is not in the form %s", ErrInvalid, s, dateLayout)
	}
	return d, nil
}

// String returns the date as 2006-01-02.
func (d Date) String() string {
	return fmt.Sprintf("%04d-%02d-%02d", d.Year, int(d.Month), d.Day)
}

// Before reports whether d is an earlier day than o.
func (d Date) Before(o Date) bool {
	if d.Year != o.Year {
		return d.Year < o.Year
	}
	if d.Month != o.Month {
		return d.Month < o.Month
	}
	return d.Day < o.Day
}

func (d Date) validate() error {
	if d.Year < 1 || d.Year > 9999 {
		return fmt.Errorf("%w: date %v is not a calendar date", ErrInvalid, d)
	}
	t := time.Date(d.Year, d.Month, d.Day, 0, 0, 0, 0, time.UTC)
	if t.Year() != d.Year || t.Month() != d.Month || t.Day() != d.Day {
		return fmt.Errorf("%w: date %v is not a calendar date", ErrInvalid, d)
	}
	return nil
}

// DateRange is closed at both ends: a run that ended on From or To is inside.
type DateRange struct{ From, To Date }

// Validate requires two calendar dates with From not after To; its errors wrap
// ErrInvalid.
func (r DateRange) Validate() error {
	if err := r.From.validate(); err != nil {
		return err
	}
	if err := r.To.validate(); err != nil {
		return err
	}
	if r.To.Before(r.From) {
		return fmt.Errorf("%w: range starts %s after it ends %s", ErrInvalid, r.From, r.To)
	}
	return nil
}
