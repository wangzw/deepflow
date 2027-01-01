package stats_test

import (
	"errors"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/stats"
)

func TestScopeValidate(t *testing.T) {
	for name, s := range map[string]stats.Scope{
		"service": stats.ServiceScope(),
		"project": stats.ProjectScope("p1"),
		"task":    stats.TaskScope("i1"),
		"unit":    stats.UnitScope("i2"),
	} {
		if err := s.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	bad := map[string]stats.Scope{
		"project without id":     {Kind: stats.ScopeProject},
		"task without id":        {Kind: stats.ScopeTask},
		"unit without id":        {Kind: stats.ScopeUnit},
		"service with project":   {Kind: stats.ScopeService, Project: "p"},
		"service with item":      {Kind: stats.ScopeService, Item: "i"},
		"project with item":      {Kind: stats.ScopeProject, Project: "p", Item: "i"},
		"task with project":      {Kind: stats.ScopeTask, Item: "i", Project: "p"},
		"unit with project":      {Kind: stats.ScopeUnit, Item: "i", Project: "p"},
		"project with only item": {Kind: stats.ScopeProject, Item: "i"},
		"task with only project": {Kind: stats.ScopeTask, Project: "p"},
		"unknown kind":           {Kind: "galaxy", Project: "p"},
		"empty kind":             {},
	}
	for name, s := range bad {
		if err := s.Validate(); !errors.Is(err, stats.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestDateRangeValidate(t *testing.T) {
	d := func(y int, m int, day int) stats.Date { return stats.Date{Year: y, Month: time.Month(m), Day: day} }
	ok := []stats.DateRange{
		{From: d(2027, 1, 1), To: d(2027, 1, 1)},
		{From: d(2027, 1, 1), To: d(2027, 3, 1)},
		{From: d(2024, 2, 29), To: d(2024, 2, 29)},
	}
	for _, r := range ok {
		if err := r.Validate(); err != nil {
			t.Errorf("%v: %v", r, err)
		}
	}
	bad := map[string]stats.DateRange{
		"from after to":    {From: d(2027, 1, 2), To: d(2027, 1, 1)},
		"from after month": {From: d(2027, 2, 1), To: d(2027, 1, 31)},
		"zero from":        {To: d(2027, 1, 1)},
		"zero to":          {From: d(2027, 1, 1)},
		"30 February":      {From: d(2027, 2, 30), To: d(2027, 3, 1)},
		"29 Feb non leap":  {From: d(2027, 1, 1), To: d(2027, 2, 29)},
		"month 13":         {From: d(2027, 1, 1), To: d(2027, 13, 1)},
	}
	for name, r := range bad {
		if err := r.Validate(); !errors.Is(err, stats.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", name, err)
		}
	}
}

func TestParseDate(t *testing.T) {
	for _, s := range []string{"2027-01-01", "2024-02-29", "0001-01-01", "9999-12-31"} {
		d, err := stats.ParseDate(s)
		if err != nil {
			t.Errorf("%s: %v", s, err)
			continue
		}
		if d.String() != s {
			t.Errorf("round trip %s -> %s", s, d)
		}
	}
	d1, _ := stats.ParseDate("2027-01-31")
	d2, _ := stats.ParseDate("2027-02-01")
	if !d1.Before(d2) || d2.Before(d1) || d1.Before(d1) {
		t.Error("Before wrong")
	}
	for _, s := range []string{
		"", "2027-1-01", "2027-01-1", "2027-1-1", "27-01-01", "2027/01/01", "20270101",
		"2027-02-30", "2027-13-01", "2027-00-10", "2027-01-00", "2027-01-01 ", " 2027-01-01",
		"2027-01-01T00:00:00Z", "+2027-01-01", "2023-02-29",
	} {
		if _, err := stats.ParseDate(s); !errors.Is(err, stats.ErrInvalid) {
			t.Errorf("%q: err = %v, want ErrInvalid", s, err)
		}
	}
}
