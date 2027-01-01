package train

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func validParams() Params {
	return Params{
		BasicCheckCommand: "make check",
		BuildCredentials:  []string{"GOPROXY_TOKEN", "_X1"},
		MaxSegments:       4,
		CheckPollInterval: time.Minute,
		MaxCheckRetries:   0,
		MaxLocalFailures:  1,
		StepTimeout:       time.Hour,
		FailureDeadline:   time.Hour,
	}
}

func TestParamsValidate(t *testing.T) {
	if err := validParams().Validate(); err != nil {
		t.Fatalf("valid params rejected: %v", err)
	}
	if err := (Params{MaxSegments: 1, CheckPollInterval: 1, MaxLocalFailures: 1, StepTimeout: 1, FailureDeadline: 1}).Validate(); err != nil {
		t.Fatalf("empty command without credentials rejected: %v", err)
	}

	cases := []struct {
		name   string
		mutate func(*Params)
		field  string
	}{
		{"nul in command", func(p *Params) { p.BasicCheckCommand = "a\x00b" }, "BasicCheckCommand"},
		{"empty credential", func(p *Params) { p.BuildCredentials = []string{""} }, "BuildCredentials"},
		{"digit first", func(p *Params) { p.BuildCredentials = []string{"1A"} }, "BuildCredentials"},
		{"dash in credential", func(p *Params) { p.BuildCredentials = []string{"A-B"} }, "BuildCredentials"},
		{"duplicate credential", func(p *Params) { p.BuildCredentials = []string{"A", "A"} }, "BuildCredentials"},
		{"zero segments", func(p *Params) { p.MaxSegments = 0 }, "MaxSegments"},
		{"zero poll", func(p *Params) { p.CheckPollInterval = 0 }, "CheckPollInterval"},
		{"negative retries", func(p *Params) { p.MaxCheckRetries = -1 }, "MaxCheckRetries"},
		{"zero local failures", func(p *Params) { p.MaxLocalFailures = 0 }, "MaxLocalFailures"},
		{"negative timeout", func(p *Params) { p.StepTimeout = -time.Second }, "StepTimeout"},
		{"zero deadline", func(p *Params) { p.FailureDeadline = 0 }, "FailureDeadline"},
	}
	fields := []string{"BasicCheckCommand", "BuildCredentials", "MaxSegments", "CheckPollInterval", "MaxCheckRetries", "MaxLocalFailures", "StepTimeout", "FailureDeadline"}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := validParams()
			c.mutate(&p)
			err := p.Validate()
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			for _, f := range fields {
				if got := strings.Contains(err.Error(), f); got != (f == c.field) {
					t.Errorf("error %q: mentions %s = %v", err, f, got)
				}
			}
		})
	}

	p := validParams()
	p.MaxSegments = 0
	p.StepTimeout = 0
	p.BuildCredentials = []string{"bad name"}
	err := p.Validate()
	if !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("err = %v, want ErrInvalidRequest", err)
	}
	for _, f := range []string{"MaxSegments", "StepTimeout", "BuildCredentials"} {
		if !strings.Contains(err.Error(), f) {
			t.Errorf("error %q does not name %s", err, f)
		}
	}
}

func TestDefaultParamsValid(t *testing.T) {
	d := DefaultParams()
	if err := d.Validate(); err != nil {
		t.Fatalf("defaults invalid: %v", err)
	}
	want := Params{
		MaxSegments:       8,
		CheckPollInterval: 20 * time.Second,
		MaxCheckRetries:   2,
		MaxLocalFailures:  3,
		StepTimeout:       30 * time.Minute,
		FailureDeadline:   30 * time.Minute,
	}
	if d.BasicCheckCommand != want.BasicCheckCommand || len(d.BuildCredentials) != 0 ||
		d.MaxSegments != want.MaxSegments || d.CheckPollInterval != want.CheckPollInterval ||
		d.MaxCheckRetries != want.MaxCheckRetries || d.MaxLocalFailures != want.MaxLocalFailures ||
		d.StepTimeout != want.StepTimeout || d.FailureDeadline != want.FailureDeadline {
		t.Fatalf("DefaultParams() = %+v, want %+v", d, want)
	}
}
