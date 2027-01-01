package reconcile

import (
	"strings"
	"testing"
	"time"
)

// TestOptionsValidate checks that Validate accepts positive durations and
// names every field that is not positive.
func TestOptionsValidate(t *testing.T) {
	good := Options{
		CheckInterval:        time.Minute,
		LeftoverSandboxGrace: 10 * time.Minute,
		AssistantSilentFor:   30 * time.Minute,
		AssistantStopGrace:   5 * time.Minute,
	}
	if err := good.Validate(); err != nil {
		t.Fatalf("Validate of %+v: %v", good, err)
	}

	cases := []struct {
		name string
		edit func(*Options)
		bad  []string
	}{
		{"zero value", func(o *Options) { *o = Options{} }, []string{"CheckInterval", "LeftoverSandboxGrace", "AssistantSilentFor", "AssistantStopGrace"}},
		{"check interval", func(o *Options) { o.CheckInterval = 0 }, []string{"CheckInterval"}},
		{"leftover grace", func(o *Options) { o.LeftoverSandboxGrace = -time.Second }, []string{"LeftoverSandboxGrace"}},
		{"silent for", func(o *Options) { o.AssistantSilentFor = 0 }, []string{"AssistantSilentFor"}},
		{"stop grace", func(o *Options) { o.AssistantStopGrace = -1 }, []string{"AssistantStopGrace"}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := good
			c.edit(&o)
			err := o.Validate()
			if err == nil {
				t.Fatalf("Validate of %+v: nil, want an error", o)
			}
			for _, f := range []string{"CheckInterval", "LeftoverSandboxGrace", "AssistantSilentFor", "AssistantStopGrace"} {
				named := strings.Contains(err.Error(), f)
				want := false
				for _, b := range c.bad {
					want = want || b == f
				}
				if named != want {
					t.Errorf("error %q names %s = %v, want %v", err, f, named, want)
				}
			}
		})
	}
}
