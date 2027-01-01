package telemetry_test

import (
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/telemetry"
)

func validOptions() telemetry.Options {
	return telemetry.Options{
		RawEventRetention: time.Hour,
		CommandTextLimit:  1024,
		QueueLimit:        100,
		RequestSizeLimit:  1 << 20,
	}
}

func TestOptionsValidate(t *testing.T) {
	if err := validOptions().Validate(); err != nil {
		t.Fatalf("valid options: %v", err)
	}

	fields := map[string]func(*telemetry.Options){
		"RawEventRetention": func(o *telemetry.Options) { o.RawEventRetention = 0 },
		"CommandTextLimit":  func(o *telemetry.Options) { o.CommandTextLimit = 0 },
		"QueueLimit":        func(o *telemetry.Options) { o.QueueLimit = -1 },
		"RequestSizeLimit":  func(o *telemetry.Options) { o.RequestSizeLimit = 0 },
	}
	for name, invalidate := range fields {
		o := validOptions()
		invalidate(&o)
		err := o.Validate()
		if err == nil {
			t.Errorf("%s invalid: no error", name)
			continue
		}
		for other := range fields {
			if mentioned := strings.Contains(err.Error(), other); mentioned != (other == name) {
				t.Errorf("%s invalid: error %q mentions %s = %v", name, err, other, mentioned)
			}
		}
	}

	err := telemetry.Options{}.Validate()
	if err == nil {
		t.Fatal("zero options: no error")
	}
	for name := range fields {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("zero options: error %q does not mention %s", err, name)
		}
	}
}
