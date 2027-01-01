package conclude

import (
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

func runCheck(conclusion string, anns ...Annotation) check {
	return check{
		run:      &CheckRun{ID: 1, Name: "build", Conclusion: conclusion, URL: "https://run/1", Annotations: anns, AnnotationsRead: true},
		workflow: &WorkflowRun{ID: 9},
	}
}

func TestEvidenceClass(t *testing.T) {
	tests := []struct {
		name string
		c    check
		want external.FailureClass
	}{
		{"failure", runCheck("failure"), external.FailureCode},
		{"timed_out", runCheck("timed_out"), external.FailureTimedOut},
		{"stale", runCheck("stale"), external.FailureTimedOut},
		{"cancelled", runCheck("cancelled"), external.FailureCancelled},
		{"action_required", runCheck("action_required"), external.FailureNotStarted},
		{"startup_failure", runCheck("startup_failure"), external.FailureNotStarted},
		{"status failure", check{status: &Status{Context: "ci", State: "failure"}}, external.FailureCode},
		{"status error", check{status: &Status{Context: "ci", State: "error"}}, external.FailureNotStarted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := evidenceOf(tt.c).Class; got != tt.want {
				t.Fatalf("class = %q, want %q", got, tt.want)
			}
		})
	}
	if got := startupEvidence(WorkflowRun{Name: "ci"}).Class; got != external.FailureNotStarted {
		t.Fatalf("startup class = %q", got)
	}
}

func TestEvidenceTimeoutFromAnnotation(t *testing.T) {
	timeout := Annotation{Path: ".github", Level: "failure", Message: "The job has exceeded the maximum execution time of 6h0m0s"}
	other := Annotation{Path: ".github", Level: "failure", Message: "The operation was canceled."}
	tests := []struct {
		name string
		c    check
		want external.FailureClass
	}{
		{"with annotation", runCheck("cancelled", timeout), external.FailureTimedOut},
		{"without annotation", runCheck("cancelled", other), external.FailureCancelled},
		{"none", runCheck("cancelled"), external.FailureCancelled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := evidenceOf(tt.c).Class; got != tt.want {
				t.Fatalf("class = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestEvidenceRetryable(t *testing.T) {
	standalone := check{run: &CheckRun{Name: "x", Conclusion: "failure"}}
	tests := []struct {
		name string
		ev   external.Evidence
		want bool
	}{
		{"workflow check run", evidenceOf(runCheck("failure")), true},
		{"workflow cancelled", evidenceOf(runCheck("cancelled")), true},
		{"workflow not started", evidenceOf(runCheck("action_required")), false},
		{"status", evidenceOf(check{status: &Status{State: "failure"}}), false},
		{"non-workflow check run", evidenceOf(standalone), false},
		{"startup failure", startupEvidence(WorkflowRun{Name: "ci"}), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.ev.Retryable != tt.want {
				t.Fatalf("Retryable = %v, want %v", tt.ev.Retryable, tt.want)
			}
		})
	}
}

func TestEvidenceLocations(t *testing.T) {
	anns := []Annotation{
		{Path: ".github", Line: 1, Level: "failure", Message: "Process completed with exit code 1."},
		{Path: "a.go", Line: 10, Level: "failure", Message: "boom"},
		{Path: "b.go", Line: 0, Level: "warning", Message: "warn"},
		{Path: "c.go", Line: 3, Level: "failure", Message: "bang"},
	}
	ev := evidenceOf(runCheck("failure", anns...))
	want := []external.Location{{Path: "a.go", Line: 10, Message: "boom"}, {Path: "c.go", Line: 3, Message: "bang"}}
	if !reflect.DeepEqual(ev.Locations, want) || ev.LocationsUnreadable {
		t.Fatalf("got %+v unreadable=%v, want %+v", ev.Locations, ev.LocationsUnreadable, want)
	}
	for _, c := range []check{runCheck("cancelled", anns...), runCheck("timed_out", anns...)} {
		ev := evidenceOf(c)
		if ev.Locations != nil || ev.LocationsUnreadable {
			t.Fatalf("non-code class carries locations: %+v", ev)
		}
	}
}

func TestEvidenceLocationsUnreadable(t *testing.T) {
	notRead := runCheck("failure")
	notRead.run.AnnotationsRead = false
	notRead.run.Annotations = []Annotation{{Path: "a.go", Level: "failure"}}
	tests := []struct {
		name string
		c    check
	}{
		{"not read", notRead},
		{"no failure annotation", runCheck("failure", Annotation{Path: "a.go", Level: "warning"})},
		{"only .github", runCheck("failure", Annotation{Path: ".github", Level: "failure"})},
		{"status", check{status: &Status{State: "failure"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev := evidenceOf(tt.c)
			if !ev.LocationsUnreadable || len(ev.Locations) != 0 {
				t.Fatalf("got %+v", ev)
			}
		})
	}
}

func TestEvidenceLogURL(t *testing.T) {
	if got := evidenceOf(runCheck("failure")); got.LogURL != "https://run/1" || got.Check != "build" {
		t.Fatalf("check run: %+v", got)
	}
	if got := evidenceOf(check{status: &Status{Context: "ci", State: "failure", URL: "https://s"}}); got.LogURL != "https://s" || got.Check != "ci" {
		t.Fatalf("status: %+v", got)
	}
	if got := startupEvidence(WorkflowRun{Name: "wf", URL: "https://w"}); got.LogURL != "https://w" || got.Check != "wf" {
		t.Fatalf("run: %+v", got)
	}
}
