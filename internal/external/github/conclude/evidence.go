package conclude

import (
	"strings"

	"github.com/wangzw/deepflow/internal/external"
)

const (
	timeoutAnnotationPrefix = "The job has exceeded the maximum execution time"
	annotationLevelFailure  = "failure"
	stepFailurePath         = ".github"
	conclusionCancelled     = "cancelled"
)

// evidenceOf describes the failed check c.
func evidenceOf(c check) external.Evidence {
	if c.run == nil {
		return statusEvidence(c.status)
	}
	class := runClass(c.run)
	ev := external.Evidence{
		Check:     c.run.Name,
		LogURL:    c.run.URL,
		Retryable: c.workflow != nil && class != external.FailureNotStarted,
		Class:     class,
	}
	if class == external.FailureCode {
		ev.Locations, ev.LocationsUnreadable = locations(c.run)
	}
	return ev
}

// startupEvidence describes a workflow run that failed to start.
func startupEvidence(r WorkflowRun) external.Evidence {
	return external.Evidence{Check: r.Name, LogURL: r.URL, Class: external.FailureNotStarted}
}

func statusEvidence(s *Status) external.Evidence {
	class := external.FailureCode
	if s.State == "error" {
		class = external.FailureNotStarted
	}
	ev := external.Evidence{Check: s.Context, LogURL: s.URL, Class: class}
	ev.LocationsUnreadable = class == external.FailureCode
	return ev
}

func runClass(r *CheckRun) external.FailureClass {
	switch r.Conclusion {
	case "timed_out", "stale":
		return external.FailureTimedOut
	case conclusionCancelled:
		if hasTimeoutAnnotation(r) {
			return external.FailureTimedOut
		}
		return external.FailureCancelled
	case "action_required", conclusionStartF:
		return external.FailureNotStarted
	}
	return external.FailureCode
}

func hasTimeoutAnnotation(r *CheckRun) bool {
	for _, a := range r.Annotations {
		if a.Level == annotationLevelFailure && strings.HasPrefix(a.Message, timeoutAnnotationPrefix) {
			return true
		}
	}
	return false
}

// locations returns the file positions of r's failure annotations, or unreadable when there are none.
func locations(r *CheckRun) (locs []external.Location, unreadable bool) {
	if r.AnnotationsRead {
		for _, a := range r.Annotations {
			if a.Level == annotationLevelFailure && a.Path != stepFailurePath {
				locs = append(locs, external.Location{Path: a.Path, Line: a.Line, Message: a.Message})
			}
		}
	}
	return locs, len(locs) == 0
}
