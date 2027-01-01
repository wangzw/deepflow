package conclude

import "time"

// Scope tells which commit the checks belong to.
type Scope string

const (
	// ScopeSegment is the head of a merge segment, checked through its check request.
	ScopeSegment Scope = "segment"
	// ScopeTargetBranch is the head of a target branch.
	ScopeTargetBranch Scope = "target-branch"
)

// Valid reports whether s is a known scope.
func (s Scope) Valid() bool {
	return s == ScopeSegment || s == ScopeTargetBranch
}

// Input is everything GitHub shows for one commit. String fields hold GitHub's values as GitHub writes them.
type Input struct {
	Scope     Scope
	Required  Required
	CheckRuns []CheckRun
	Statuses  []Status
	// Runs holds every workflow run on the commit.
	Runs []WorkflowRun
}

// Required is the merged required status checks of the target branch, classic protection and rulesets together.
type Required struct {
	// Checks is empty when none is declared.
	Checks []RequiredCheck
	// Unreadable is set when the branch is protected and its classic protection could not be read.
	Unreadable bool
}

// RequiredCheck is one required check.
type RequiredCheck struct {
	Context string
	// AppID is the app that must produce the check; 0 means any source.
	AppID int64
}

// CheckRun is one check run.
type CheckRun struct {
	ID    int64
	Name  string
	AppID int64
	// SuiteID joins the check run to its workflow run.
	SuiteID int64
	Status  string
	// Conclusion is empty until the check run is completed.
	Conclusion string
	Started    time.Time
	Completed  time.Time
	// URL is the link to the check's log or details.
	URL         string
	Annotations []Annotation
	// AnnotationsRead is false when the caller did not read the annotations.
	AnnotationsRead bool
}

// Annotation is one annotation of a check run.
type Annotation struct {
	Path string
	// Line is GitHub's start_line.
	Line int
	// Level is GitHub's annotation_level.
	Level   string
	Message string
}

// Status is one commit status entry.
type Status struct {
	ID      int64
	Context string
	State   string
	// URL is the target_url.
	URL     string
	Created time.Time
}

// WorkflowRun is one workflow run.
type WorkflowRun struct {
	ID int64
	// SuiteID is GitHub's check_suite_id.
	SuiteID    int64
	Name       string
	Path       string
	Event      string
	Status     string
	Conclusion string
	URL        string
	Started    time.Time
	Updated    time.Time
}
