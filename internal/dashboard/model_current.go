package dashboard

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// ProjectsBlock lists every registered project by name, for the page header's
// project switch. The stream's project does not narrow it.
type ProjectsBlock struct {
	Projects []Project `json:"projects"`
}

// Block returns BlockProjects.
func (ProjectsBlock) Block() BlockName { return BlockProjects }

// Project is a registered project.
type Project struct {
	ID   ids.ProjectID `json:"id"`
	Name string        `json:"name"`
}

// DispatchStopReason is the reason dispatching stopped, with reconcile's shared
// markers, so an anomaly names the reason it is listed under.
type DispatchStopReason string

const (
	DispatchStopPlatformToken  DispatchStopReason = "platform-token"
	DispatchStopLoginExpired   DispatchStopReason = "login-expired"
	DispatchStopUsageLimit     DispatchStopReason = "usage-limit"
	DispatchStopSandboxBackend DispatchStopReason = "sandbox-backend"
)

// DispatchStopBlock holds the current dispatch stops, one per reason, for the
// dispatch-stop panel of the current view.
type DispatchStopBlock struct {
	Reasons []DispatchStop `json:"reasons"`
}

// Block returns BlockDispatchStop.
func (DispatchStopBlock) Block() BlockName { return BlockDispatchStop }

// DispatchStop is one reason dispatching stopped and the projects it stopped.
type DispatchStop struct {
	Reason    DispatchStopReason    `json:"reason"`
	Since     time.Time             `json:"since"`
	NextRetry *time.Time            `json:"next_retry"`
	Projects  []DispatchStopProject `json:"projects"`
}

// DispatchStopProject is one project a dispatch stop applies to.
type DispatchStopProject struct {
	Project   ids.ProjectID `json:"project"`
	Since     time.Time     `json:"since"`
	NextRetry *time.Time    `json:"next_retry"`
}

// PendingBlock holds the unanswered pending items, oldest first, for the
// "等你决定" panel of the current view.
type PendingBlock struct {
	Items []PendingItem `json:"items"`
}

// Block returns BlockPending.
func (PendingBlock) Block() BlockName { return BlockPending }

// PendingItem is the full text of an unanswered pending item, what raised it,
// what it concerns and the items it blocks.
type PendingItem struct {
	ID                 ids.PendingID   `json:"id"`
	QuestionHTML       HTML            `json:"question_html"`
	BackgroundHTML     HTML            `json:"background_html"`
	Options            []PendingOption `json:"options"`
	RecommendationHTML HTML            `json:"recommendation_html"`
	RaisedBy           PendingRaiser   `json:"raised_by"`
	Target             ObjectLabel     `json:"target"`
	RaisedAt           time.Time       `json:"raised_at"`
	Blocks             []ItemLabel     `json:"blocks"`
}

// PendingOption is one option of a pending item.
type PendingOption struct {
	HTML HTML `json:"html"`
}

// PendingRaiser says who raised a pending item: the engine, or Session.
type PendingRaiser struct {
	Engine  bool          `json:"engine"`
	Session *SessionLabel `json:"session"`
}

// AnomalySource says where an anomaly comes from.
type AnomalySource string

const (
	AnomalyFromReconcile  AnomalySource = "reconcile"
	AnomalyFromEngine     AnomalySource = "engine"
	AnomalyFromStalledRun AnomalySource = "stalled-run"
)

// AnomaliesBlock holds the current anomalies, the known ones and those listed
// under a dispatch stop included, and when reconcile last checked
// successfully, for the status banner, the anomaly panel and the blocked
// actions of the dispatch-stop panel.
type AnomaliesBlock struct {
	CheckedAt *time.Time `json:"checked_at"`
	Anomalies []Anomaly  `json:"anomalies"`
}

// Block returns BlockAnomalies.
func (AnomaliesBlock) Block() BlockName { return BlockAnomalies }

// Anomaly is one anomaly, one per cause. Cause and Argument are reconcile's
// cause key split at its first colon. DispatchStop is set when the page lists
// the anomaly under that dispatch-stop reason instead of the anomaly panel;
// Known is set when the user marked it known.
type Anomaly struct {
	Key          string              `json:"key"`
	Cause        string              `json:"cause"`
	Argument     string              `json:"argument"`
	Source       AnomalySource       `json:"source"`
	Since        time.Time           `json:"since"`
	DispatchStop *DispatchStopReason `json:"dispatch_stop"`
	Affected     []AffectedObject    `json:"affected"`
	Known        *KnownMark          `json:"known"`
}

// AffectedObject is an object an anomaly affects and what it waits for.
type AffectedObject struct {
	Object    ObjectLabel `json:"object"`
	Since     *time.Time  `json:"since"`
	Waiting   []Wait      `json:"waiting"`
	LastError string      `json:"last_error"`
}

// KnownMark is the user's mark that an anomaly is known, with the reason the
// user wrote.
type KnownMark struct {
	Reason string    `json:"reason"`
	At     time.Time `json:"at"`
}

// RecentKind is the kind of a recent event.
type RecentKind string

const (
	RecentUnitLanded        RecentKind = "unit-landed"
	RecentUnitEnded         RecentKind = "unit-ended"
	RecentDemandDone        RecentKind = "demand-done"
	RecentPendingRaised     RecentKind = "pending-raised"
	RecentPendingAnswered   RecentKind = "pending-answered"
	RecentAnomalyAppeared   RecentKind = "anomaly-appeared"
	RecentAnomalyCleared    RecentKind = "anomaly-cleared"
	RecentReportConcluded   RecentKind = "report-concluded"
	RecentControlNotApplied RecentKind = "control-not-applied"
)

// RecentBlock holds at most 12 recent events, newest first, for the recent
// panel of the current view.
type RecentBlock struct {
	Events []RecentEvent `json:"events"`
}

// Block returns BlockRecent.
func (RecentBlock) Block() BlockName { return BlockRecent }

// RecentEvent is one recent event. ID is stable across reads, for the page's
// seen marks. Outcome is the EndKind for RecentUnitEnded, "done" or
// "withdrawn" for RecentDemandDone, "accepted", "declined" or "insufficient"
// for RecentReportConcluded, the control's name for RecentControlNotApplied,
// the cause name (the anomaly key before its first colon) for
// RecentAnomalyAppeared and RecentAnomalyCleared, and empty otherwise.
type RecentEvent struct {
	ID         string        `json:"id"`
	Kind       RecentKind    `json:"kind"`
	At         time.Time     `json:"at"`
	Project    ids.ProjectID `json:"project"`
	Subject    *ObjectLabel  `json:"subject"`
	Demand     *DemandLabel  `json:"demand"`
	Outcome    string        `json:"outcome"`
	DetailHTML HTML          `json:"detail_html"`
}
