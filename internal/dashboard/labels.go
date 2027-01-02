package dashboard

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// HTML is restricted HTML produced by the server's Markdown renderer. Only
// members of this type carry HTML; the page inserts every other string as
// text.
type HTML string

// Date is a calendar day in the host's local zone, written YYYY-MM-DD.
type Date string

// Ref is an opaque link to an object on the code hosting platform, such as an
// issue or a check request. Neither the server nor the page parses it.
type Ref struct {
	Text string `json:"text"`
	URL  string `json:"url"`
}

// ItemKind is the kind of a ledger item a label names.
type ItemKind string

const (
	ItemTask ItemKind = "task"
	ItemUnit ItemKind = "unit"
)

// ItemLabel names a task or a unit.
type ItemLabel struct {
	ID      ids.ItemID    `json:"id"`
	Kind    ItemKind      `json:"kind"`
	Project ids.ProjectID `json:"project"`
	Issue   *Ref          `json:"issue" nullable:"true"`
	Title   string        `json:"title"`
}

// SessionKind is the kind of a session, with agent's values; SessionOther is
// the escape value for a kind without a constant here.
type SessionKind string

const (
	SessionArchitect  SessionKind = "architect"
	SessionEngineer   SessionKind = "engineer"
	SessionReviewer   SessionKind = "reviewer"
	SessionTriager    SessionKind = "triager"
	SessionDispatcher SessionKind = "dispatcher"
	SessionAssistant  SessionKind = "assistant"
	SessionOther      SessionKind = "other"
)

// SessionLabel names a session and, when it works for one, its task or unit.
type SessionLabel struct {
	ID   ids.SessionID `json:"id"`
	Kind SessionKind   `json:"kind"`
	Item *ItemLabel    `json:"item" nullable:"true"`
}

// DemandKind is the kind of a demand: a requirement or an accepted
// cross-project report.
type DemandKind string

const (
	DemandRequirement DemandKind = "requirement"
	DemandReport      DemandKind = "report"
)

// DemandLabel names a requirement or a report; ID is an ids.RequirementID or
// an ids.ReportID as Kind says.
type DemandLabel struct {
	Kind    DemandKind    `json:"kind"`
	ID      string        `json:"id"`
	Project ids.ProjectID `json:"project"`
	Title   string        `json:"title"`
}

// ObjectKind is the kind of object a wait, an anomaly or a pending item points
// at. ObjectSandbox carries no identifier.
type ObjectKind string

const (
	ObjectItem           ObjectKind = "item"
	ObjectRun            ObjectKind = "run"
	ObjectSession        ObjectKind = "session"
	ObjectAction         ObjectKind = "action"
	ObjectTrainEntry     ObjectKind = "train-entry"
	ObjectSegment        ObjectKind = "segment"
	ObjectSandbox        ObjectKind = "sandbox"
	ObjectProject        ObjectKind = "project"
	ObjectPending        ObjectKind = "pending"
	ObjectArchitectQueue ObjectKind = "architect-queue"
	ObjectConversation   ObjectKind = "conversation"
)

// ObjectLabel names an object of any kind. ID is the object's identifier as
// text, empty for ObjectSandbox; Item and Session are set when the object
// belongs to one.
type ObjectLabel struct {
	Kind    ObjectKind    `json:"kind"`
	ID      string        `json:"id"`
	Project ids.ProjectID `json:"project"`
	Item    *ItemLabel    `json:"item"`
	Session *SessionLabel `json:"session"`
	Title   string        `json:"title"`
}

// WaitKind is what something waits for, from the pointer and end-category
// columns of design-reconcile "条目在等什么的对照表"; WaitOther is the escape
// value, with Wait.Detail saying what.
type WaitKind string

const (
	WaitAction          WaitKind = "action"
	WaitRun             WaitKind = "run"
	WaitSession         WaitKind = "session"
	WaitItem            WaitKind = "item"
	WaitPending         WaitKind = "pending"
	WaitHold            WaitKind = "hold"
	WaitUserPause       WaitKind = "user-pause"
	WaitDispatchStop    WaitKind = "dispatch-stop"
	WaitScheduledResume WaitKind = "scheduled-resume"
	WaitEngineerQuota   WaitKind = "engineer-quota"
	WaitCheckCapacity   WaitKind = "check-capacity"
	WaitTargetBroken    WaitKind = "target-broken"
	WaitTrainEntry      WaitKind = "train-entry"
	WaitSegment         WaitKind = "segment"
	WaitStallRecord     WaitKind = "stall-record"
	WaitOther           WaitKind = "other"
)

// Wait is one fact of waiting. Step is set for WaitItem, naming the step
// waited for as the ledger names it; Until is set for WaitScheduledResume;
// Detail is set for WaitOther.
type Wait struct {
	Kind   WaitKind     `json:"kind"`
	Object *ObjectLabel `json:"object"`
	Step   string       `json:"step"`
	Since  *time.Time   `json:"since"`
	Until  *time.Time   `json:"until"`
	Detail string       `json:"detail"`
}

// HoldKind is the kind of a hold on a unit; HoldOther is the escape value.
type HoldKind string

const (
	HoldHalted         HoldKind = "halted"
	HoldReReview       HoldKind = "re-review"
	HoldUserPause      HoldKind = "user-pause"
	HoldConflict       HoldKind = "conflict"
	HoldArchitect      HoldKind = "architect"
	HoldIterationLimit HoldKind = "iteration-limit"
	HoldPending        HoldKind = "pending"
	HoldOther          HoldKind = "other"
)

// Hold is a hold on a unit; ByUser is true when the user placed it.
type Hold struct {
	Kind       HoldKind  `json:"kind"`
	ReasonHTML HTML      `json:"reason_html"`
	Since      time.Time `json:"since"`
	ByUser     bool      `json:"by_user"`
}

// StageCounts counts units per stage.
type StageCounts struct {
	Queued     int `json:"queued"`
	InProgress int `json:"in_progress"`
	InReview   int `json:"in_review"`
	Ready      int `json:"ready"`
	Done       int `json:"done"`
}

// TokenCounts counts tokens by kind.
type TokenCounts struct {
	Input      int64 `json:"input"`
	Output     int64 `json:"output"`
	CacheRead  int64 `json:"cache_read"`
	CacheWrite int64 `json:"cache_write"`
}

// Usage is what a group of finished runs used. DurationMS sums the run
// durations, so parallel runs add up.
type Usage struct {
	Tokens       TokenCounts    `json:"tokens"`
	CostMicroUSD money.MicroUSD `json:"cost_micro_usd"`
	Runs         int64          `json:"runs"`
	DurationMS   int64          `json:"duration_ms"`
}

// Share is a part's fraction, from 0 to 1, of the total tokens and cost.
type Share struct {
	Tokens float64 `json:"tokens"`
	Cost   float64 `json:"cost"`
}
