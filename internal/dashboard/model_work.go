package dashboard

import (
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// DemandState is the state of a demand on the page.
type DemandState string

const (
	DemandOpen      DemandState = "open"
	DemandDone      DemandState = "done"
	DemandWithdrawn DemandState = "withdrawn"
)

// DemandsBlock holds the requirements and accepted reports with their tasks,
// for the progress panel of the current view and the dependency layout of the
// work view. A done or withdrawn demand stays for 7 days after StateDay.
type DemandsBlock struct {
	Demands []DemandProgress `json:"demands"`
}

// Block returns BlockDemands.
func (DemandsBlock) Block() BlockName { return BlockDemands }

// DemandProgress is the progress of one demand. StateDay is the day it became
// done or withdrawn, null while open.
type DemandProgress struct {
	Demand     DemandLabel    `json:"demand"`
	State      DemandState    `json:"state"`
	StateDay   *Date          `json:"state_day"`
	Stages     StageCounts    `json:"stages"`
	UnitsTotal int            `json:"units_total"`
	UnitsEnded int            `json:"units_ended"`
	Tasks      []TaskProgress `json:"tasks"`
}

// TaskProgress is the progress of one task of a demand; Units are the task's
// units, each of them in the units block.
type TaskProgress struct {
	Task       ItemLabel    `json:"task"`
	Ended      bool         `json:"ended"`
	Stages     StageCounts  `json:"stages"`
	UnitsTotal int          `json:"units_total"`
	UnitsEnded int          `json:"units_ended"`
	Units      []ids.ItemID `json:"units"`
}

// Priority is the priority of a unit.
type Priority string

const (
	PriorityHigh   Priority = "high"
	PriorityNormal Priority = "normal"
)

// DependencyKind is the kind of a unit's dependency.
type DependencyKind string

const (
	DependencyKindDependency DependencyKind = "dependency"
	DependencyKindWait       DependencyKind = "wait"
)

// DependencyLimit is what an unmet dependency holds back.
type DependencyLimit string

const (
	LimitPlan  DependencyLimit = "plan"
	LimitStart DependencyLimit = "start"
	LimitBoard DependencyLimit = "board"
)

// UnitsBlock holds the unfinished units and the units ended in the last 7
// host-local days, with what a unit shows when expanded, for the started and
// waiting columns of the current view and the board and dependency layouts of
// the work view.
type UnitsBlock struct {
	Units []Unit `json:"units"`
}

// Block returns BlockUnits.
func (UnitsBlock) Block() BlockName { return BlockUnits }

// Unit is one unit. Stage is StageOf(Status); Ended, EndedAt and EndedDay are
// set only for an ended unit. Running is true while a session of the unit
// runs. StepsToStart is null for a unit that has started. Tokens counts only
// runs that have a total, and is null when none has.
type Unit struct {
	ID           ids.ItemID     `json:"id"`
	Project      ids.ProjectID  `json:"project"`
	Issue        *Ref           `json:"issue"`
	Title        string         `json:"title"`
	Task         ItemLabel      `json:"task"`
	Demand       *DemandLabel   `json:"demand"`
	Status       UnitStatus     `json:"status"`
	Stage        Stage          `json:"stage"`
	Ended        *EndKind       `json:"ended"`
	StatusSince  time.Time      `json:"status_since"`
	EndedAt      *time.Time     `json:"ended_at"`
	EndedDay     *Date          `json:"ended_day"`
	Priority     Priority       `json:"priority"`
	Running      bool           `json:"running"`
	Attention    []Attention    `json:"attention"`
	Waiting      *UnitWaiting   `json:"waiting"`
	Holds        []Hold         `json:"holds"`
	WorkItems    WorkItemCounts `json:"work_items"`
	Dependencies []Dependency   `json:"dependencies"`
	Questions    []Question     `json:"questions"`
	Blocks       []ItemLabel    `json:"blocks"`
	StepsToStart *int           `json:"steps_to_start"`
	Tokens       *TokenCounts   `json:"tokens"`
}

// UnitWaiting is what a waiting unit waits for: the facts, the unit it is
// queued behind, since when, and, when the wait passes through other units
// that wait too, the end reached and the units passed on the way.
type UnitWaiting struct {
	Facts  []Wait      `json:"facts"`
	Behind *ItemLabel  `json:"behind"`
	Since  *time.Time  `json:"since"`
	End    *Wait       `json:"end"`
	Via    []ItemLabel `json:"via"`
}

// WorkItemCounts counts a unit's work items.
type WorkItemCounts struct {
	Done  int `json:"done"`
	Total int `json:"total"`
}

// Dependency is one dependency or wait of a unit: the item it is on, the step
// of that item it needs, what it holds back while unmet, and whether it is
// met.
type Dependency struct {
	Kind   DependencyKind  `json:"kind"`
	On     ItemLabel       `json:"on"`
	Step   string          `json:"step"`
	Limits DependencyLimit `json:"limits"`
	Met    bool            `json:"met"`
}

// Question is a question a session asked about a unit that has no answer yet.
type Question struct {
	HTML    HTML          `json:"html"`
	AskedAt time.Time     `json:"asked_at"`
	By      *SessionLabel `json:"by"`
}

// BranchState is the state of a target branch on the merge train.
type BranchState string

const (
	BranchNormal BranchState = "normal"
	BranchBroken BranchState = "broken"
	BranchPaused BranchState = "paused"
)

// TrainItemState is the state of a segment on the train or of an entry in the
// boarding queue, with train's values.
type TrainItemState string

const (
	TrainQueued         TrainItemState = "queued"
	TrainBuilding       TrainItemState = "building"
	TrainAwaitingAnswer TrainItemState = "awaiting-answer"
	TrainAwaitingCheck  TrainItemState = "awaiting-check"
	TrainChecking       TrainItemState = "checking"
	TrainPassed         TrainItemState = "passed"
	TrainFailed         TrainItemState = "failed"
)

// TrainBlock holds the merge train of every project, for the train summary of
// the current view and the train panel of the work view.
type TrainBlock struct {
	Projects []TrainProject `json:"projects"`
}

// Block returns BlockTrain.
func (TrainBlock) Block() BlockName { return BlockTrain }

// TrainProject is the merge train of one project.
type TrainProject struct {
	Project     ids.ProjectID `json:"project"`
	Paused      bool          `json:"paused"`
	PausedSince *time.Time    `json:"paused_since"`
	Branches    []TrainBranch `json:"branches"`
}

// TrainBranch is one target branch: its segments on the train, its boarding
// queue, and the held units that block it.
type TrainBranch struct {
	Target      string         `json:"target"`
	State       BranchState    `json:"state"`
	BrokenSince *time.Time     `json:"broken_since"`
	LastLanded  *Landing       `json:"last_landed"`
	Segments    []TrainItem    `json:"segments"`
	Queue       []TrainItem    `json:"queue"`
	Blockers    []TrainBlocker `json:"blockers"`
}

// Landing is the last landing on a target branch.
type Landing struct {
	Unit ItemLabel `json:"unit"`
	At   time.Time `json:"at"`
}

// TrainItem is a segment on the train or an entry in the boarding queue.
type TrainItem struct {
	Unit         ItemLabel      `json:"unit"`
	State        TrainItemState `json:"state"`
	Waiting      *Wait          `json:"waiting"`
	Behind       *ItemLabel     `json:"behind"`
	Since        time.Time      `json:"since"`
	CheckRequest *Ref           `json:"check_request"`
	Urgent       bool           `json:"urgent"`
}

// TrainBlocker is a held unit that blocks a target branch, and how many
// segments wait behind it.
type TrainBlocker struct {
	Unit            ItemLabel `json:"unit"`
	Holds           []Hold    `json:"holds"`
	Since           time.Time `json:"since"`
	SegmentsWaiting int       `json:"segments_waiting"`
}
