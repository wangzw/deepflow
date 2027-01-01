package dashboard

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const (
	recentLimit     = 12
	recentDetailMax = 300
)

// LedgerEventFact is one recent event of the ledger: RecentUnitLanded,
// RecentUnitEnded (Outcome is the EndKind), RecentPendingRaised or
// RecentPendingAnswered. Detail is the one-line reason or the user's answer.
type LedgerEventFact struct {
	ID      string
	Kind    RecentKind
	At      time.Time
	Project ids.ProjectID
	Item    ids.ItemID
	Pending ids.PendingID
	Outcome string
	Detail  string
}

// FlowEventFact is one recent event of flow: RecentDemandDone (Outcome is
// "done" or "withdrawn"), RecentReportConcluded ("accepted", "declined" or
// "insufficient") or RecentControlNotApplied (Outcome is the control's name and
// Detail the reason; only results that came after the call).
type FlowEventFact struct {
	ID      string
	Kind    RecentKind
	At      time.Time
	Project ids.ProjectID
	Demand  *DemandLabel
	Outcome string
	Detail  string
}

// AnomalyEventFact is one anomaly that appeared or cleared: RecentAnomalyAppeared
// or RecentAnomalyCleared. Key is the anomaly's cause key and First its first
// affected object.
type AnomalyEventFact struct {
	ID      string
	Kind    RecentKind
	At      time.Time
	Project ids.ProjectID
	Key     string
	First   *ObjectRef
}

// RecentLedgerPort is the source of the events of the ledger. Like the other
// two recent ports it returns at most limit facts, newest first, narrowed to
// project when it is not empty; an anomaly without a project counts for every
// project.
type RecentLedgerPort interface {
	RecentLedger(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]LedgerEventFact, error)
}

// RecentFlowPort is the source of the events of flow, with the rules of
// RecentLedgerPort.
type RecentFlowPort interface {
	RecentFlow(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]FlowEventFact, error)
}

// RecentAnomaliesPort is the source of the anomaly events, with the rules of
// RecentLedgerPort.
type RecentAnomaliesPort interface {
	RecentAnomalies(ctx context.Context, tx *gorm.DB, project ids.ProjectID, limit int) ([]AnomalyEventFact, error)
}

// RecentSources are the three sources of the recent block.
type RecentSources struct {
	Ledger    RecentLedgerPort
	Flow      RecentFlowPort
	Anomalies RecentAnomaliesPort
}

type recentReader struct {
	db       *gorm.DB
	src      RecentSources
	labeler  *Labeler
	markdown Markdown
}

// newRecentReader returns the reader of the recent block. db is the handle a
// read opens its transaction on when it gets none; markdown renders the
// details.
func newRecentReader(db *gorm.DB, src RecentSources, labeler *Labeler, markdown Markdown) (BlockReader, error) {
	var problems []string
	if db == nil {
		problems = append(problems, "nil db")
	}
	if src.Ledger == nil {
		problems = append(problems, "nil ledger source")
	}
	if src.Flow == nil {
		problems = append(problems, "nil flow source")
	}
	if src.Anomalies == nil {
		problems = append(problems, "nil anomalies source")
	}
	if labeler == nil {
		problems = append(problems, "nil labeler")
	}
	if markdown == nil {
		problems = append(problems, "nil markdown")
	}
	if err := joinProblems("dashboard: recent reader", problems); err != nil {
		return nil, err
	}
	return &recentReader{db: db, src: src, labeler: labeler, markdown: markdown}, nil
}

func (*recentReader) Name() BlockName { return BlockRecent }

// recentCandidate is a fact of any source in the common form the merge works
// on. id already carries the source.
type recentCandidate struct {
	id      string
	kind    RecentKind
	at      time.Time
	project ids.ProjectID
	subject *ObjectRef
	demand  *DemandLabel
	outcome string
	detail  string
}

// Read asks each source for its newest 12 events, merges them newest first (by
// id, descending, among equals) and keeps 12. The event id is the source name
// and the fact's id.
func (r *recentReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	var out RecentBlock
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		cands, err := r.candidates(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		slices.SortFunc(cands, func(a, b recentCandidate) int {
			return cmp.Or(b.at.Compare(a.at), cmp.Compare(b.id, a.id))
		})
		cands = cands[:min(len(cands), recentLimit)]
		var need LabelNeed
		for _, c := range cands {
			if c.subject != nil {
				need.Object(*c.subject)
			}
		}
		labels, err := r.labeler.Resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		out = RecentBlock{Events: make([]RecentEvent, 0, len(cands))}
		for _, c := range cands {
			out.Events = append(out.Events, r.event(c, labels))
		}
		return nil
	})
	if err != nil {
		return nil, blockError(BlockRecent, err)
	}
	return out, nil
}

func (r *recentReader) candidates(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]recentCandidate, error) {
	ledger, err := r.src.Ledger.RecentLedger(ctx, tx, project, recentLimit)
	if err != nil {
		return nil, err
	}
	flow, err := r.src.Flow.RecentFlow(ctx, tx, project, recentLimit)
	if err != nil {
		return nil, err
	}
	anomalies, err := r.src.Anomalies.RecentAnomalies(ctx, tx, project, recentLimit)
	if err != nil {
		return nil, err
	}
	out := make([]recentCandidate, 0, len(ledger)+len(flow)+len(anomalies))
	for _, f := range ledger {
		c := recentCandidate{id: "ledger:" + f.ID, kind: f.Kind, at: utc(f.At), project: f.Project, outcome: f.Outcome, detail: f.Detail}
		switch f.Kind {
		case RecentUnitLanded, RecentUnitEnded:
			if f.Item != "" {
				c.subject = &ObjectRef{Kind: ObjectItem, ID: string(f.Item), Project: f.Project}
			}
		case RecentPendingRaised, RecentPendingAnswered:
			if f.Pending != "" {
				c.subject = &ObjectRef{Kind: ObjectPending, ID: string(f.Pending), Project: f.Project}
			}
		}
		out = append(out, c)
	}
	for _, f := range flow {
		c := recentCandidate{id: "flow:" + f.ID, kind: f.Kind, at: utc(f.At), project: f.Project, outcome: f.Outcome, detail: f.Detail}
		if f.Demand != nil && (f.Kind == RecentDemandDone || f.Kind == RecentReportConcluded) {
			d := *f.Demand
			c.demand = &d
		}
		out = append(out, c)
	}
	for _, f := range anomalies {
		cause, _, _ := strings.Cut(f.Key, ":")
		c := recentCandidate{id: "reconcile:" + f.ID, kind: f.Kind, at: utc(f.At), project: f.Project, outcome: cause}
		if f.First != nil {
			first := *f.First
			c.subject = &first
		}
		out = append(out, c)
	}
	for _, c := range out {
		if !recentKnownKind(c.kind) {
			return nil, fmt.Errorf("recent event %q has unknown kind %q", c.id, c.kind)
		}
	}
	return out, nil
}

func (r *recentReader) event(c recentCandidate, labels *Labels) RecentEvent {
	e := RecentEvent{ID: c.id, Kind: c.kind, At: c.at, Project: c.project, Demand: c.demand}
	if c.subject != nil {
		o := labels.Object(*c.subject)
		e.Subject = &o
	}
	switch c.kind {
	case RecentUnitEnded, RecentDemandDone, RecentReportConcluded, RecentControlNotApplied, RecentAnomalyAppeared, RecentAnomalyCleared:
		e.Outcome = c.outcome
	}
	if c.kind != RecentAnomalyAppeared && c.kind != RecentAnomalyCleared {
		if text := cutText(c.detail, recentDetailMax); text != "" {
			e.DetailHTML = r.markdown.Inline(text)
		}
	}
	return e
}

func recentKnownKind(k RecentKind) bool {
	switch k {
	case RecentUnitLanded, RecentUnitEnded, RecentDemandDone, RecentPendingRaised, RecentPendingAnswered,
		RecentAnomalyAppeared, RecentAnomalyCleared, RecentReportConcluded, RecentControlNotApplied:
		return true
	}
	return false
}
