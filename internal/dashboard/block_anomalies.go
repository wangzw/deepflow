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

// anomalyErrorChars is the length a last error is cut to.
const anomalyErrorChars = 500

// AffectedFact is an object an anomaly affects, what it waits for and the
// last error of its action, one line of text that carries no command output
// or credential.
type AffectedFact struct {
	Object    ObjectRef
	Since     *time.Time
	Waiting   []WaitFact
	LastError string
}

// AnomalyFact is one current anomaly, one per cause key, as reconcile lists
// it with the stall records and the stopped runs already composed. Known is
// the user's mark, when there is one.
type AnomalyFact struct {
	Key           string
	Source        AnomalySource
	StopsDispatch bool
	Since         time.Time
	Known         *KnownMark
	Affected      []AffectedFact
}

// AnomalyFacts is what one check of reconcile lists. CheckedAt is the zero
// time before the first successful check.
type AnomalyFacts struct {
	CheckedAt time.Time
	Anomalies []AnomalyFact
}

// AnomaliesPort is the source of the anomalies block. It returns every
// anomaly, whatever project the page shows.
type AnomaliesPort interface {
	CurrentAnomalies(ctx context.Context, tx *gorm.DB) (AnomalyFacts, error)
}

type anomaliesReader struct {
	db        *gorm.DB
	anomalies AnomaliesPort
	labeler   *Labeler
}

// newAnomaliesReader returns the reader of the anomalies block. db is the
// handle a read opens its transaction on when it gets none.
func newAnomaliesReader(db *gorm.DB, anomalies AnomaliesPort, labeler *Labeler) (BlockReader, error) {
	var problems []string
	if db == nil {
		problems = append(problems, "nil db")
	}
	if anomalies == nil {
		problems = append(problems, "nil anomalies")
	}
	if labeler == nil {
		problems = append(problems, "nil labeler")
	}
	if err := joinProblems("dashboard: anomalies reader", problems); err != nil {
		return nil, err
	}
	return &anomaliesReader{db: db, anomalies: anomalies, labeler: labeler}, nil
}

func (*anomaliesReader) Name() BlockName { return BlockAnomalies }

// Read lists the anomalies oldest first and by key among equals. With a
// project in the request an anomaly stays when one of its affected objects
// belongs to the project or none belongs to any project, and it then lists
// only the project's objects, or every object when it has no project at all.
func (r *anomaliesReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	var out AnomaliesBlock
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		facts, err := r.anomalies.CurrentAnomalies(ctx, tx)
		if err != nil {
			return err
		}
		kept := make([]AnomalyFact, 0, len(facts.Anomalies))
		var need LabelNeed
		for _, fact := range facts.Anomalies {
			a, ok := anomalyNarrow(fact, req.Project)
			if !ok {
				continue
			}
			kept = append(kept, a)
			for _, af := range a.Affected {
				need.Object(af.Object)
				for _, w := range af.Waiting {
					if w.Object != nil {
						need.Object(*w.Object)
					}
				}
			}
		}
		labels, err := r.labeler.Resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		out = AnomaliesBlock{Anomalies: make([]Anomaly, 0, len(kept))}
		if !facts.CheckedAt.IsZero() {
			at := utc(facts.CheckedAt)
			out.CheckedAt = &at
		}
		for _, a := range kept {
			item, err := anomalyItem(a, labels)
			if err != nil {
				return err
			}
			out.Anomalies = append(out.Anomalies, item)
		}
		return nil
	})
	if err != nil {
		return nil, blockError(BlockAnomalies, err)
	}
	slices.SortFunc(out.Anomalies, func(a, b Anomaly) int {
		return cmp.Or(a.Since.Compare(b.Since), cmp.Compare(a.Key, b.Key))
	})
	return out, nil
}

// anomalyNarrow applies the project of the request to a. It returns a copy
// whose affected objects are the ones to list, and false when the anomaly
// does not belong in the project's view.
func anomalyNarrow(a AnomalyFact, project ids.ProjectID) (AnomalyFact, bool) {
	if project == "" {
		return a, true
	}
	serviceLevel := true
	var own []AffectedFact
	for _, af := range a.Affected {
		if af.Object.Project != "" {
			serviceLevel = false
		}
		if af.Object.Project == project {
			own = append(own, af)
		}
	}
	if serviceLevel {
		return a, true
	}
	if len(own) == 0 {
		return a, false
	}
	a.Affected = own
	return a, true
}

func anomalyItem(a AnomalyFact, labels *Labels) (Anomaly, error) {
	cause, arg, _ := strings.Cut(a.Key, ":")
	out := Anomaly{Key: a.Key, Cause: cause, Argument: arg, Source: a.Source, Since: utc(a.Since)}
	if a.StopsDispatch {
		reason := DispatchStopReason(cause)
		if !slices.Contains(dispatchStopReasons, reason) {
			return Anomaly{}, fmt.Errorf("anomaly %q stops dispatch but its cause is not a dispatch stop reason", a.Key)
		}
		out.DispatchStop = &reason
	}
	if a.Known != nil {
		out.Known = &KnownMark{Reason: a.Known.Reason, At: utc(a.Known.At)}
	}

	affected := slices.Clone(a.Affected)
	slices.SortStableFunc(affected, func(x, y AffectedFact) int {
		return cmp.Or(anomalyCompareSince(x.Since, y.Since),
			cmp.Compare(x.Object.Kind, y.Object.Kind), cmp.Compare(x.Object.ID, y.Object.ID),
			cmp.Compare(x.Object.Project, y.Object.Project))
	})
	out.Affected = make([]AffectedObject, 0, len(affected))
	for _, af := range affected {
		o := AffectedObject{
			Object:    labels.Object(af.Object),
			Since:     utcPtr(af.Since),
			Waiting:   make([]Wait, 0, len(af.Waiting)),
			LastError: cutText(af.LastError, anomalyErrorChars),
		}
		for _, w := range af.Waiting {
			o.Waiting = append(o.Waiting, labels.Wait(w))
		}
		out.Affected = append(out.Affected, o)
	}
	return out, nil
}

// anomalyCompareSince orders times oldest first and a missing time last.
func anomalyCompareSince(a, b *time.Time) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	}
	return a.Compare(*b)
}
