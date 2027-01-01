package dashboard

import (
	"cmp"
	"context"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// PendingFact is one pending item neither answered nor withdrawn. Raiser is
// empty when the engine raised it. Its subject is Item when that is set, else
// Report when that is set, else Project, with TargetBranch or Credential (a
// credential name, never a value) as what it concerns there.
type PendingFact struct {
	ID             ids.PendingID
	Question       string
	Background     string
	Options        []string
	Recommendation string
	Raiser         ids.RunID
	Project        ids.ProjectID
	Item           ids.ItemID
	TargetBranch   string
	Credential     string
	Report         ids.ReportID
	RaisedAt       time.Time
}

// PendingHoldFact says that Item has an open hold that waits for the answer to
// Pending.
type PendingHoldFact struct {
	Pending ids.PendingID
	Item    ids.ItemID
}

// PendingsPort is the source of the pending block. Both methods narrow to
// project when it is not empty.
type PendingsPort interface {
	OpenPendings(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]PendingFact, error)
	HeldForPending(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]PendingHoldFact, error)
}

type pendingReader struct {
	db       *gorm.DB
	pendings PendingsPort
	labeler  *Labeler
	markdown Markdown
}

// newPendingReader returns the reader of the pending block. db is the handle a
// read opens its transaction on when it gets none; markdown is the only
// renderer of the texts.
func newPendingReader(db *gorm.DB, pendings PendingsPort, labeler *Labeler, markdown Markdown) (BlockReader, error) {
	var problems []string
	if db == nil {
		problems = append(problems, "nil db")
	}
	if pendings == nil {
		problems = append(problems, "nil pendings")
	}
	if labeler == nil {
		problems = append(problems, "nil labeler")
	}
	if markdown == nil {
		problems = append(problems, "nil markdown")
	}
	if err := joinProblems("dashboard: pending reader", problems); err != nil {
		return nil, err
	}
	return &pendingReader{db: db, pendings: pendings, labeler: labeler, markdown: markdown}, nil
}

func (*pendingReader) Name() BlockName { return BlockPending }

// Read lists the open pending items, oldest first and by id among equals. The
// question and the options are rendered inline, the background and the
// recommendation as blocks, and a blank text stays empty without a call to the
// renderer.
func (r *pendingReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	if err := checkTenant(ctx); err != nil {
		return nil, err
	}
	var out PendingBlock
	err := readIn(ctx, r.db, tx, func(tx *gorm.DB) error {
		facts, err := r.pendings.OpenPendings(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		holds, err := r.pendings.HeldForPending(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		var need LabelNeed
		for _, f := range facts {
			need.Run(f.Raiser)
			need.Item(f.Item)
			need.Object(pendingTargetRef(f))
		}
		heldBy := make(map[ids.PendingID][]ids.ItemID)
		for _, h := range holds {
			heldBy[h.Pending] = append(heldBy[h.Pending], h.Item)
		}
		for _, f := range facts {
			for _, it := range heldBy[f.ID] {
				need.Item(it)
			}
		}
		labels, err := r.labeler.Resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		out = PendingBlock{Items: make([]PendingItem, 0, len(facts))}
		for _, f := range facts {
			out.Items = append(out.Items, r.item(f, heldBy[f.ID], labels))
		}
		return nil
	})
	if err != nil {
		return nil, blockError(BlockPending, err)
	}
	slices.SortFunc(out.Items, func(a, b PendingItem) int {
		return cmp.Or(a.RaisedAt.Compare(b.RaisedAt), cmp.Compare(a.ID, b.ID))
	})
	return out, nil
}

func (r *pendingReader) item(f PendingFact, held []ids.ItemID, labels *Labels) PendingItem {
	p := PendingItem{
		ID:                 f.ID,
		QuestionHTML:       r.render(f.Question, r.markdown.Inline),
		BackgroundHTML:     r.render(f.Background, r.markdown.Block),
		Options:            make([]PendingOption, 0, len(f.Options)),
		RecommendationHTML: r.render(f.Recommendation, r.markdown.Block),
		RaisedAt:           utc(f.RaisedAt),
		Target:             labels.Object(pendingTargetRef(f)),
	}
	for _, o := range f.Options {
		p.Options = append(p.Options, PendingOption{HTML: r.render(o, r.markdown.Inline)})
	}
	if f.Raiser == "" {
		p.RaisedBy.Engine = true
	} else {
		p.RaisedBy.Session = labels.Session(f.Raiser)
	}
	if f.Item == "" && f.Report == "" {
		switch {
		case f.TargetBranch != "":
			p.Target.Title = f.TargetBranch
		case f.Credential != "":
			p.Target.Title = f.Credential
		}
	}

	blocked := make(map[ids.ItemID]ItemLabel)
	for _, id := range append([]ids.ItemID{f.Item}, held...) {
		if l := labels.Item(id); l != nil {
			blocked[id] = *l
		}
	}
	p.Blocks = make([]ItemLabel, 0, len(blocked))
	for _, l := range blocked {
		p.Blocks = append(p.Blocks, l)
	}
	slices.SortFunc(p.Blocks, func(a, b ItemLabel) int {
		return cmp.Or(cmp.Compare(a.Title, b.Title), cmp.Compare(a.ID, b.ID))
	})
	return p
}

// pendingTargetRef is the object a pending item concerns: its item, else the
// project a report or a project subject belongs to.
func pendingTargetRef(f PendingFact) ObjectRef {
	if f.Item != "" {
		return ObjectRef{Kind: ObjectItem, ID: string(f.Item), Project: f.Project}
	}
	return ObjectRef{Kind: ObjectProject, ID: string(f.Project), Project: f.Project}
}

func (*pendingReader) render(text string, render func(string) HTML) HTML {
	if strings.TrimSpace(text) == "" {
		return ""
	}
	return render(text)
}
