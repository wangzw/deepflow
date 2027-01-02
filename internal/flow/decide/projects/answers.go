package projects

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// RecordAnswer returns the registration of the user's answer a to a pending
// item, given by the control whose input is in, and whether the answer
// applies. The item is looked up among the pending items of s's units, its
// tasks and the project itself. An item answered before gives only the
// control's result, not applied and naming the earlier answer; an item s
// lacks, and grant terms CheckTerms refuses, give only the control's result
// with the reason; all three return false. Otherwise the answer is recorded
// in the ledger, for an item withdrawn before as well, a grant is stored when
// a carries grant terms, and the control applies naming that grant.
func RecordAnswer(s *core.Snapshot, in core.Input, a flow.AnswerPending) (core.Fragment, bool) {
	p, _ := in.Payload.(core.ControlInput)
	req := p.Request
	item, found := findPending(s, a.Pending)
	switch {
	case !found:
		return core.Fragment{Flow: []core.FlowWrite{
			notApplied(req, fmt.Sprintf("pending item %s is not a pending item of this project", a.Pending)),
		}}, false
	case item.Answered:
		r := notApplied(req, "the pending item was answered before")
		r.Reply.Detail = flow.AnswerPendingDetail{EarlierAnswer: item.Answer}
		return core.Fragment{Flow: []core.FlowWrite{r}}, false
	}
	if a.Grant != nil {
		if reason := CheckTerms(*a.Grant, s.Now); reason != "" {
			return core.Fragment{Flow: []core.FlowWrite{notApplied(req, reason)}}, false
		}
	}
	control := string(req.ID)
	f := core.Fragment{Ledger: []port.LedgerWrite{port.AnswerPending{
		Pending: a.Pending,
		Text:    answerText(a),
		By: port.By{
			Registrant: port.Registrant{Kind: port.RegistrantKindControl, Control: control},
			Cause:      port.Cause{Kind: port.CauseKindControl, Control: control},
			Reason:     "the user answered the pending item",
		},
	}}}
	var d flow.AnswerPendingDetail
	if a.Grant != nil {
		g := StoreGrant(in, *a.Grant, req.Words, a.Pending)
		f.Flow = append(f.Flow, g)
		d.Grant = g.Grant
	}
	f.Flow = append(f.Flow, applied(req, d))
	return f, true
}

// findPending returns the pending item id among those of s's units, tasks
// and project, false when s holds none.
func findPending(s *core.Snapshot, id ids.PendingID) (port.PendingValue, bool) {
	lists := [][]port.PendingValue{s.ProjectView.Pendings}
	for _, u := range s.Units {
		lists = append(lists, u.Ledger.Pendings)
	}
	for _, t := range s.Tasks {
		lists = append(lists, t.Ledger.Pendings)
	}
	for _, l := range lists {
		if i := slices.IndexFunc(l, func(p port.PendingValue) bool { return p.ID == id }); i >= 0 {
			return l[i], true
		}
	}
	return port.PendingValue{}, false
}

// answerText is the ledger's text of the answer a: its choice, then its
// content on the next line; either alone when the other is empty.
func answerText(a flow.AnswerPending) string {
	switch {
	case a.Content == "":
		return a.Choice
	case a.Choice == "":
		return a.Content
	}
	return a.Choice + "\n" + a.Content
}
