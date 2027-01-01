package credentials_test

import (
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/decide/credentials"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// userBy registers the user's answers.
var userBy = port.By{Registrant: port.Registrant{Kind: port.RegistrantKindControl}, Reason: "the user answered"}

// book is the abstract ledger behind a snapshot.
type book struct {
	t *testing.T
	l *ledgermodel.Ledger
	s *core.Snapshot
}

// booked returns the abstract ledger seeded from s.
func booked(t *testing.T, s *core.Snapshot) *book {
	t.Helper()
	l := ledgermodel.New()
	must(t, l.Seed(s))
	return &book{t: t, l: l, s: s}
}

// record applies writes in order, fills the snapshot from the ledger as the
// next load does, and returns the result of each write.
func (b *book) record(writes ...port.LedgerWrite) []port.WriteResult {
	b.t.Helper()
	var out []port.WriteResult
	for _, w := range writes {
		r, _, err := b.l.Apply(w, now)
		must(b.t, err)
		out = append(out, r)
	}
	must(b.t, b.l.Fill(b.s))
	return out
}

const (
	project ids.ProjectID = "0190a0b2-0000-7000-8000-000000000d01"
	unitA   ids.ItemID    = "0190a0b2-0000-7000-8000-000000000e01"
	session ids.SessionID = "0190a0b2-0000-7000-8000-000000000f01"
	run     ids.RunID     = "0190a0b2-0000-7000-8000-000000000f02"
)

var (
	now     = time.Date(2027, 1, 1, 12, 0, 0, 0, time.UTC)
	projObj = core.ObjectRef{Kind: core.ObjectProject}
	unitObj = core.ObjectRef{Kind: core.ObjectUnit, ID: string(unitA)}
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func rules(t *testing.T) *core.Rules {
	t.Helper()
	var r core.Rules
	must(t, credentials.Register(&r))
	return &r
}

// snapshot returns a project whose policy declares build as its build
// credentials, holding unit A in state with the edits.
func snapshot(state flow.UnitState, build []string, edits ...coretest.UnitEdit) *core.Snapshot {
	return coretest.NewSnapshot(project, now,
		coretest.WithProjectView(func(p *core.ProjectView) { p.Policy.BuildCredentials = build }),
		coretest.WithUnit(unitA, state, edits...))
}

// withHold adds a hold of reason awaiting-pending on the unit, waiting for
// pending and marked with mark; a non-empty releasedFor releases it with that
// reason.
func withHold(id port.HoldID, pending ids.PendingID, mark core.HoldMark, releasedFor string) coretest.UnitEdit {
	return func(u *core.UnitView) {
		h := port.Hold{
			ID: id, Item: u.Ledger.ID, Reason: string(flow.HoldAwaitingPending),
			Awaiting: port.HoldAwaiting{Pending: pending}, PlacedAt: now.Add(-time.Hour),
		}
		if releasedFor != "" {
			at := now.Add(-time.Minute)
			h.ReleasedAt, h.ReleaseReason = &at, releasedFor
		}
		u.Ledger.Holds = append(u.Ledger.Holds, h)
		if u.Flow.Engine.Holds == nil {
			u.Flow.Engine.Holds = map[port.HoldID]core.HoldMark{}
		}
		u.Flow.Engine.Holds[id] = mark
	}
}

func withPending(p port.PendingValue) coretest.UnitEdit {
	return func(u *core.UnitView) { u.Ledger.Pendings = append(u.Ledger.Pendings, p) }
}

func input(kind core.InputKind, p core.Payload) core.Input {
	return core.Input{Kind: kind, Identity: p.Identity(), Project: project, At: now, Payload: p}
}

// startRef is the action of the engineer's start the results below are about.
var startRef = core.ActionRef{Kind: core.ActionStartEngineer, Key: "start-engineer/1", Object: unitObj}

// notStartedAction is the result of a start of the unit's engineer that did
// not start for lack of names.
func notStartedAction(t *testing.T, names ...string) core.Input {
	t.Helper()
	data, err := core.EncodeCredentialsMissing(names)
	must(t, err)
	return input(core.InputActionResult, core.ActionResultInput{
		Action: startRef, Try: 1,
		Outcome: core.ActionOutcome{Status: core.StatusCredentialsMissing, Data: data},
	})
}

// notStartedRun is the end of a run whose start, resent after a restart,
// found names missing.
func notStartedRun(names ...string) core.Input {
	return input(core.InputRunOutcome, core.RunInput{
		Run: run, Session: session,
		Outcome: port.Outcome{
			Kind: port.OutcomeNotStarted, NotStartedReason: port.NotStartedCredentialsMissing, MissingCredentials: names,
		},
	})
}

func unitRule(t *testing.T, r *core.Rules, s *core.Snapshot, in core.Input) core.Plan {
	t.Helper()
	e, ok := r.Units.Lookup("凭证取不到而没有启动", flow.UnitImplementing)
	if !ok {
		t.Fatal("no unit rule")
	}
	return validated(t, e.Rule(s, in, unitObj))
}

func otherRule(t *testing.T, r *core.Rules, name core.TableInput, s *core.Snapshot, in core.Input, o core.ObjectRef) core.Plan {
	t.Helper()
	e, ok := r.Other.Lookup(name)
	if !ok {
		t.Fatalf("no rule for %s", name)
	}
	return validated(t, e.Rule(s, in, o))
}

func validated(t *testing.T, p core.Plan) core.Plan {
	t.Helper()
	if err := p.Validate(); err != nil {
		t.Fatalf("plan: %v", err)
	}
	return p
}

// applyBound plays the line: every ledger write of p answers with the pending
// item p<i> and the hold h<i>, and each bound write is built from the results
// up to its After and those of the bound ledger writes before it. It returns
// the bound ledger writes and the bound flow writes.
func applyBound(t *testing.T, p core.Plan) (ledger []port.LedgerWrite, flowWrites []core.FlowWrite) {
	t.Helper()
	var results []port.WriteResult
	for i := range p.Ledger {
		results = append(results, port.WriteResult{Pending: ids.PendingID("p" + string(rune('0'+i))), Hold: port.HoldID("h" + string(rune('0'+i)))})
	}
	var bound []port.WriteResult
	for i, b := range p.Bound {
		in := append(append([]port.WriteResult{}, results[:b.After+1]...), bound...)
		switch {
		case b.Ledger != nil:
			w, err := b.Ledger(in)
			must(t, err)
			ledger = append(ledger, w)
			bound = append(bound, port.WriteResult{Hold: port.HoldID("b" + string(rune('0'+i)))})
		default:
			w, err := b.Flow(in)
			must(t, err)
			flowWrites = append(flowWrites, w)
		}
	}
	return ledger, flowWrites
}
