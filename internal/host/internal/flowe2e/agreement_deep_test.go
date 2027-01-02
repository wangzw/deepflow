//go:build flowagree

package flowe2e_test

import (
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestLedgerAdapterAgreesWithModelEveryWrite runs the sequences that
// TestLedgerAdapterAgreesWithModel compares only after selected writes, and
// compares them after every write.
func TestLedgerAdapterAgreesWithModelEveryWrite(t *testing.T) {
	for _, seq := range agreementSequences {
		if seq.gate == nil {
			continue
		}
		t.Run(seq.name, func(t *testing.T) {
			t.Parallel()
			runSequence(t, seq.steps, nil, false)
		})
	}
}

// TestLedgerAdapterDecisionsAgreeWithModel runs every sequence and the
// decision sequence, and after the writes TestLedgerAdapterAgreesWithModel
// compares the values after, compares also the decisions about the items
// the sequence created.
func TestLedgerAdapterDecisionsAgreeWithModel(t *testing.T) {
	for _, seq := range append(slices.Clone(agreementSequences), sequence{name: "decisions", steps: decisionSteps()}) {
		t.Run(seq.name, func(t *testing.T) {
			t.Parallel()
			runSequence(t, seq.steps, seq.gate, true)
		})
	}
}

// decisionSteps record decisions about two units, their task and the
// project, one of them resting on a grant and one on the answer to a
// pending item, and correct the texts of one.
func decisionSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TD", "REQ-decision-001")},
				Units: []port.NewUnit{unit("D-1", "TD"), unit("D-2", "TD")}, By: engine,
			}
		}),
		{name: "d1-deploy", write: func(s *side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Item: s.item("D-1"), Source: port.DecisionSourceSession,
				Question: "Deploy D-1 to staging?", Options: []string{"deploy", "wait"}, Choice: "deploy",
				Rationale: "Grant G covers it.", Undo: "Roll the deployment back.", Basis: &port.Basis{Grant: "G"},
				By: byRun("run-d1-1"),
			}
		}},
		raise("d2-store", "D-2", port.PendingKindDecision, port.PendingStopsAction, "run-d2-1"),
		answer("d2-store-answered", "d2-store", "go on"),
		{name: "d2-go-on", write: func(s *side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Item: s.item("D-2"), Source: port.DecisionSourceUser, Question: "How should D-2 go on?",
				Choice: "go on", Basis: &port.Basis{Pending: s.result("d2-store").Pending}, By: engine,
			}
		}},
		{name: "td-split", write: func(s *side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Item: s.item("TD"), Source: port.DecisionSourceUser, Question: "Split TD?",
				Choice: "no", By: engine,
			}
		}},
		{name: "project-branch", write: func(*side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Source: port.DecisionSourceUser, Question: "Which target branch?", Choice: "main", By: engine,
			}
		}},
		{name: "d1-deploy-corrected", write: func(s *side) port.LedgerWrite {
			return port.Correct{
				Decision: s.result("d1-deploy").Decision,
				DecisionFix: &port.DecisionFix{
					Options: []string{"deploy", "wait", "ask"}, Choice: ptr("wait"), Rationale: ptr("Grant G has expired."),
				},
				By: because("The grant had expired"),
			}
		}},
		{name: "d1-ask", write: func(s *side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Item: s.item("D-1"), Source: port.DecisionSourceSession,
				Question: "Ask for a new grant?", Options: []string{"ask", "drop"}, Choice: "ask",
				Rationale: "D-1 needs staging.", Undo: "Withdraw the request.", By: byRun("run-d1-2"),
			}
		}},
	}
}
