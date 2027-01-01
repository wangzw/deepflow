package records_test

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/records"
)

// TestControlDetailRoundTrip checks that every control detail reads back
// from its stored form unchanged, that no detail is stored as none, and that
// a detail stored for a kind without one or with an unknown field is refused.
func TestControlDetailRoundTrip(t *testing.T) {
	details := []flow.ControlDetail{
		flow.RegisterProjectDetail{Project: project, Remote: "git@example.com:a.git"},
		flow.SetPolicyDetail{MissingCredentials: []string{"deploy"}},
		flow.SubmitRequirementDetail{Requirement: "req-a"},
		flow.AnswerPendingDetail{EarlierAnswer: "yes", Grant: "grant-a", MissingCredentials: []string{"deploy"}},
		flow.GiveGrantDetail{Grant: "grant-a", MissingCredentials: []string{"deploy"}},
		flow.AddInstructionDetail{Instruction: "instruction-a"},
		flow.TellDetail{Outcome: flow.TellHandedToEngine},
		flow.CancelDetail{Landed: true},
	}
	for _, d := range details {
		raw, err := records.EncodeControlDetail(d)
		if err != nil {
			t.Fatalf("EncodeControlDetail(%#v): %v", d, err)
		}
		if got, err := records.DecodeControlDetail(d.Kind(), raw); err != nil || !reflect.DeepEqual(got, d) {
			t.Errorf("%s: %s reads back as %#v, %v; want %#v", d.Kind(), raw, got, err, d)
		}
	}
	if raw, err := records.EncodeControlDetail(nil); err != nil || raw != nil {
		t.Errorf("EncodeControlDetail(nil) = %s, %v; want nothing", raw, err)
	}
	if got, err := records.DecodeControlDetail(flow.ControlPauseProject, nil); err != nil || got != nil {
		t.Errorf("DecodeControlDetail of nothing = %#v, %v; want nil", got, err)
	}
	for _, c := range []struct {
		kind flow.ControlKind
		raw  string
	}{{flow.ControlPauseProject, `{}`}, {flow.ControlTellSession, `{"Outcome":"delivered","Extra":1}`}, {flow.ControlCancelUnit, `{`}} {
		if _, err := records.DecodeControlDetail(c.kind, json.RawMessage(c.raw)); !errors.Is(err, core.ErrInvalid) {
			t.Errorf("DecodeControlDetail(%s, %s): %v, want ErrInvalid", c.kind, c.raw, err)
		}
	}
}
