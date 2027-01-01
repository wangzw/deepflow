package inputs_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

const (
	project      = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	otherProject = ids.ProjectID("0190a0b2-0000-7000-8000-000000000002")
	unit         = ids.ItemID("0190a0b2-0000-7000-8000-000000000003")
	run          = ids.RunID("0190a0b2-0000-7000-8000-000000000005")
	session      = ids.SessionID("0190a0b2-0000-7000-8000-000000000006")
)

func at(s int64) time.Time { return time.Unix(1_800_000_000+s, 0).UTC() }

func input(kind core.InputKind, project ids.ProjectID, at time.Time, p core.Payload) core.Input {
	return core.Input{Kind: kind, Identity: p.Identity(), Project: project, At: at, Payload: p}
}

// grantAnswer is a control called with the user's words whose payload nests a
// pointer, a time and a list.
func grantAnswer() core.Input {
	until := at(86_400)
	return input(core.InputControlAnswerPending, project, at(1), core.ControlInput{Request: flow.ControlRequest{
		ID: "conversation:answer-1", Conversation: coretest.Conversation, Words: "grant both until tomorrow",
		Control: flow.AnswerPending{
			Pending: "0190a0b2-0000-7000-8000-000000000008", Choice: "grant",
			Grant: &flow.GrantTerms{Scope: "release", Until: &until, Credentials: []string{"deploy", "publish"}},
		},
	}})
}

func releasedAnswer() core.Input {
	return input(core.InputQuestionAnswerReleased, project, at(4), core.QuestionInput{Question: port.QuestionRecord{
		ID: "question-1", Run: run, Session: session, Target: unit, TargetProject: otherProject,
		Text: "Which date format?", AskedAt: at(0), Answer: &port.Answer{Text: "ISO 8601", Source: port.AnswerSourceEngine, At: at(4)},
	}})
}

func serviceSituation() core.Input {
	return coretest.Situation(core.InputSituationNoOutput, "", at(5), run, session)
}

func deliveredReport() core.Input {
	return coretest.Delivery(core.InputDeliveryReport, project, at(6), core.DeliveryInput{
		Report: "0190a0b2-0000-7000-8000-000000000007", Number: 1, From: otherProject, Content: "dates misread",
		Task: "0190a0b2-0000-7000-8000-000000000004", Existing: []ids.ItemID{unit}, Decisions: []ids.DecisionID{"0190a0b2-0000-7000-8000-000000000009"},
	})
}

// TestCodecRoundTrip checks that an input of each stored source comes back
// from its stored form as it was. Every payload but a control's is stored as
// the encoding/json form of its core type, so an action result or a fired
// timer marshalled that way elsewhere reads back alike; a control keeps
// flow.EncodeControl's form of its payload.
func TestCodecRoundTrip(t *testing.T) {
	for name, in := range map[string]core.Input{
		"control": grantAnswer(),
		"action result": input(core.InputActionResult, project, at(2), core.ActionResultInput{
			Action: core.ActionRef{Kind: core.ActionStartEngineer, Key: "start/1", Object: core.ObjectRef{Kind: core.ObjectUnit, ID: string(unit)}},
			Outcome: core.ActionOutcome{
				Status: core.StatusFailed, Detail: "no sandbox", Data: json.RawMessage(`{"place":3}`), RetryAt: at(60),
			},
			Try: 2,
		}),
		"timer": input(core.InputTimerDeferredInputRetry, project, at(3), core.TimerInput{
			Key: "deferred/ledger/12", Object: core.ObjectRef{Kind: core.ObjectProject}, Due: at(3), Payload: json.RawMessage(`{"attempts":2}`),
		}),
		"released answer":         releasedAnswer(),
		"service-level situation": serviceSituation(),
		"delivery":                deliveredReport(),
	} {
		t.Run(name, func(t *testing.T) {
			rec, err := inputs.Encode(in)
			if err != nil {
				t.Fatalf("Encode: %v", err)
			}
			if rec.Project != in.Project || rec.Kind != string(in.Kind) || rec.Identity != in.Identity || !rec.At.Equal(in.At) {
				t.Errorf("Encode: %+v; want the input's project, kind, identity and time", rec)
			}
			payload, want := rec.Payload, json.RawMessage(nil)
			if ctl, ok := in.Payload.(core.ControlInput); ok {
				var fields struct{ Control json.RawMessage }
				if uerr := json.Unmarshal(rec.Payload, &fields); uerr != nil {
					t.Fatalf("stored control %s: %v", rec.Payload, uerr)
				}
				payload = fields.Control
				want, err = flow.EncodeControl(ctl.Request.Control)
			} else {
				want, err = json.Marshal(in.Payload)
			}
			if err != nil || !bytes.Equal(payload, want) {
				t.Errorf("stored payload %s, want %s (%v)", payload, want, err)
			}
			if got, err := inputs.Decode(rec); err != nil || !reflect.DeepEqual(got, in) {
				t.Errorf("Decode: %+v, %v; want %+v", got, err, in)
			}
		})
	}
}

// TestCodecRefusesOtherSources checks that Encode refuses, with
// core.ErrInvalid, a valid input of each kind not stored as the engine's own,
// and an input of a stored kind that fails Input.Validate.
func TestCodecRefusesOtherSources(t *testing.T) {
	asked := port.QuestionRecord{ID: "question-2", Run: run, Session: session, Text: "Which branch?", AskedAt: at(1)}
	answered := asked
	answered.Answer = &port.Answer{Text: "main", Source: port.AnswerSourceUser, At: at(2)}
	for name, in := range map[string]core.Input{
		"run outcome":       coretest.Run(project, at(1), run, session, "", nil),
		"question asked":    coretest.Question(project, at(1), asked),
		"question answered": coretest.Question(project, at(2), answered),
		"train event": coretest.Train(project, at(1), port.TrainEvent{
			Seq: 3, Kind: port.TrainEventTargetRecovered, At: at(1), Payload: port.TargetRecoveredPayload{Target: "main"},
		}),
		"ledger change":       coretest.Ledger(project, at(1), port.LedgerChange{Number: 4, Kind: port.LedgerChangeEvent, At: at(1)}),
		"external change":     coretest.External(project, at(1), port.ExternalChange{Number: 5, Kind: port.ExternalChangeKindIssueClosed, At: at(1)}),
		"assistant run ended": coretest.AssistantRunEnded(at(1), run, session),
	} {
		t.Run(name, func(t *testing.T) {
			if err := in.Validate(); err != nil {
				t.Fatalf("the input fails Validate, so its refusal proves nothing: %v", err)
			}
			if rec, err := inputs.Encode(in); !errors.Is(err, core.ErrInvalid) {
				t.Errorf("Encode: %+v, %v; want core.ErrInvalid", rec, err)
			}
		})
	}
	bad := releasedAnswer()
	bad.Identity = "question-9"
	if rec, err := inputs.Encode(bad); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("Encode of an input whose identity is not its payload's: %+v, %v; want core.ErrInvalid", rec, err)
	}
}

// TestDecodeRefusesMismatch checks that Decode refuses, with core.ErrInvalid,
// a stored kind not stored as the engine's own, a payload of another source
// or of another control, a payload that is not one JSON value, and a decoded
// input that fails Input.Validate.
func TestDecodeRefusesMismatch(t *testing.T) {
	encode := func(in core.Input) store.Input {
		t.Helper()
		rec, err := inputs.Encode(in)
		if err != nil {
			t.Fatalf("Encode %s: %v", in.Kind, err)
		}
		return rec
	}
	situation := encode(coretest.Situation(core.InputSituationNotStopping, project, at(1), run, session))
	hold := encode(coretest.Control(project, at(1), "conversation:hold-1", flow.HoldItem{Item: unit}))
	// A run's payload holds a situation's fields and more, so read leniently
	// under the situation's kind it would pass as a valid situation.
	runPayload, err := json.Marshal(core.RunInput{Run: run, Session: session, Outcome: port.Outcome{Kind: port.OutcomeStopped}})
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	for _, c := range []struct {
		name string
		rec  store.Input
		edit func(*store.Input)
	}{
		{"unknown kind", situation, func(r *store.Input) { r.Kind = "situation-unknown" }},
		{"kind of a source not stored", situation, func(r *store.Input) { r.Kind = string(core.InputAssistantRunEnded) }},
		{"question not released", encode(releasedAnswer()), func(r *store.Input) { r.Kind = string(core.InputQuestionAnswered) }},
		{"payload of another source", situation, func(r *store.Input) { r.Payload = runPayload }},
		{"payload of another control", hold, func(r *store.Input) { r.Kind = string(core.InputControlReleaseHold) }},
		{"payload not JSON", situation, func(r *store.Input) { r.Payload = json.RawMessage(`{"Run":`) }},
		{"data after the payload", situation, func(r *store.Input) { r.Payload = append(r.Payload, "{}"...) }},
		{"identity not the payload's", situation, func(r *store.Input) { r.Identity = string(session) }},
		{"project missing", encode(deliveredReport()), func(r *store.Input) { r.Project = "" }},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec := c.rec
			rec.Payload = append(json.RawMessage(nil), rec.Payload...)
			c.edit(&rec)
			if got, err := inputs.Decode(rec); !errors.Is(err, core.ErrInvalid) {
				t.Errorf("Decode %+v: %+v, %v; want core.ErrInvalid", rec, got, err)
			}
		})
	}
}
