package inputs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
)

// decoders reads back the payload of each source whose inputs are stored in
// flow_inputs (design-flow "核心数据结构", row 引擎自己的输入). Of the question
// source only the answer another project's line released is stored.
var decoders = map[core.Source]func(core.InputKind, []byte) (core.Payload, error){
	core.SourceControl:   decodeControl,
	core.SourceQuestion:  decodeAs[core.QuestionInput],
	core.SourceAction:    decodeAs[core.ActionResultInput],
	core.SourceSituation: decodeAs[core.SituationInput],
	core.SourceDelivery:  decodeAs[core.DeliveryInput],
	core.SourceTimer:     decodeAs[core.TimerInput],
}

func stored(k core.InputKind) bool {
	if k.Source() == core.SourceQuestion {
		return k == core.InputQuestionAnswerReleased
	}
	_, ok := decoders[k.Source()]
	return ok
}

// storedControl is a control request with its payload in
// flow.EncodeControl's form, which keeps the control's kind with it.
type storedControl struct {
	ID           ids.IdempotencyKey
	Conversation ids.ConversationID
	Words        string
	Control      json.RawMessage
}

// Encode returns the stored form of in, one of the engine's own inputs: a
// control, an action result, a timer, an answer another project's line
// released, a situation or a delivery. The payload is the encoding/json form
// of its core type; a control's request keeps its payload in
// flow.EncodeControl's form. It returns core.ErrInvalid for an input of any
// other kind and for one that fails Input.Validate.
func Encode(in core.Input) (store.Input, error) {
	if !stored(in.Kind) {
		return store.Input{}, fmt.Errorf("%w: input %s is not one of the engine's own", core.ErrInvalid, in.Kind)
	}
	if err := in.Validate(); err != nil {
		return store.Input{}, err
	}
	raw, err := encodePayload(in.Payload)
	if err != nil {
		return store.Input{}, fmt.Errorf("%w: payload of input %s: %w", core.ErrInvalid, in.Kind, err)
	}
	return store.Input{Project: in.Project, Kind: string(in.Kind), Identity: in.Identity, Payload: raw, At: in.At}, nil
}

func encodePayload(p core.Payload) (json.RawMessage, error) {
	c, ok := p.(core.ControlInput)
	if !ok {
		return json.Marshal(p)
	}
	control, err := flow.EncodeControl(c.Request.Control)
	if err != nil {
		return nil, err
	}
	r := c.Request
	return json.Marshal(storedControl{ID: r.ID, Conversation: r.Conversation, Words: r.Words, Control: control})
}

// Decode reads back an input in its stored form. It returns core.ErrInvalid
// when the stored kind is not one of the engine's own inputs; when the
// payload is not one JSON value, has a field the kind's payload type lacks or
// holds a control of another kind; and when the decoded input fails
// Input.Validate.
func Decode(rec store.Input) (core.Input, error) {
	kind, err := core.ParseInputKind(rec.Kind)
	if err != nil {
		return core.Input{}, err
	}
	if !stored(kind) {
		return core.Input{}, fmt.Errorf("%w: input %s is not one of the engine's own", core.ErrInvalid, kind)
	}
	p, err := decoders[kind.Source()](kind, rec.Payload)
	if err != nil {
		return core.Input{}, fmt.Errorf("%w: payload of input %s: %w", core.ErrInvalid, kind, err)
	}
	in := core.Input{Kind: kind, Identity: rec.Identity, Project: rec.Project, At: rec.At, Payload: p}
	if err = in.Validate(); err != nil {
		return core.Input{}, err
	}
	return in, nil
}

// decodeControl reads the control kind from k, whose text is the control
// source's, a hyphen and the control kind's (core.InputKind).
func decodeControl(k core.InputKind, raw []byte) (core.Payload, error) {
	var r storedControl
	if err := strictUnmarshal(raw, &r); err != nil {
		return nil, err
	}
	kind := flow.ControlKind(strings.TrimPrefix(string(k), string(core.SourceControl)+"-"))
	c, err := flow.DecodeControl(kind, r.Control)
	if err != nil {
		return nil, err
	}
	return core.ControlInput{Request: flow.ControlRequest{
		ID: r.ID, Conversation: r.Conversation, Words: r.Words, Control: c,
	}}, nil
}

func decodeAs[P core.Payload](_ core.InputKind, raw []byte) (core.Payload, error) {
	var p P
	if err := strictUnmarshal(raw, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// strictUnmarshal refuses a field v lacks, so a payload stored under a kind
// of another source is not read as an empty one.
func strictUnmarshal(raw []byte, v any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return errors.New("data after the JSON value")
	}
	return nil
}
