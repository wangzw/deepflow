package records

import (
	"bytes"
	"encoding/json"
	"fmt"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
)

// EncodeControlDetail returns the stored form of d, ControlResult.Result:
// encoding/json of d, empty for a nil d.
func EncodeControlDetail(d flow.ControlDetail) (json.RawMessage, error) {
	if d == nil {
		return nil, nil
	}
	return json.Marshal(d)
}

// DecodeControlDetail reads the stored detail of a control of kind k back to
// the detail EncodeControlDetail was given: nil for an empty raw. A kind
// without a detail, an unknown field or malformed JSON is an error wrapping
// core.ErrInvalid.
func DecodeControlDetail(k flow.ControlKind, raw json.RawMessage) (flow.ControlDetail, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	decode, ok := detailDecoders[k]
	if !ok {
		return nil, fmt.Errorf("%w: a %s control has no detail", core.ErrInvalid, k)
	}
	d, err := decode(raw)
	if err != nil {
		return nil, fmt.Errorf("%w: detail of a %s control: %w", core.ErrInvalid, k, err)
	}
	return d, nil
}

var detailDecoders = map[flow.ControlKind]func(json.RawMessage) (flow.ControlDetail, error){
	flow.ControlRegisterProject:   decodeDetail[flow.RegisterProjectDetail],
	flow.ControlSetPolicy:         decodeDetail[flow.SetPolicyDetail],
	flow.ControlSubmitRequirement: decodeDetail[flow.SubmitRequirementDetail],
	flow.ControlAnswerPending:     decodeDetail[flow.AnswerPendingDetail],
	flow.ControlGiveGrant:         decodeDetail[flow.GiveGrantDetail],
	flow.ControlAddInstruction:    decodeDetail[flow.AddInstructionDetail],
	flow.ControlTellSession:       decodeDetail[flow.TellDetail],
	flow.ControlCancelUnit:        decodeDetail[flow.CancelDetail],
}

func decodeDetail[D flow.ControlDetail](raw json.RawMessage) (flow.ControlDetail, error) {
	var d D
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return nil, err
	}
	return d, nil
}
