package projects

import (
	"encoding/json"
	"time"
)

// SetObservationPayload is the payload of a set-observation action: the
// interval at which external observes the project's platform.
type SetObservationPayload struct {
	Interval time.Duration `json:"interval"`
}

// SetTrainParamsPayload is the payload of a set-train-params action:
// Parameters is a parameters object of the set-policy control that holds only
// its train member, as flow.DecodePolicyParameters reads it.
type SetTrainParamsPayload struct {
	Parameters json.RawMessage `json:"parameters"`
}
