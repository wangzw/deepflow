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

// FetchPayload is the payload of a fetch-target-branch or update-remote-refs
// action: the commits the fetch looks for on every fetched target.
type FetchPayload struct {
	Tips []string `json:"tips,omitempty"`
}

// FetchData is the data of the outcome of a fetch: the result of the
// flow-fetch step.
type FetchData struct {
	Targets []FetchedTarget `json:"targets"`
}

// FetchedTarget is one target of the result of flow-fetch: whether the remote
// has the branch, where its remote-tracking ref was and is, and which of the
// requested tips it contains.
type FetchedTarget struct {
	Target   string   `json:"target"`
	Exists   bool     `json:"exists"`
	Commit   string   `json:"commit"`
	Previous string   `json:"previous"`
	Changed  bool     `json:"changed"`
	Contains []string `json:"contains"`
}

// SuspendData is the data of the outcome of suspend-project-sandbox: NotIdle
// says the suspend was refused because a script step runs in the sandbox.
type SuspendData struct {
	NotIdle bool `json:"not_idle"`
}

// RebuildData is the data of the outcome of rebuild-project-sandbox: Rebuilt
// says the sandbox was destroyed and built again, not just resumed.
type RebuildData struct {
	Rebuilt bool `json:"rebuilt"`
}

// SetTrainParamsData is the data of a done set-train-params: ProjectUnknown
// says train refused the parameters because the project is not registered
// with it.
type SetTrainParamsData struct {
	ProjectUnknown bool `json:"project_unknown"`
}
