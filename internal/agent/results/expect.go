package results

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
)

const (
	// ExpectFile is the name of the file in the run directory that lists the
	// kinds the run may return.
	ExpectFile = "expect.json"
	// ResultFile is the name of the result file in the run directory.
	ResultFile = "result.json"
	// RunDirEnv is the environment variable that holds the run directory in
	// the sandbox.
	RunDirEnv = "DEEPFLOW_RUN_DIR"
	// MaxResultBytes bounds the size of a result file.
	MaxResultBytes = 1 << 20
	// ExitValid is the exit code of deepflow-check-result for a valid result.
	ExitValid = 0
	// ExitInvalid is its exit code for a result that is not valid, including
	// a missing result file.
	ExitInvalid = 1
	// ExitCannotCheck is its exit code when the check could not be made.
	ExitCannotCheck = 2
)

// Expect is the content of expect.json.
type Expect struct {
	// Kinds are the names of the kinds the run may return: at least one,
	// each non-empty and listed once.
	Kinds []string `json:"kinds"`
}

// ParseExpect parses expect.json: a JSON object whose only member is kinds.
// It does not check that the kinds are registered; Check reports an allowed
// kind it does not know when a result uses it.
func ParseExpect(data []byte) (Expect, error) {
	raw, err := decodeJSON(data)
	if err != nil {
		return Expect{}, fmt.Errorf("%s is not one JSON value: %w", ExpectFile, err)
	}
	obj, ok := raw.(map[string]any)
	if !ok {
		return Expect{}, fmt.Errorf("%s is not a JSON object", ExpectFile)
	}
	for _, name := range slices.Sorted(maps.Keys(obj)) {
		if name != "kinds" {
			return Expect{}, fmt.Errorf("%s has the unknown member %q", ExpectFile, name)
		}
	}
	list, ok := obj["kinds"].([]any)
	if !ok {
		return Expect{}, fmt.Errorf("%s: kinds is missing or not an array", ExpectFile)
	}
	e := Expect{Kinds: make([]string, len(list))}
	for i, v := range list {
		if e.Kinds[i], ok = v.(string); !ok {
			return Expect{}, fmt.Errorf("%s: kinds/%d is not a string", ExpectFile, i)
		}
	}
	return e, e.validate()
}

// Marshal returns the content of expect.json.
func (e Expect) Marshal() ([]byte, error) {
	if err := e.validate(); err != nil {
		return nil, err
	}
	return json.Marshal(e)
}

func (e Expect) validate() error {
	if len(e.Kinds) == 0 {
		return fmt.Errorf("%s: kinds lists no kind", ExpectFile)
	}
	for i, k := range e.Kinds {
		switch {
		case k == "":
			return fmt.Errorf("%s: kinds/%d is empty", ExpectFile, i)
		case slices.Contains(e.Kinds[:i], k):
			return fmt.Errorf("%s: kind %q is listed twice", ExpectFile, k)
		}
	}
	return nil
}
