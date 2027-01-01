package port

import "github.com/wangzw/deepflow/internal/agent"

// ResultCheck validates a session's result. It runs the same code as the
// sandbox's check command.
type ResultCheck interface {
	// Validate checks data against the allowed result kinds. Non-empty
	// problems mean the result is invalid; the error is reserved for defects.
	Validate(allowed []string, data []byte) (agent.Result, []string, error)

	// Expect returns the content of expect.json for the allowed kinds.
	Expect(allowed []string) ([]byte, error)
}
