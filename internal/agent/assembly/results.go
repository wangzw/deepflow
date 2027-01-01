package assembly

import (
	"bytes"
	"errors"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/agent/results"
)

type resultCheck struct{}

var _ port.ResultCheck = resultCheck{}

func (resultCheck) Validate(allowed []string, data []byte) (agent.Result, []string, error) {
	checked, err := results.Check(allowed, data)
	if invalid, ok := errors.AsType[*results.InvalidError](err); ok {
		return agent.Result{}, invalid.Reasons(), nil
	}
	if err != nil {
		return agent.Result{}, nil, err
	}
	replies := make([]agent.Reply, len(checked.Replies))
	for i, r := range checked.Replies {
		replies[i] = agent.Reply{To: r.To, Text: r.Text}
	}
	return agent.Result{Kind: checked.Kind, Replies: replies, Raw: bytes.Clone(data)}, nil, nil
}

func (resultCheck) Expect(allowed []string) ([]byte, error) {
	return results.Expect{Kinds: allowed}.Marshal()
}
