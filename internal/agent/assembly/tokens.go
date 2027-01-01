package assembly

import (
	"github.com/wangzw/deepflow/internal/agent/runner"
	"github.com/wangzw/deepflow/internal/agent/runtoken"
)

// tokens is runner.Tokens over runtoken.
type tokens struct{}

var _ runner.Tokens = tokens{}

func (tokens) Issue() (value, digest string, err error) {
	t, err := runtoken.Issue()
	if err != nil {
		return "", "", err
	}
	value = t.Reveal()
	return value, runtoken.Digest(value), nil
}
