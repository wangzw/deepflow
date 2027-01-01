package cred

import (
	"encoding/json"
	"fmt"

	"github.com/wangzw/deepflow/internal/exec/cliwrap"
)

// wrapperConfig builds the CLI wrapper's configuration from the delivered
// platforms, which are in address order: per CLI name one token for each
// platform that has a wrapper entry. A platform whose CLI and token variable
// repeat an earlier entry is left out, since the wrapper would set the
// variable twice; it is returned for the log.
func wrapperConfig(platforms []keptPlatform) (cliwrap.Config, []leftOutPlatform) {
	cfg := cliwrap.Config{Tools: map[string][]cliwrap.Token{}}
	var leftOut []leftOutPlatform
	for _, p := range platforms {
		if p.cli == "" {
			continue
		}
		dup := false
		for _, t := range cfg.Tools[p.cli] {
			dup = dup || t.Variable == p.tokenEnv
		}
		if dup {
			leftOut = append(leftOut, leftOutPlatform{address: p.address, wrapperOnly: true, reason: fmt.Sprintf(
				"no wrapper entry: another platform already gives the CLI %q the variable %q", p.cli, p.tokenEnv)})
			continue
		}
		cfg.Tools[p.cli] = append(cfg.Tools[p.cli], cliwrap.Token{Variable: p.tokenEnv, Helper: p.helper})
	}
	return cfg, leftOut
}

// wrapperConfigText returns the template text of the wrapper's configuration
// file, which renders as the JSON encoding of cfg.
func wrapperConfigText(cfg cliwrap.Config) (string, error) {
	raw, err := json.Marshal(cfg)
	if err != nil {
		return "", fmt.Errorf("encode the CLI wrapper configuration: %w", err)
	}
	return literal(string(raw)), nil
}
