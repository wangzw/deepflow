package assembly

import (
	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/github"
	"github.com/wangzw/deepflow/internal/external/github/identity"
)

// supportedForge is a forge the service supports: its identity, known before
// any database opens, and how New builds it.
type supportedForge struct {
	identity interface {
		URL() string
		CLI() external.ForgeCLI
	}
	build func(forgeDeps) (forge.Forge, error)
}

// forgeDeps are what New builds a forge on.
type forgeDeps struct {
	tokens forge.TokenSource
	gate   forge.Gate
	clock  clock.Clock
	seams  seams
}

// supportedForges are the supported forges in the order Materials.Forges
// gives them.
var supportedForges = []supportedForge{
	{identity: identity.GitHub{}, build: buildGitHub},
}

// ForgeCLINames returns the names of the supported forges' command-line
// tools, in the order of the supported forges. It needs no database.
func ForgeCLINames() []string {
	names := make([]string, len(supportedForges))
	for i, f := range supportedForges {
		names[i] = f.identity.CLI().Name
	}
	return names
}

func buildGitHub(d forgeDeps) (forge.Forge, error) {
	f, err := github.New(github.Options{
		Tokens: d.tokens, Gate: d.gate, Clock: d.clock,
		APIBase: d.seams.gitHubAPI, AllowLoopback: d.seams.allowLoopback, RootCAs: d.seams.rootCAs,
	})
	if err != nil {
		return nil, err
	}
	return f, nil
}
