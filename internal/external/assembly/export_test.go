package assembly

import (
	"context"
	"crypto/x509"

	"github.com/vislake/speed/pkg/core"

	"github.com/wangzw/deepflow/internal/external"
)

// TestSeams are what ModuleForTest replaces: the root of the GitHub API, the
// roots that verify its TLS certificate, and a hook called with the context
// and the result of every token-state record run, from the loop that runs it.
type TestSeams struct {
	GitHubAPI   string
	RootCAs     *x509.CertPool
	AfterRecord func(context.Context, error)
}

// ModuleForTest returns Module(o) with the seams s, loopback addresses
// allowed.
func ModuleForTest(o external.Options, s TestSeams) core.Module {
	return module(o, seams{gitHubAPI: s.GitHubAPI, allowLoopback: true, rootCAs: s.RootCAs, afterRecord: s.AfterRecord})
}

// SupportedForgeURLs returns the URLs of the supported forges in their order.
func SupportedForgeURLs() []string {
	urls := make([]string, len(supportedForges))
	for i, f := range supportedForges {
		urls[i] = f.identity.URL()
	}
	return urls
}
