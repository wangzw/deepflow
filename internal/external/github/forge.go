// Package github is the GitHub implementation of forge.Forge, composed of
// identity, rest, reads and writes, with check data judged by conclude.
package github

import (
	"crypto/x509"
	"regexp"
	"slices"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external/forge"
	"github.com/wangzw/deepflow/internal/external/github/identity"
	"github.com/wangzw/deepflow/internal/external/github/reads"
	"github.com/wangzw/deepflow/internal/external/github/rest"
	"github.com/wangzw/deepflow/internal/external/github/writes"
)

var (
	_ forge.Forge      = (*Forge)(nil)
	_ reads.Transport  = (*rest.Client)(nil)
	_ writes.Transport = (*rest.Client)(nil)
)

// Options configures New.
type Options struct {
	// Tokens gives the token of every request.
	Tokens forge.TokenSource
	// Gate admits every request and learns of every reply.
	Gate forge.Gate
	// Clock bounds requests, dates rate limits and paces verification.
	Clock clock.Clock
	// APIBase is the root of the REST API; empty means rest.DefaultAPIBase.
	APIBase string
	// AllowLoopback and RootCAs are passed to the transport; both are zero
	// in production.
	AllowLoopback bool
	RootCAs       *x509.CertPool
}

// Forge is GitHub as a forge.Forge. It is safe for concurrent use.
type Forge struct {
	identity.GitHub
	*reads.Reader
	*writes.Writer

	// whole are the token patterns anchored to the whole text.
	whole []*regexp.Regexp
}

// New returns the GitHub forge for o, or an error wrapping
// external.ErrInvalid that names the field o gets wrong.
func New(o Options) (*Forge, error) {
	base := o.APIBase
	if base == "" {
		base = rest.DefaultAPIBase
	}
	client, err := rest.New(rest.Options{
		ForgeURL: identity.GitHub{}.URL(), APIBase: base, Tokens: o.Tokens, Gate: o.Gate, Clock: o.Clock,
		AllowLoopback: o.AllowLoopback, RootCAs: o.RootCAs,
	})
	if err != nil {
		return nil, err
	}
	reader := reads.New(client, judge)
	f := &Forge{Reader: reader, Writer: writes.New(client, reader, o.Clock)}
	for _, p := range rest.TokenPatterns() {
		f.whole = append(f.whole, regexp.MustCompile(`^(?:`+p.String()+`)$`))
	}
	return f, nil
}

// ValidToken reports whether the whole of s matches one of GitHub's token
// patterns.
func (f *Forge) ValidToken(s string) bool {
	return slices.ContainsFunc(f.whole, func(p *regexp.Regexp) bool { return p.MatchString(s) })
}

// TokenPatterns returns newly compiled patterns for GitHub's token formats.
func (*Forge) TokenPatterns() []*regexp.Regexp {
	return rest.TokenPatterns()
}
