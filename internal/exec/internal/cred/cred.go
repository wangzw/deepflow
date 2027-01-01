// Package cred implements exec's Credentials: the list of variables modules
// set in commands, the check of credential names, and the sync of the
// credential directory into speed's credential module.
package cred

import (
	"sync"

	"github.com/vislake/speed/pkg/credential"

	"github.com/wangzw/deepflow/internal/exec"
)

// Service implements exec.Credentials.
type Service struct {
	opts       exec.Options
	creds      credential.Credentials
	uses       credential.Uses
	skipPrefix string
	locks      nameLocks

	mu       sync.RWMutex
	declared map[string]declaration
}

var _ exec.Credentials = (*Service)(nil)

// Option adjusts a Service.
type Option func(*Service)

// WithSkipPrefix makes the sync and the check leave alone the names that start
// with prefix: their credentials are registered by another module and have no
// file in the credential directory. An empty prefix skips nothing.
func WithSkipPrefix(prefix string) Option {
	return func(s *Service) { s.skipPrefix = prefix }
}

// New returns a Service that reads the credential directory named in o and
// keeps creds and uses in line with it.
func New(o exec.Options, creds credential.Credentials, uses credential.Uses, opts ...Option) *Service {
	s := &Service{
		opts:     o,
		creds:    creds,
		uses:     uses,
		declared: make(map[string]declaration),
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}
