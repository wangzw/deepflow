package forgetest

import (
	"context"
	"sync"

	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/external/forge"
)

type scripted struct {
	token string
	err   error
}

// TokenSource is a scripted forge.TokenSource. A forge without a scripted
// answer fails as external.TokenUnobtainable. It is safe for concurrent use.
type TokenSource struct {
	mu       sync.Mutex
	answers  map[string]scripted
	tokens   int
	refreshs int
}

var _ forge.TokenSource = (*TokenSource)(nil)

// NewTokenSource returns a token source with no scripted answers.
func NewTokenSource() *TokenSource {
	return &TokenSource{answers: map[string]scripted{}}
}

// SetToken scripts what Token and Refresh return for a forge: err when it is
// not nil, else the token.
func (s *TokenSource) SetToken(forgeURL, token string, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.answers[forgeURL] = scripted{token: token, err: err}
}

// Token implements forge.TokenSource.
func (s *TokenSource) Token(_ context.Context, forgeURL string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tokens++
	return s.answer(forgeURL)
}

// Refresh implements forge.TokenSource.
func (s *TokenSource) Refresh(_ context.Context, forgeURL string) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.refreshs++
	return s.answer(forgeURL)
}

func (s *TokenSource) answer(forgeURL string) (string, error) {
	a, ok := s.answers[forgeURL]
	if !ok {
		return "", &external.TokenError{Failure: external.TokenUnobtainable, Text: "no token scripted for " + forgeURL}
	}
	return a.token, a.err
}

// TokenCalls returns how many times Token was called.
func (s *TokenSource) TokenCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tokens
}

// RefreshCalls returns how many times Refresh was called.
func (s *TokenSource) RefreshCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.refreshs
}
