package forgetest

import (
	"context"
	"sync"

	"github.com/wangzw/deepflow/internal/external/forge"
)

// Report is one call of Gate.Report.
type Report struct {
	// ForgeURL is the forge the reply came from.
	ForgeURL string
	// Reply is what was reported.
	Reply forge.Reply
}

// Gate is a scripted forge.Gate that records reports. It is safe for
// concurrent use.
type Gate struct {
	mu      sync.Mutex
	admit   error
	states  map[string]forge.GateState
	reports []Report
	admits  []string
}

var _ forge.Gate = (*Gate)(nil)

// NewGate returns a gate that admits everything and reports every forge as
// available.
func NewGate() *Gate {
	return &Gate{states: map[string]forge.GateState{}}
}

// SetAdmit scripts what Admit returns; nil admits.
func (g *Gate) SetAdmit(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.admit = err
}

// SetState scripts what State returns for a forge.
func (g *Gate) SetState(forgeURL string, s forge.GateState) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.states[forgeURL] = s
}

// Admit implements forge.Gate.
func (g *Gate) Admit(_ context.Context, forgeURL string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.admits = append(g.admits, forgeURL)
	return g.admit
}

// Report implements forge.Gate.
func (g *Gate) Report(forgeURL string, r forge.Reply) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.reports = append(g.reports, Report{ForgeURL: forgeURL, Reply: r})
}

// State implements forge.Gate.
func (g *Gate) State(forgeURL string) forge.GateState {
	g.mu.Lock()
	defer g.mu.Unlock()
	if s, ok := g.states[forgeURL]; ok {
		return s
	}
	return forge.GateState{Mode: forge.GateAvailable}
}

// Reports returns every report so far.
func (g *Gate) Reports() []Report {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]Report(nil), g.reports...)
}

// Admits returns the forge URL of every Admit call so far.
func (g *Gate) Admits() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return append([]string(nil), g.admits...)
}
