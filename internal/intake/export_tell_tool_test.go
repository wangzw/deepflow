package intake

// Exports of the tell tool for the external test package.
type (
	TellDeps       = tellDeps
	TellTool       = tool
	TellFinishCall = finishCall
)

var TellTools = tellTools

// TellGuard is fakeGuard for the external test package.
type TellGuard struct {
	fakeGuard
}

// Admit makes the guard admit c; Refuse makes it refuse every call with err.
func (g *TellGuard) Admit(c Caller) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.caller, g.err = c, nil
}

func (g *TellGuard) Refuse(err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.err = err
}

// Finishes returns the finished calls recorded so far.
func (g *TellGuard) Finishes() []TellFinishCall { return g.finishCalls() }
