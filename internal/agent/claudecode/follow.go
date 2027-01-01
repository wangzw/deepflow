package claudecode

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
)

// Pending is a message written to a run and not yet confirmed. Uncertain is
// false when the write returned written and true when its outcome is unknown.
type Pending struct {
	ID        agent.MessageID
	UUID      string
	Purpose   agent.MessagePurpose
	Uncertain bool
}

// Step is what one stdout line did: the messages it confirmed and whether it
// ended a turn.
type Step struct {
	Confirmed []agent.MessageID
	TurnEnded bool
}

// ResultEvent holds the facts of a result event. Usage is its decoded
// modelUsage and total_cost_usd; when they do not decode, Usage is nil and
// UsageProblem says why. EmptyModelUsage means modelUsage is an empty object.
type ResultEvent struct {
	Subtype         string
	IsError         bool
	TerminalReason  string
	APIErrorStatus  int
	Errors          []string
	EmptyModelUsage bool
	Usage           *agent.Usage
	UsageProblem    string
}

// MCPServer is an MCP server as a system init event lists it: its name and
// its connection status, such as connected or failed.
type MCPServer struct {
	Name   string `json:"name"`
	Status string `json:"status"`
}

// Summary is what a Follower has learned from a run's output.
type Summary struct {
	// Inits counts the system init events; Model and MCPServers are those of
	// the last one and FirstMCPServers those of the first, each in the order
	// its event lists them.
	Inits           int
	Model           string
	MCPServers      []MCPServer
	FirstMCPServers []MCPServer
	// Results counts the result events; LastResult is the last one, nil when
	// there is none.
	Results    int
	LastResult *ResultEvent
	// LastTurnInGap means a gap came after the last result event, or a gap
	// came and there is no result event.
	LastTurnInGap bool
	// APIError is the error code of Claude Code's synthetic API error message
	// in the last turn, empty when it had none.
	APIError string
	// ResetAt is the latest reset time among the windows that are neither
	// allowed nor allowed_warning in the last rate_limit_event reporting such
	// a window with a reset time; zero when no event did.
	ResetAt time.Time
	// BackgroundTasks is the number of tasks in the latest
	// background_tasks_changed event.
	BackgroundTasks int
	// Pending lists the unconfirmed messages in write order.
	Pending []Pending

	// turnRunning means a turn started after the last turn end, or a gap
	// came after it, and nothing has shown that turn's end.
	turnRunning bool
}

// Follower follows one run: the messages written to its standard input and
// the lines of its stdout. It performs no I/O and is not safe for concurrent
// use.
type Follower struct {
	s         Summary
	turnEnded bool
}

// NewFollower returns a Follower for a run that has no output yet.
func NewFollower() *Follower { return &Follower{} }

// Wrote registers a message whose write returned written or unknown. A write
// that was not written is not registered.
func (f *Follower) Wrote(p Pending) { f.s.Pending = append(f.s.Pending, p) }

// Line applies one stdout line. An echo of a message Claude Code generated
// itself confirms nothing; any other echo confirms the pending message
// carrying its uuid, else the oldest pending message. A result event ends the
// turn. A line that does not decode returns an error and changes nothing.
func (f *Follower) Line(line []byte) (Step, error) {
	ev, err := decodeEvent(line)
	if err != nil {
		return Step{}, err
	}
	var step Step
	switch ev.Kind {
	case eventInit:
		f.startTurn()
		if f.s.Inits == 0 {
			f.s.FirstMCPServers = ev.MCPServers
		}
		f.s.Inits++
		f.s.Model, f.s.MCPServers = ev.Model, ev.MCPServers
	case eventEcho:
		f.startTurn()
		if ev.Synthetic {
			break
		}
		if id, ok := f.confirmEcho(ev.UUID); ok {
			step.Confirmed = []agent.MessageID{id}
		}
	case eventAssistant:
		f.startTurn()
		if ev.APIErrorMessage && ev.APIError != "" && ev.ParentToolUseID == "" {
			f.s.APIError = ev.APIError
		}
	case eventResult:
		f.s.Results++
		f.s.LastResult = newResultEvent(ev.Result)
		f.s.LastTurnInGap = false
		f.EndTurn()
		step.TurnEnded = true
	case eventBackgroundTasks:
		f.s.BackgroundTasks = ev.BackgroundTasks
	case eventRateLimit:
		if t := exhaustedReset(ev.RateLimit); !t.IsZero() {
			f.s.ResetAt = t
		}
	}
	return step, nil
}

// Gap records a gap in the saved stdout. A turn counts as running until a
// later line or EndTurn shows its end.
func (f *Follower) Gap() {
	f.s.LastTurnInGap = true
	f.s.turnRunning = true
}

// Confirm records a confirmation of id found outside the stream and reports
// whether id was pending.
func (f *Follower) Confirm(id agent.MessageID) bool {
	i := slices.IndexFunc(f.s.Pending, func(p Pending) bool { return p.ID == id })
	if i < 0 {
		return false
	}
	f.s.Pending = slices.Delete(f.s.Pending, i, i+1)
	return true
}

// EndTurn records a turn end found outside the stream. It does not clear
// Summary.LastTurnInGap.
func (f *Follower) EndTurn() {
	f.s.turnRunning = false
	f.turnEnded = true
}

// CanWrite reports whether the run's standard input may be written: false
// while a write with an unknown outcome is unconfirmed.
func (f *Follower) CanWrite() bool { return !slices.ContainsFunc(f.s.Pending, uncertain) }

// ShouldClose reports, from the current state, whether the run's standard
// input should be closed: a first input with an unknown outcome is
// unconfirmed, or no turn is running after a turn end and either a write with
// an unknown outcome is unconfirmed or nothing is pending and no background
// task runs.
func (f *Follower) ShouldClose() bool {
	if slices.ContainsFunc(f.s.Pending, func(p Pending) bool { return p.Uncertain && p.Purpose == agent.PurposeFirstInput }) {
		return true
	}
	if !f.turnEnded || f.s.turnRunning {
		return false
	}
	return slices.ContainsFunc(f.s.Pending, uncertain) || len(f.s.Pending) == 0 && f.s.BackgroundTasks == 0
}

// Summary returns a copy of what the Follower has learned.
func (f *Follower) Summary() Summary {
	s := f.s
	s.MCPServers = slices.Clone(s.MCPServers)
	s.FirstMCPServers = slices.Clone(s.FirstMCPServers)
	s.Pending = slices.Clone(s.Pending)
	if r := s.LastResult; r != nil {
		c := *r
		c.Errors = slices.Clone(r.Errors)
		if r.Usage != nil {
			u := *r.Usage
			u.Models = slices.Clone(u.Models)
			c.Usage = &u
		}
		s.LastResult = &c
	}
	return s
}

const mcpConnected = "connected"

// MCPStartFailure returns an English problem line, naming the status or the
// absence, when the run's first init event does not list deepflow's MCP
// server or lists it with a status other than connected. It returns "" when
// there is no init event yet or the server connected; later init events do
// not count.
func MCPStartFailure(s Summary) string {
	if s.Inits == 0 {
		return ""
	}
	i := slices.IndexFunc(s.FirstMCPServers, func(m MCPServer) bool { return m.Name == agent.MCPServerName })
	if i < 0 {
		return fmt.Sprintf("the run's first init event lists no %q MCP server", agent.MCPServerName)
	}
	if st := s.FirstMCPServers[i].Status; st != mcpConnected {
		return fmt.Sprintf("the run's first init event lists the %q MCP server with status %q, not connected", agent.MCPServerName, st)
	}
	return ""
}

func (f *Follower) startTurn() {
	if !f.s.turnRunning {
		f.s.turnRunning = true
		f.s.APIError = ""
	}
}

func (f *Follower) confirmEcho(uuid string) (agent.MessageID, bool) {
	if len(f.s.Pending) == 0 {
		return "", false
	}
	i := slices.IndexFunc(f.s.Pending, func(p Pending) bool { return uuid != "" && p.UUID == uuid })
	if i < 0 {
		i = 0
	}
	id := f.s.Pending[i].ID
	f.s.Pending = slices.Delete(f.s.Pending, i, i+1)
	return id, true
}

func uncertain(p Pending) bool { return p.Uncertain }

func newResultEvent(r resultFacts) *ResultEvent {
	e := &ResultEvent{
		Subtype:        r.Subtype,
		IsError:        r.IsError,
		TerminalReason: r.TerminalReason,
		APIErrorStatus: r.APIErrorStatus,
		Errors:         r.Errors,
	}
	var models map[string]json.RawMessage
	e.EmptyModelUsage = json.Unmarshal(r.ModelUsage, &models) == nil && models != nil && len(models) == 0
	u, err := ParseModelUsage(r.ModelUsage, r.CostUSD)
	if err != nil {
		e.UsageProblem = err.Error()
	} else {
		e.Usage = &u
	}
	return e
}

func exhaustedReset(r rateLimitFacts) time.Time {
	var t time.Time
	for _, w := range r.Windows {
		if w.Status != "allowed" && w.Status != "allowed_warning" && w.ResetAt.After(t) {
			t = w.ResetAt
		}
	}
	return t
}
