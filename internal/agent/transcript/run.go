package transcript

import (
	"context"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/money"
)

// TurnEnd says how the last turn of a run's part ended.
type TurnEnd string

// The turn ends.
const (
	// TurnEnded means the last entry is an assistant entry with stop reason
	// end_turn.
	TurnEnded TurnEnd = "ended"
	// TurnInterrupted means the last entry is a user entry recording an
	// interrupt.
	TurnInterrupted TurnEnd = "interrupted"
	// TurnAPIError means the last entry is an assistant entry recording an API
	// error.
	TurnAPIError TurnEnd = "api_error"
	// TurnOpen means the last entry carries no end marker: the turn is still in
	// a tool call, was cut off by a signal, or stopped with a stop reason other
	// than end_turn.
	TurnOpen TurnEnd = "open"
)

var turnEnds = []TurnEnd{TurnEnded, TurnInterrupted, TurnAPIError, TurnOpen}

// Valid reports whether e is one of the constants.
func (e TurnEnd) Valid() bool { return slices.Contains(turnEnds, e) }

// Turn is how the last turn of a run's part ended; any End other than
// TurnOpen means the turn is over. ErrorCode is, for TurnAPIError, the error
// code Claude Code recorded (authentication_failed, rate_limit, server_error
// and others, passed through as written), and empty otherwise.
type Turn struct {
	End       TurnEnd
	ErrorCode string
}

// Message is a message written to a run after its first input: its exact text
// and the uuid the write carried, empty when it carried none.
type Message struct {
	Text string
	UUID string
}

// Reading says whether a written message reached Claude Code.
type Reading string

// The readings.
const (
	// ReadingRead means a user entry, or a removal from the queue absorbed in
	// the middle of a turn, records the message.
	ReadingRead Reading = "read"
	// ReadingQueued means the message was only enqueued.
	ReadingQueued Reading = "queued"
	// ReadingMissing means the record does not show the message.
	ReadingMissing Reading = "missing"
)

var readings = []Reading{ReadingRead, ReadingQueued, ReadingMissing}

// Valid reports whether r is one of the constants.
func (r Reading) Valid() bool { return slices.Contains(readings, r) }

// Run is what a run's part of its session's main record says. Location is
// where the record lies and Status whether the part was read; Reason says why
// for StatusUnreadable. EndValue is the usage of the last cumulative record in
// the part, nil when the part has none; Turn is how the part's last turn
// ended. Unless Status is StatusRead, EndValue is nil and Turn is open.
//
// A cumulative record converts as the stream's result event does: per model,
// inputTokens, outputTokens, cacheReadInputTokens and cacheCreationInputTokens
// become Input, Output, CacheRead and CacheWrite, models sorted by name;
// totalCostUSD becomes Cost through money.FromUSD; NoCost is false.
type Run struct {
	Location Location
	Status   Status
	Reason   string
	EndValue *agent.Usage
	Turn     Turn

	readUUIDs   map[string]bool
	readTexts   map[string]int
	queuedTexts map[string]int
}

const (
	opRemove       = "remove"
	reasonAbsorbed = "absorbed_mid_turn"
	stopEndTurn    = "end_turn"
)

// ReadRun reads the part m selects of the main record of session, started in
// workDir, through src; ctx goes to src unchanged. A missing record is
// StatusNoRecord and a record without the part StatusNoRun. A failure to
// locate or read the record, a line that breaks the record's format, and a
// cumulative record in the part that lacks a figure or holds a negative or
// unrepresentable one are StatusUnreadable. The error is ctx's, or wraps
// agent.ErrInvalidRequest for an invalid argument: workDir not absolute and
// clean, an invalid session, or an empty or repeated text in m.
func ReadRun(ctx context.Context, src port.SessionRecords, workDir string, session ids.SessionID, m Mark) (Run, error) {
	r := Run{
		Turn:        Turn{End: TurnOpen},
		readUUIDs:   map[string]bool{},
		readTexts:   map[string]int{},
		queuedTexts: map[string]int{},
	}
	scan, err := scanRun(ctx, src, workDir, session, m, func(e *entry, pos position) error {
		if pos != inPart {
			return nil
		}
		return r.add(e)
	})
	if err != nil {
		return Run{}, err
	}
	if scan.status != StatusRead {
		return Run{Location: scan.loc, Status: scan.status, Reason: scan.reason, Turn: Turn{End: TurnOpen}}, nil
	}
	r.Location, r.Status = scan.loc, scan.status
	return r, nil
}

func (r *Run) add(e *entry) error {
	switch e.kind {
	case typeCost:
		u, err := e.cost.usage()
		if err != nil {
			return e.malformed("cumulative record: " + err.Error())
		}
		r.EndValue = &u
	case typeQueue:
		switch {
		case e.operation == opEnqueue:
			count(r.queuedTexts, e.content)
		case e.operation == opRemove && e.reason == reasonAbsorbed:
			count(r.readTexts, e.content)
			if e.commandUUID != "" {
				r.readUUIDs[e.commandUUID] = true
			}
		}
	case typeUser:
		if e.hasText {
			count(r.readTexts, e.text)
		}
		if e.uuid != "" {
			r.readUUIDs[e.uuid] = true
		}
	}
	if !e.sidechain && (e.kind == typeUser || e.kind == typeAssistant || e.kind == typeSystem) {
		r.Turn = turnOf(e)
	}
	return nil
}

func count(texts map[string]int, text string) {
	if text != "" {
		texts[text]++
	}
}

func turnOf(e *entry) Turn {
	switch {
	case e.kind == typeAssistant && e.isAPIErrorMessage:
		return Turn{End: TurnAPIError, ErrorCode: e.errorCode}
	case e.kind == typeAssistant && e.stopReason == stopEndTurn:
		return Turn{End: TurnEnded}
	case e.kind == typeUser && e.interruptedByCancel:
		return Turn{End: TurnInterrupted}
	}
	return Turn{End: TurnOpen}
}

// usage converts a cumulative record; the error names the missing or invalid
// field without quoting it.
func (c *costState) usage() (agent.Usage, error) {
	if c.TotalCostUSD == nil {
		return agent.Usage{}, fieldError("field totalCostUSD is missing")
	}
	cost, err := money.FromUSD(*c.TotalCostUSD)
	if err != nil || cost < 0 {
		return agent.Usage{}, fieldError("field totalCostUSD is out of range")
	}
	if c.ModelUsage == nil {
		return agent.Usage{}, fieldError("field modelUsage is missing")
	}
	models := make([]agent.ModelUsage, 0, len(c.ModelUsage))
	for name, mu := range c.ModelUsage {
		if mu.InputTokens == nil || mu.OutputTokens == nil || mu.CacheReadInputTokens == nil || mu.CacheCreationInputTokens == nil {
			return agent.Usage{}, fieldError("a model in field modelUsage lacks a token count")
		}
		t := agent.Tokens{
			Input:      *mu.InputTokens,
			Output:     *mu.OutputTokens,
			CacheRead:  *mu.CacheReadInputTokens,
			CacheWrite: *mu.CacheCreationInputTokens,
		}
		if min(t.Input, t.Output, t.CacheRead, t.CacheWrite) < 0 {
			return agent.Usage{}, fieldError("a model in field modelUsage has a negative token count")
		}
		models = append(models, agent.ModelUsage{Model: name, Tokens: t})
	}
	slices.SortFunc(models, func(a, b agent.ModelUsage) int { return strings.Compare(a.Model, b.Model) })
	return agent.Usage{Models: models, Cost: cost}, nil
}

// Delivery returns one reading per message of msgs, in order. A message is
// read when the part has a user entry, or a removal from the queue absorbed in
// the middle of a turn, carrying the message's uuid or its text; queued when
// the part only enqueued its text; missing otherwise. Repeated texts are
// counted, never paired by queue position: the k-th message with a text is
// read when at least k such entries carry the text, else queued when at least
// k enqueues do. Unless r's Status is StatusRead every message is missing.
func (r Run) Delivery(msgs []Message) []Reading {
	out := make([]Reading, len(msgs))
	seen := map[string]int{}
	for i, m := range msgs {
		seen[m.Text]++
		k := seen[m.Text]
		switch {
		case m.UUID != "" && r.readUUIDs[m.UUID]:
			out[i] = ReadingRead
		case r.readTexts[m.Text] >= k:
			out[i] = ReadingRead
		case r.queuedTexts[m.Text] >= k:
			out[i] = ReadingQueued
		default:
			out[i] = ReadingMissing
		}
	}
	return out
}
