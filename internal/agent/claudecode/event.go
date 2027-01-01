package claudecode

import (
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"
)

type eventKind int

const (
	eventOther eventKind = iota
	eventInit
	eventBackgroundTasks
	eventTaskStarted
	eventTaskNotification
	eventEcho
	eventAssistant
	eventResult
	eventRateLimit
	eventControlResponse
	eventStream
)

// event holds the facts of one stdout line that the package reads. Only the
// members of the line's kind are set.
type event struct {
	Kind eventKind
	// ParentToolUseID is non-empty on assistant and stream events of a subagent.
	ParentToolUseID string

	Model           string
	MCPServers      []MCPServer
	BackgroundTasks int
	TaskID          string
	Backgrounded    bool
	UUID            string
	// Synthetic marks an echo of a message Claude Code generated itself:
	// isSynthetic is true or origin.kind is peer.
	Synthetic bool

	// APIError is the error code an assistant event carries; Claude Code's
	// synthetic API error message also has APIErrorMessage.
	APIError        string
	APIErrorMessage bool
	ToolUses        []toolUse

	Result    resultFacts
	RateLimit rateLimitFacts
	Control   controlFacts
	Stream    streamFacts
}

type toolUse struct {
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

type resultFacts struct {
	Subtype        string          `json:"subtype"`
	IsError        bool            `json:"is_error"`
	TerminalReason string          `json:"terminal_reason"`
	APIErrorStatus int             `json:"api_error_status"`
	Errors         []string        `json:"errors"`
	ModelUsage     json.RawMessage `json:"modelUsage"`
	CostUSD        *float64        `json:"total_cost_usd"`
}

// rateLimitFacts is a rate_limit_event's overall status and its windows,
// sorted by name. A zero reset time means none was given.
type rateLimitFacts struct {
	Status  string
	Type    string
	ResetAt time.Time
	Windows []rateLimitWindow
}

type rateLimitWindow struct {
	Name    string
	Status  string
	ResetAt time.Time
}

type controlFacts struct {
	Subtype   string `json:"subtype"`
	RequestID string `json:"request_id"`
}

// streamFacts is the API streaming event of a stream_event line. BlockType
// and the tool members come from content_block_start, DeltaType and Text from
// content_block_delta.
type streamFacts struct {
	Event     string
	Index     int
	BlockType string
	ToolID    string
	ToolName  string
	DeltaType string
	Text      string
}

const originPeer = "peer"

var errNoType = errors.New("not a JSON object with a string type")

// decodeEvent decodes one stdout line. Unknown types and members are ignored;
// a line that is not a JSON object with a string type, or a member the package
// reads that has another JSON type, is an error.
func decodeEvent(line []byte) (event, error) {
	var head struct {
		Type *string `json:"type"`
	}
	if err := json.Unmarshal(line, &head); err != nil {
		return event{}, fmt.Errorf("claudecode: output line: %w: %w", errNoType, err)
	}
	if head.Type == nil {
		return event{}, fmt.Errorf("claudecode: output line: %w", errNoType)
	}
	var ev event
	var err error
	switch *head.Type {
	case "system":
		err = ev.decodeSystem(line)
	case "user":
		err = ev.decodeUser(line)
	case "assistant":
		err = ev.decodeAssistant(line)
	case "result":
		ev.Kind = eventResult
		err = json.Unmarshal(line, &ev.Result)
	case "rate_limit_event":
		err = ev.decodeRateLimit(line)
	case "control_response":
		var w struct {
			Response controlFacts `json:"response"`
		}
		err = json.Unmarshal(line, &w)
		ev.Kind, ev.Control = eventControlResponse, w.Response
	case "stream_event":
		err = ev.decodeStream(line)
	}
	if err != nil {
		return event{}, fmt.Errorf("claudecode: output line of type %q: %w", *head.Type, err)
	}
	return ev, nil
}

func (ev *event) decodeSystem(line []byte) error {
	var sub struct {
		Subtype string `json:"subtype"`
	}
	if err := json.Unmarshal(line, &sub); err != nil {
		return err
	}
	switch sub.Subtype {
	case "init":
		ev.Kind = eventInit
	case "background_tasks_changed":
		ev.Kind = eventBackgroundTasks
	case "task_started":
		ev.Kind = eventTaskStarted
	case "task_notification":
		ev.Kind = eventTaskNotification
	default:
		return nil
	}
	var w struct {
		Model          string            `json:"model"`
		MCPServers     []MCPServer       `json:"mcp_servers"`
		Tasks          []json.RawMessage `json:"tasks"`
		TaskID         string            `json:"task_id"`
		IsBackgrounded bool              `json:"is_backgrounded"`
	}
	if err := json.Unmarshal(line, &w); err != nil {
		return err
	}
	switch ev.Kind {
	case eventInit:
		ev.Model, ev.MCPServers = w.Model, w.MCPServers
	case eventBackgroundTasks:
		ev.BackgroundTasks = len(w.Tasks)
	default:
		ev.TaskID, ev.Backgrounded = w.TaskID, w.IsBackgrounded
	}
	return nil
}

func (ev *event) decodeUser(line []byte) error {
	var w struct {
		IsReplay bool   `json:"isReplay"`
		UUID     string `json:"uuid"`
	}
	if err := json.Unmarshal(line, &w); err != nil {
		return err
	}
	if !w.IsReplay {
		return nil
	}
	var e struct {
		IsSynthetic bool `json:"isSynthetic"`
		Origin      struct {
			Kind string `json:"kind"`
		} `json:"origin"`
	}
	if err := json.Unmarshal(line, &e); err != nil {
		return err
	}
	ev.Kind, ev.UUID = eventEcho, w.UUID
	ev.Synthetic = e.IsSynthetic || e.Origin.Kind == originPeer
	return nil
}

func (ev *event) decodeAssistant(line []byte) error {
	var w struct {
		ParentToolUseID   string `json:"parent_tool_use_id"`
		Error             string `json:"error"`
		IsAPIErrorMessage bool   `json:"is_api_error_message"`
		Message           struct {
			Content []struct {
				Type string `json:"type"`
				toolUse
			} `json:"content"`
		} `json:"message"`
	}
	if err := json.Unmarshal(line, &w); err != nil {
		return err
	}
	ev.Kind, ev.ParentToolUseID = eventAssistant, w.ParentToolUseID
	ev.APIError, ev.APIErrorMessage = w.Error, w.IsAPIErrorMessage
	for _, b := range w.Message.Content {
		if b.Type == "tool_use" {
			ev.ToolUses = append(ev.ToolUses, b.toolUse)
		}
	}
	return nil
}

func (ev *event) decodeRateLimit(line []byte) error {
	type window struct {
		Status   string `json:"status"`
		ResetsAt int64  `json:"resetsAt"`
	}
	var w struct {
		Info struct {
			window
			RateLimitType  string            `json:"rateLimitType"`
			UnifiedWindows map[string]window `json:"unifiedWindows"`
		} `json:"rate_limit_info"`
	}
	if err := json.Unmarshal(line, &w); err != nil {
		return err
	}
	ev.Kind = eventRateLimit
	ev.RateLimit = rateLimitFacts{
		Status:  w.Info.Status,
		Type:    w.Info.RateLimitType,
		ResetAt: unixTime(w.Info.ResetsAt),
	}
	for _, name := range slices.Sorted(maps.Keys(w.Info.UnifiedWindows)) {
		win := w.Info.UnifiedWindows[name]
		ev.RateLimit.Windows = append(ev.RateLimit.Windows, rateLimitWindow{name, win.Status, unixTime(win.ResetsAt)})
	}
	return nil
}

func (ev *event) decodeStream(line []byte) error {
	var w struct {
		ParentToolUseID string `json:"parent_tool_use_id"`
		Event           struct {
			Type         string `json:"type"`
			Index        int    `json:"index"`
			ContentBlock struct {
				Type string `json:"type"`
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"content_block"`
			Delta struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"delta"`
		} `json:"event"`
	}
	if err := json.Unmarshal(line, &w); err != nil {
		return err
	}
	e := w.Event
	ev.Kind, ev.ParentToolUseID = eventStream, w.ParentToolUseID
	ev.Stream = streamFacts{
		Event:     e.Type,
		Index:     e.Index,
		BlockType: e.ContentBlock.Type,
		DeltaType: e.Delta.Type,
		Text:      e.Delta.Text,
	}
	if e.ContentBlock.Type == "tool_use" {
		ev.Stream.ToolID, ev.Stream.ToolName = e.ContentBlock.ID, e.ContentBlock.Name
	}
	return nil
}

func unixTime(s int64) time.Time {
	if s == 0 {
		return time.Time{}
	}
	return time.Unix(s, 0).UTC()
}
