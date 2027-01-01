package transcript

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// Status says whether a run's part of a session record could be read.
type Status string

// The statuses.
const (
	// StatusRead means the run's part was read.
	StatusRead Status = "read"
	// StatusNoRecord means the host has no main record of the session.
	StatusNoRecord Status = "no_record"
	// StatusNoRun means the record has no entry of the run's first input.
	StatusNoRun Status = "no_run"
	// StatusUnreadable means a record could not be read; a reason says why.
	StatusUnreadable Status = "unreadable"
)

var statuses = []Status{StatusRead, StatusNoRecord, StatusNoRun, StatusUnreadable}

// Valid reports whether s is one of the constants.
func (s Status) Valid() bool { return slices.Contains(statuses, s) }

// Mark selects one run's part of its session's main record. FirstInput is the
// exact text of the run's first input as written to Claude Code's standard
// input (message.content); Later holds the exact first-input texts of the
// session's runs registered after it, none for the latest run. The part runs
// from the first entry recording FirstInput up to, not including, the first
// later entry recording a text of Later. An entry records a text when it is an
// enqueue with that content or a user entry with that string content.
type Mark struct {
	FirstInput string
	Later      []string
}

func (m Mark) check() error {
	if m.FirstInput == "" {
		return fmt.Errorf("%w: mark: empty first input", agent.ErrInvalidRequest)
	}
	for i, t := range m.Later {
		if t == "" {
			return fmt.Errorf("%w: mark: later input %d is empty", agent.ErrInvalidRequest, i)
		}
		if t == m.FirstInput {
			return fmt.Errorf("%w: mark: later input %d equals the first input", agent.ErrInvalidRequest, i)
		}
	}
	return nil
}

// The entry types decoded; a line of another type is only checked to be a
// JSON object.
const (
	typeQueue     = "queue-operation"
	typeUser      = "user"
	typeAssistant = "assistant"
	typeSystem    = "system"
	typeCost      = "cost-state"
)

const opEnqueue = "enqueue"

// maxLine is the longest record line read, without its newline.
const maxLine = 64 << 20

// entry is one decoded line of a record; line counts from 1. Fields the line's
// type does not have stay zero, and so do timestamp and the strings of an
// absent field.
type entry struct {
	line      int
	kind      string
	timestamp time.Time
	uuid      string
	sidechain bool
	agentID   string

	// queue-operation; content is empty unless the line's content is a string.
	operation   string
	content     string
	reason      string
	commandUUID string

	// user; hasText is set when message.content is a string, held in text.
	text                string
	hasText             bool
	toolResults         []toolResult
	interruptedByCancel bool
	toolDenialKind      string

	// assistant; errorCode is the line's error field.
	toolUses          []toolUse
	stopReason        string
	isAPIErrorMessage bool
	errorCode         string

	cost *costState
}

// toolResult is a tool_result block of a user entry; text is its string
// content or the texts of its text blocks joined by newlines.
type toolResult struct {
	toolUseID string
	isError   bool
	text      string
}

// toolUse is a tool_use block of an assistant entry; command is input.command
// when that is a string.
type toolUse struct {
	id      string
	name    string
	command string
}

// costState is a cost-state entry; a nil field was absent from the line.
type costState struct {
	TotalCostUSD *float64              `json:"totalCostUSD"`
	ModelUsage   map[string]modelUsage `json:"modelUsage"`
}

// modelUsage is one model's counts in a cost-state entry.
type modelUsage struct {
	InputTokens              *int64 `json:"inputTokens"`
	OutputTokens             *int64 `json:"outputTokens"`
	CacheReadInputTokens     *int64 `json:"cacheReadInputTokens"`
	CacheCreationInputTokens *int64 `json:"cacheCreationInputTokens"`
}

// unreadableError is a record that could not be read: the source failed, a
// line breaks the format, or a reader of the entries found one malformed. Its
// text names the record, the line when there is one, and the problem, never a
// line's content.
type unreadableError struct {
	rel     string
	line    int
	problem string
	err     error
}

func (e *unreadableError) Error() string {
	if e.line == 0 {
		return e.rel + ": " + e.problem
	}
	return fmt.Sprintf("%s: line %d: %s", e.rel, e.line, e.problem)
}

func (e *unreadableError) Unwrap() error { return e.err }

// malformed returns the error that makes e's record unreadable; readRecord
// fills in the record when the error comes back from its callback.
func (e *entry) malformed(problem string) error {
	return &unreadableError{line: e.line, problem: problem}
}

// readRecord reads the whole record at rel and calls fn with each decoded
// entry in order. It returns ctx's error once ctx is done, an
// *unreadableError when the source fails or a line breaks the format, and
// otherwise fn's first error.
func readRecord(ctx context.Context, src port.SessionRecords, rel string, fn func(*entry) error) error {
	rc, err := src.ReadSessionRecord(ctx, rel)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return &unreadableError{rel: rel, problem: err.Error(), err: err}
	}
	defer func() { _ = rc.Close() }()
	err = scanLines(ctx, rc, maxLine, fn)
	var ue *unreadableError
	if errors.As(err, &ue) && ue.rel == "" {
		ue.rel = rel
	}
	return err
}

// scanLines is readRecord over r with a line limit. A last line without a
// newline that does not decode is ignored: the writer may be in the middle of
// it.
func scanLines(ctx context.Context, r io.Reader, limit int, fn func(*entry) error) error {
	br := bufio.NewReader(r)
	var buf []byte
	for n := 1; ; n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		line, rerr := readLine(br, limit, buf[:0])
		buf = line
		switch {
		case errors.Is(rerr, errLineTooLong):
			return &unreadableError{line: n, problem: fmt.Sprintf("longer than %d bytes", limit)}
		case rerr != nil && !errors.Is(rerr, io.EOF):
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return &unreadableError{line: n, problem: rerr.Error(), err: rerr}
		}
		last := rerr != nil
		if last && len(line) == 0 {
			return nil
		}
		e, derr := decode(line, n)
		switch {
		case derr != nil && last:
			return nil
		case derr != nil:
			return derr
		case e != nil:
			if ferr := fn(e); ferr != nil {
				return ferr
			}
		}
		if last {
			return nil
		}
	}
}

var errLineTooLong = errors.New("line too long")

// readLine appends the next line to buf and returns it without its newline.
// It returns io.EOF, with what it read, when the input ends before a newline,
// and errLineTooLong as soon as the line exceeds limit.
func readLine(br *bufio.Reader, limit int, buf []byte) ([]byte, error) {
	for {
		chunk, err := br.ReadSlice('\n')
		buf = append(buf, chunk...)
		size := len(buf)
		if err == nil {
			size--
		}
		if size > limit {
			return buf, errLineTooLong
		}
		switch {
		case err == nil:
			return buf[:size], nil
		case !errors.Is(err, bufio.ErrBufferFull):
			return buf, err
		}
	}
}

// decode decodes line n; it returns a nil entry for a type that is not
// decoded.
func decode(line []byte, n int) (*entry, error) {
	if trimmed := bytes.TrimLeft(line, " \t\r"); len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, &unreadableError{line: n, problem: "not a JSON object"}
	}
	var head struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(line, &head); err != nil {
		return nil, &unreadableError{line: n, problem: describe(err)}
	}
	e := &entry{line: n, kind: head.Type}
	var err error
	switch head.Type {
	case typeQueue:
		err = e.decodeQueue(line)
	case typeUser:
		err = e.decodeUser(line)
	case typeAssistant:
		err = e.decodeAssistant(line)
	case typeSystem:
		var c lineCommon
		if err = json.Unmarshal(line, &c); err == nil {
			err = e.setCommon(c)
		}
	case typeCost:
		e.cost = &costState{}
		err = json.Unmarshal(line, e.cost)
	default:
		return nil, nil
	}
	if err != nil {
		return nil, &unreadableError{line: n, problem: describe(err)}
	}
	return e, nil
}

type lineCommon struct {
	Timestamp   string `json:"timestamp"`
	UUID        string `json:"uuid"`
	IsSidechain bool   `json:"isSidechain"`
	AgentID     string `json:"agentId"`
}

type lineQueue struct {
	lineCommon
	Operation   string          `json:"operation"`
	Content     json.RawMessage `json:"content"`
	Reason      string          `json:"reason"`
	CommandUUID string          `json:"commandUuid"`
}

type lineUser struct {
	lineCommon
	Message struct {
		Content json.RawMessage `json:"content"`
	} `json:"message"`
	InterruptedByCancel bool   `json:"interruptedByCancel"`
	ToolDenialKind      string `json:"toolDenialKind"`
}

type userBlock struct {
	Type      string          `json:"type"`
	ToolUseID string          `json:"tool_use_id"`
	IsError   bool            `json:"is_error"`
	Content   json.RawMessage `json:"content"`
}

type textBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

type lineAssistant struct {
	lineCommon
	Message struct {
		Content    json.RawMessage `json:"content"`
		StopReason string          `json:"stop_reason"`
	} `json:"message"`
	IsAPIErrorMessage bool   `json:"isApiErrorMessage"`
	Error             string `json:"error"`
}

type assistantBlock struct {
	Type  string          `json:"type"`
	ID    string          `json:"id"`
	Name  string          `json:"name"`
	Input json.RawMessage `json:"input"`
}

func (e *entry) setCommon(c lineCommon) error {
	if c.Timestamp != "" {
		t, err := time.Parse(time.RFC3339Nano, c.Timestamp)
		if err != nil {
			return fieldError("field timestamp is not an RFC 3339 time")
		}
		e.timestamp = t
	}
	e.uuid, e.sidechain, e.agentID = c.UUID, c.IsSidechain, c.AgentID
	return nil
}

func (e *entry) decodeQueue(line []byte) error {
	var q lineQueue
	if err := json.Unmarshal(line, &q); err != nil {
		return err
	}
	e.operation, e.reason, e.commandUUID = q.Operation, q.Reason, q.CommandUUID
	e.content, _ = jsonString(q.Content)
	return e.setCommon(q.lineCommon)
}

func (e *entry) decodeUser(line []byte) error {
	var u lineUser
	if err := json.Unmarshal(line, &u); err != nil {
		return err
	}
	e.interruptedByCancel, e.toolDenialKind = u.InterruptedByCancel, u.ToolDenialKind
	e.text, e.hasText = jsonString(u.Message.Content)
	var blocks []userBlock
	if err := unmarshalArray(u.Message.Content, &blocks); err != nil {
		return within("message.content", err)
	}
	for _, b := range blocks {
		if b.Type != "tool_result" {
			continue
		}
		text, err := resultText(b.Content)
		if err != nil {
			return within("message.content.content", err)
		}
		e.toolResults = append(e.toolResults, toolResult{toolUseID: b.ToolUseID, isError: b.IsError, text: text})
	}
	return e.setCommon(u.lineCommon)
}

func (e *entry) decodeAssistant(line []byte) error {
	var a lineAssistant
	if err := json.Unmarshal(line, &a); err != nil {
		return err
	}
	e.stopReason, e.isAPIErrorMessage, e.errorCode = a.Message.StopReason, a.IsAPIErrorMessage, a.Error
	var blocks []assistantBlock
	if err := unmarshalArray(a.Message.Content, &blocks); err != nil {
		return within("message.content", err)
	}
	for _, b := range blocks {
		if b.Type != "tool_use" {
			continue
		}
		var input struct {
			Command json.RawMessage `json:"command"`
		}
		if len(b.Input) > 0 && b.Input[0] == '{' {
			if err := json.Unmarshal(b.Input, &input); err != nil {
				return within("message.content.input", err)
			}
		}
		command, _ := jsonString(input.Command)
		e.toolUses = append(e.toolUses, toolUse{id: b.ID, name: b.Name, command: command})
	}
	return e.setCommon(a.lineCommon)
}

func resultText(raw json.RawMessage) (string, error) {
	if s, ok := jsonString(raw); ok {
		return s, nil
	}
	var blocks []textBlock
	if err := unmarshalArray(raw, &blocks); err != nil {
		return "", err
	}
	var texts []string
	for _, b := range blocks {
		if b.Type == "text" {
			texts = append(texts, b.Text)
		}
	}
	return strings.Join(texts, "\n"), nil
}

// jsonString returns raw's value when raw is a JSON string.
func jsonString(raw json.RawMessage) (string, bool) {
	var s string
	if len(raw) == 0 || raw[0] != '"' || json.Unmarshal(raw, &s) != nil {
		return "", false
	}
	return s, true
}

// unmarshalArray decodes raw into v when raw is a JSON array and leaves v
// alone otherwise.
func unmarshalArray(raw json.RawMessage, v any) error {
	if len(raw) == 0 || raw[0] != '[' {
		return nil
	}
	return json.Unmarshal(raw, v)
}

type fieldError string

func (e fieldError) Error() string { return string(e) }

// within names a type error of a value decoded on its own after the field
// that held it.
func within(field string, err error) error {
	var te *json.UnmarshalTypeError
	if !errors.As(err, &te) {
		return err
	}
	if te.Field != "" {
		field += "." + te.Field
	}
	return fieldError("field " + field + " has the wrong type")
}

// describe states why a line did not decode without quoting it: json's
// syntax errors and some of its type errors hold a piece of the input.
func describe(err error) string {
	var fe fieldError
	var se *json.SyntaxError
	var te *json.UnmarshalTypeError
	switch {
	case errors.As(err, &fe):
		return string(fe)
	case errors.As(err, &se):
		return fmt.Sprintf("not valid JSON at byte %d", se.Offset)
	case errors.As(err, &te):
		return "field " + te.Field + " has the wrong type"
	default:
		return "not valid JSON"
	}
}

// position is where an entry lies relative to a run's part of a record.
type position int

const (
	beforePart position = iota
	inPart
	afterPart
)

// part places a record's entries relative to the part a Mark selects.
type part struct {
	first string
	later map[string]bool
	pos   position
}

func newPart(m Mark) *part {
	p := &part{first: m.FirstInput, later: make(map[string]bool, len(m.Later))}
	for _, t := range m.Later {
		p.later[t] = true
	}
	return p
}

// place returns e's position; it must see every entry of the record in order.
func (p *part) place(e *entry) position {
	t, ok := e.recorded()
	switch {
	case !ok:
	case p.pos == beforePart && t == p.first:
		p.pos = inPart
	case p.pos == inPart && p.later[t]:
		p.pos = afterPart
	}
	return p.pos
}

// found reports whether the part has begun.
func (p *part) found() bool { return p.pos != beforePart }

// recorded returns the text e records, if any: an enqueue's content or a user
// entry's string content.
func (e *entry) recorded() (string, bool) {
	switch {
	case e.kind == typeQueue && e.operation == opEnqueue:
		return e.content, true
	case e.kind == typeUser && e.hasText:
		return e.text, true
	}
	return "", false
}

// runScan is the outcome of scanRun: where the record lies, the status and,
// for StatusUnreadable, the reason.
type runScan struct {
	loc    Location
	status Status
	reason string
}

// scanRun locates the main record of session, started in workDir, reads all
// of it and calls fn with each entry and its position relative to the part m
// selects. A missing record is StatusNoRecord and fn is not called; a record
// without the part is StatusNoRun; a failure to locate or read the record,
// and an *unreadableError from fn, are StatusUnreadable. The error is an
// invalid argument (wrapping agent.ErrInvalidRequest), ctx's error or another
// error from fn.
func scanRun(ctx context.Context, src port.SessionRecords, workDir string, session ids.SessionID, m Mark, fn func(*entry, position) error) (runScan, error) {
	if err := checkArgs(workDir, session); err != nil {
		return runScan{}, err
	}
	if err := m.check(); err != nil {
		return runScan{}, err
	}
	loc, err := Locate(ctx, src, workDir, session)
	if err != nil {
		if ctx.Err() != nil {
			return runScan{}, ctx.Err()
		}
		return runScan{status: StatusUnreadable, reason: err.Error()}, nil
	}
	if !loc.Found {
		return runScan{loc: loc, status: StatusNoRecord}, nil
	}
	p := newPart(m)
	err = readRecord(ctx, src, loc.Rel, func(e *entry) error { return fn(e, p.place(e)) })
	var ue *unreadableError
	switch {
	case errors.As(err, &ue):
		return runScan{loc: loc, status: StatusUnreadable, reason: ue.Error()}, nil
	case err != nil:
		return runScan{}, err
	case !p.found():
		return runScan{loc: loc, status: StatusNoRun}, nil
	}
	return runScan{loc: loc, status: StatusRead}, nil
}
