package claudecode

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/base/ids"
)

// UserLine returns the standard-input line that sends text to a running
// session as a user message carrying uuid, ending in a newline. Blank text,
// text that is not valid UTF-8 and a uuid that is not canonical UUID text give
// an error that wraps agent.ErrInvalidRequest and names every problem.
func UserLine(text, uuid string) ([]byte, error) {
	var problems []string
	if strings.TrimSpace(text) == "" {
		problems = append(problems, "text is blank")
	} else if !utf8.ValidString(text) {
		problems = append(problems, "text is not valid UTF-8")
	}
	if _, err := ids.Parse[ids.RunID](uuid); err != nil {
		problems = append(problems, fmt.Sprintf("uuid %q: %v", uuid, err))
	}
	if len(problems) > 0 {
		return nil, fmt.Errorf("%w: user line: %s", agent.ErrInvalidRequest, strings.Join(problems, "; "))
	}
	return encodeLine(userLine{
		Type:    "user",
		Message: userMessage{Role: "user", Content: text},
		UUID:    uuid,
	})
}

// InterruptLine returns the standard-input line that asks a running session
// to interrupt, ending in a newline. An empty requestID, or one that is not
// valid UTF-8, gives an error that wraps agent.ErrInvalidRequest.
func InterruptLine(requestID string) ([]byte, error) {
	switch {
	case requestID == "":
		return nil, fmt.Errorf("%w: interrupt line: request id is empty", agent.ErrInvalidRequest)
	case !utf8.ValidString(requestID):
		return nil, fmt.Errorf("%w: interrupt line: request id is not valid UTF-8", agent.ErrInvalidRequest)
	}
	return encodeLine(controlRequest{
		Type:      "control_request",
		RequestID: requestID,
		Request:   controlSubtype{Subtype: "interrupt"},
	})
}

// MessageUUID returns the uuid that the message msg of run carries: canonical
// lowercase UUID text with version 4 and variant 10, computed from SHA-256
// over both identifiers. The same pair always gives the same value.
func MessageUUID(run ids.RunID, msg agent.MessageID) string {
	// A NUL cannot occur in either identifier, so the input names one pair.
	sum := sha256.Sum256([]byte(string(run) + "\x00" + string(msg)))
	b := sum[:16]
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	h := hex.EncodeToString(b)
	return h[0:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:32]
}

type userLine struct {
	Type    string      `json:"type"`
	Message userMessage `json:"message"`
	UUID    string      `json:"uuid"`
}

type userMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type controlRequest struct {
	Type      string         `json:"type"`
	RequestID string         `json:"request_id"`
	Request   controlSubtype `json:"request"`
}

type controlSubtype struct {
	Subtype string `json:"subtype"`
}

func encodeLine(v any) ([]byte, error) {
	s, err := encodeJSON(v)
	if err != nil {
		return nil, err
	}
	return []byte(s + "\n"), nil
}
