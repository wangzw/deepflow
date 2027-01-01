package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"time"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/external"
)

const maxTextBytes = 1000

const movedText = "the repository was renamed or moved; register it again"

// exchange is one request's outcome as the classifier reads it.
type exchange struct {
	// Write is true for a write request.
	Write bool
	// Token is the token that was sent; it is removed from every text.
	Token string
	// Status, Header and Body describe the reply; Status is 0 when no reply
	// came.
	Status int
	Header http.Header
	Body   []byte
	// Now is the time of the reply.
	Now time.Time
	// Fallback is the resume time of a rate limit that states none.
	Fallback time.Time
}

// documented is the part of an error reply the classifier reads.
type documented struct {
	Message          string `json:"message"`
	DocumentationURL string `json:"documentation_url"`
}

func parseError(body []byte) documented {
	var d documented
	_ = json.Unmarshal(body, &d)
	return d
}

// classifyReply returns nil for a 2xx or 304 reply and otherwise the error of
// the table in design-external. The sentinel comes from the status, the
// headers and documentation_url, never from message.
func classifyReply(x exchange) error {
	if x.Status >= 200 && x.Status < 300 || x.Status == http.StatusNotModified {
		return nil
	}
	d := parseError(x.Body)
	text := x.text(d.Message)
	switch {
	case x.Status == http.StatusUnauthorized:
		return &external.TokenError{Failure: external.TokenRejected, Text: text}
	case isLimited(x.Status, x.Header, d.DocumentationURL):
		resume := resumeHint(x.Header, x.Now)
		if resume.IsZero() {
			resume = x.Fallback
		}
		return &external.RateLimitError{ResumeAt: resume}
	case x.Status == http.StatusNotFound || x.Status == http.StatusGone:
		return fmt.Errorf("%w: %s", external.ErrNotFound, text)
	case x.Status >= 300 && x.Status < 400:
		if x.Write {
			return &external.RejectedError{Text: movedText}
		}
		return &external.RejectedError{Text: x.text("")}
	case x.Status >= 400 && x.Status < 500:
		return &external.RejectedError{Text: text}
	case x.Status >= 500:
		return fmt.Errorf("%w: %s", failureOf(x.Write), text)
	}
	return &external.RejectedError{Text: text}
}

// failureOf is the sentinel of a server failure: a read got no usable reply,
// a write's result is unknown.
func failureOf(write bool) error {
	if write {
		return external.ErrUnknown
	}
	return external.ErrUnreachable
}

// classifyFailure returns the error of a request that got no reply. A request
// that was not written to the connection is unreachable, did not take effect
// and is so for writes too; a written one is unreachable for reads and
// unknown for writes. When ctx ended, the error also matches ctx.Err().
func classifyFailure(ctx context.Context, err error, write, written bool, token string) error {
	sentinel := external.ErrUnreachable
	if write && written {
		sentinel = external.ErrUnknown
	}
	text := cut(failureText(err, token))
	if cerr := ctx.Err(); cerr != nil {
		return fmt.Errorf("%w (%w): %s", sentinel, cerr, text)
	}
	return fmt.Errorf("%w: %s", sentinel, text)
}

func failureText(err error, token string) string {
	if err == nil {
		return ""
	}
	return Redact(err.Error(), token)
}

func (x exchange) text(message string) string {
	if message == "" {
		return http.StatusText(x.Status)
	}
	return cut(Redact(message, x.Token))
}

// cut shortens s to at most maxTextBytes bytes at a rune boundary.
func cut(s string) string {
	if len(s) <= maxTextBytes {
		return s
	}
	n := maxTextBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
