package rest

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/clock"

	"github.com/wangzw/deepflow/internal/external/forge"
)

// quotaOf returns the quota the headers state, nil unless all three of
// X-RateLimit-Limit, -Remaining and -Reset parse.
func quotaOf(h http.Header) *forge.Quota {
	limit, err1 := strconv.Atoi(h.Get("X-RateLimit-Limit"))
	remaining, err2 := strconv.Atoi(h.Get("X-RateLimit-Remaining"))
	reset, err3 := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return nil
	}
	return &forge.Quota{Limit: limit, Remaining: remaining, Reset: time.Unix(reset, 0)}
}

// isLimited reports whether a reply is a rate limit: 429, or 403 with a
// Retry-After header, no quota left, or a documentation_url that points at
// GitHub's rate-limit documentation.
func isLimited(status int, h http.Header, documentationURL string) bool {
	switch status {
	case http.StatusTooManyRequests:
		return true
	case http.StatusForbidden:
		return h.Get("Retry-After") != "" ||
			strings.TrimSpace(h.Get("X-RateLimit-Remaining")) == "0" ||
			rateLimitDocs(documentationURL)
	}
	return false
}

func rateLimitDocs(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.Host != "docs.github.com" {
		return false
	}
	return strings.Contains(strings.ToLower(u.Path), "rate-limit")
}

// resumeHint returns when the headers say requests may resume: Retry-After
// (seconds or an HTTP date) relative to now, else X-RateLimit-Reset when no
// quota remains, else the zero time.
func resumeHint(h http.Header, now time.Time) time.Time {
	if v := strings.TrimSpace(h.Get("Retry-After")); v != "" {
		if secs, err := strconv.ParseInt(v, 10, 64); err == nil && secs >= 0 {
			return now.Add(time.Duration(secs) * time.Second)
		}
		if t, err := http.ParseTime(v); err == nil {
			return t
		}
	}
	if strings.TrimSpace(h.Get("X-RateLimit-Remaining")) == "0" {
		if reset, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64); err == nil {
			return time.Unix(reset, 0)
		}
	}
	return time.Time{}
}

// replyOf builds what the gate learns from a reply. TokenRejected is set
// only for 401.
func replyOf(c clock.Clock, status int, h http.Header, documentationURL string) forge.Reply {
	r := forge.Reply{Quota: quotaOf(h), TokenRejected: status == http.StatusUnauthorized}
	if isLimited(status, h, documentationURL) {
		r.Limited = true
		r.ResumeAt = resumeHint(h, c.Now())
	}
	return r
}
