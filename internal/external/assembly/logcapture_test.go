package assembly_test

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/vislake/speed/pkg/log"
)

// waitLimit bounds every wait of these tests; only a failing test reaches it.
const waitLimit = 10 * time.Second

// logCapture is a log.Logger capability: every logger it names writes its
// records into the capture, unredacted, and its Redaction keeps the patterns
// registered with it. It is safe for concurrent use.
type logCapture struct {
	mu       sync.Mutex
	records  []logRecord
	patterns map[string][]log.Matcher
	// added is closed and replaced whenever a record is added.
	added chan struct{}
}

// logRecord is a captured record; attrs holds every attribute, the logger's
// own included, by key, with groups joined by dots, in its text form.
type logRecord struct {
	level   slog.Level
	message string
	attrs   map[string]string
}

func newLogCapture() *logCapture {
	return &logCapture{patterns: map[string][]log.Matcher{}, added: make(chan struct{})}
}

func (c *logCapture) Named(name string) *slog.Logger {
	return slog.New(captureHandler{c: c}).With(log.ModuleAttrKey, name)
}

func (c *logCapture) Redaction() log.Redaction { return c }

func (c *logCapture) AddKeys(...string) {}

func (c *logCapture) AddPattern(name string, match log.Matcher) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.patterns[name] = append(c.patterns[name], match)
}

// registered returns the patterns registered so far by name.
func (c *logCapture) registered() map[string][]log.Matcher {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.patterns)
}

// find returns the first record match accepts.
func (c *logCapture) find(match func(logRecord) bool) (logRecord, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	i := slices.IndexFunc(c.records, match)
	if i < 0 {
		return logRecord{}, false
	}
	return c.records[i], true
}

// waitFor returns the first record match accepts, waiting for records to
// arrive; it gives an error naming what when none comes within waitLimit.
func (c *logCapture) waitFor(what string, match func(logRecord) bool) (logRecord, error) {
	deadline := time.After(waitLimit)
	for {
		c.mu.Lock()
		added := c.added
		c.mu.Unlock()
		if r, ok := c.find(match); ok {
			return r, nil
		}
		select {
		case <-added:
		case <-deadline:
			return logRecord{}, fmt.Errorf("no log record %s within %v", what, waitLimit)
		}
	}
}

// mentions reports whether any record's message or attribute value contains
// s; it never prints s.
func (c *logCapture) mentions(s string) bool {
	_, found := c.find(func(r logRecord) bool {
		return strings.Contains(r.message, s) || slices.ContainsFunc(slices.Collect(maps.Values(r.attrs)), func(v string) bool {
			return strings.Contains(v, s)
		})
	})
	return found
}

func (c *logCapture) add(r logRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records = append(c.records, r)
	close(c.added)
	c.added = make(chan struct{})
}

type captureHandler struct {
	c      *logCapture
	prefix string
	attrs  map[string]string
}

func (h captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h captureHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := maps.Clone(h.attrs)
	if attrs == nil {
		attrs = map[string]string{}
	}
	r.Attrs(func(a slog.Attr) bool {
		flatten(attrs, h.prefix, a)
		return true
	})
	h.c.add(logRecord{level: r.Level, message: r.Message, attrs: attrs})
	return nil
}

func (h captureHandler) WithAttrs(as []slog.Attr) slog.Handler {
	attrs := maps.Clone(h.attrs)
	if attrs == nil {
		attrs = map[string]string{}
	}
	for _, a := range as {
		flatten(attrs, h.prefix, a)
	}
	h.attrs = attrs
	return h
}

func (h captureHandler) WithGroup(name string) slog.Handler {
	h.prefix += name + "."
	return h
}

func flatten(into map[string]string, prefix string, a slog.Attr) {
	v := a.Value.Resolve()
	if v.Kind() == slog.KindGroup {
		for _, g := range v.Group() {
			flatten(into, prefix+a.Key+".", g)
		}
		return
	}
	into[prefix+a.Key] = v.String()
}
