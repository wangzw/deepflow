//go:build browser

package dashboard_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/dashboard/webtest"
)

// realStatus selects the connection status in the page's header.
const realStatus = "body > header > [role=navigation] + *"

// realGuard bounds in real time a wait for the page's timeouts.
const realGuard = 20 * time.Second

var _ webtest.RigSource = (*realPage)(nil)

// realPage is the real page, Assets() under ContentSecurityPolicy with the
// fake clock, in English and with AllowViolations, reading the dashboard's
// own event stream; tests check Violations themselves.
type realPage struct {
	*webtest.Skeleton
	t   *testing.T
	srv *dashboard.RealStream
}

// openRealPage opens the page with query, such as "view=work&project=project-a",
// as the query of its address, the project and conversation being fixture ids
// that it replaces by the UUIDs that stand for them, and waits until its first
// request for the stream has arrived.
func openRealPage(t *testing.T, query string) *realPage {
	t.Helper()
	srv := dashboard.NewRealStream(t)
	values, err := url.ParseQuery(query)
	if err != nil {
		t.Fatalf("the query %q: %v", query, err)
	}
	for _, key := range []string{"project", "conversation"} {
		if values.Has(key) {
			values.Set(key, srv.ID(values.Get(key)))
		}
	}
	s := webtest.OpenSkeleton(t, webtest.SkeletonOptions{
		Assets: dashboard.Assets(), Policy: dashboard.ContentSecurityPolicy, Stream: srv.Handler(),
		Clock: true, Query: values.Encode(), Lang: "en", AllowViolations: true,
	})
	srv.WaitAttempts(1)
	return &realPage{Skeleton: s, t: t, srv: srv}
}

// Send scripts the stream with the snapshot fixture, a path under
// testdata/events, and delivers it as the snapshot of the connection the page
// reads next: a held request is admitted; otherwise the connection is ended
// from the server's side, the page's first retry, due in one second, is
// ticked and its new request admitted. It returns once the snapshot has been
// flushed to that connection.
func (p *realPage) Send(fixture string) {
	p.t.Helper()
	p.srv.Script(fixture)
	if !p.srv.Held() {
		n := len(p.srv.Attempts())
		p.srv.Drop()
		// The page sets its first retry when it notices that its
		// connection ended.
		p.awaitTimeout("the first retry", time.Second)
		p.Clock.Tick(time.Second)
		p.srv.WaitAttempts(n + 1)
	}
	p.srv.Admit()
}

// Attempts returns the query of every request for the stream so far.
func (p *realPage) Attempts() []url.Values { return p.srv.Attempts() }

// WaitAttempts waits until at least n requests for the stream have arrived
// and returns their queries.
func (p *realPage) WaitAttempts(n int) []url.Values { return p.srv.WaitAttempts(n) }

// awaitTimeout waits until the page's only pending timeout is due in due;
// what names it in the test's failure. Each reading of the timers is a round
// trip to the browser.
func (p *realPage) awaitTimeout(what string, due time.Duration) {
	p.t.Helper()
	deadline := time.Now().Add(realGuard)
	for {
		timeouts := slices.DeleteFunc(p.Clock.Pending(), func(tm webtest.Timer) bool { return tm.Interval })
		if len(timeouts) == 1 && timeouts[0].Due == due {
			return
		}
		if time.Now().After(deadline) {
			p.t.Fatalf("the page's timeouts are %+v, want only %s, due in %v", timeouts, what, due)
		}
	}
}

// fixtureUnits returns the row key, unit.<project>.<id>, of every unit of
// the snapshot fixture, with the project's UUID on the stream.
func fixtureUnits(t *testing.T, srv *dashboard.RealStream, fixture string) []string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "events", filepath.FromSlash(fixture)))
	if err != nil {
		t.Fatal(err)
	}
	var f struct {
		Data dashboard.SnapshotEvent `json:"data"`
	}
	var units dashboard.UnitsBlock
	if err := json.Unmarshal(raw, &f); err != nil {
		t.Fatalf("%s: %v", fixture, err)
	}
	if err := json.Unmarshal(f.Data.Blocks[dashboard.BlockUnits], &units); err != nil {
		t.Fatalf("%s: units: %v", fixture, err)
	}
	keys := make([]string, 0, len(units.Units))
	for _, u := range units.Units {
		keys = append(keys, "unit."+srv.ID(string(u.Project))+"."+string(u.ID))
	}
	return keys
}

// TestBrowserRealStreamFirstSnapshot checks the real page on the real stream:
// it boots without a violation, with PageVersion(), the version the stream's
// snapshots carry, so that it is live and never reloaded; a snapshot shows
// its fixture's units, and the next one, on a new connection, replaces them.
func TestBrowserRealStreamFirstSnapshot(t *testing.T) {
	p := openRealPage(t, "")
	var version string
	p.Eval(`document.querySelector('meta[name="page-version"]').content`, &version)
	if version != dashboard.PageVersion() {
		t.Errorf("the page's version is %q, want PageVersion() %q", version, dashboard.PageVersion())
	}

	for _, fixture := range []string{"snapshot-all.json", "now/snapshot-clear.json"} {
		units, err := json.Marshal(fixtureUnits(t, p.srv, fixture))
		if err != nil {
			t.Fatal(err)
		}
		p.Send(fixture)
		p.Wait(fmt.Sprintf(`(() => {
  const units = new Set(%s);
  const rows = [...document.querySelectorAll("#main .now-unit")].map((row) => row.dataset.key);
  return rows.length > 0 && rows.every((key) => units.has(key));
})()`, units))
		if got := p.Text(realStatus); got != "Live" {
			t.Errorf("after %s the status reads %q, want Live", fixture, got)
		}
	}

	if n := len(p.Attempts()); n != 2 {
		t.Errorf("the page requested the stream %d times, want 2, one per snapshot", n)
	}
	pages := 0
	for _, r := range p.Requests() {
		if r == "/?" {
			pages++
		}
	}
	if pages != 1 {
		t.Errorf("the page was requested %d times, want once: %q", pages, p.Requests())
	}
	for _, v := range p.Violations() {
		t.Errorf("the page reported %s", v)
	}
}
