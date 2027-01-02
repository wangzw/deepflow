//go:build browser

package dashboard_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/dashboard"
)

// realWatchdog is how long the page waits for an event before it counts its
// connection as lost; every event sets it again.
const realWatchdog = 60 * time.Second

// TestBrowserRealStreamNoPolling checks that the real page, reading the
// service's own stream, requests nothing but its static files and that one
// stream while it stays five minutes on each of the three views, an update
// arriving on the way: each time the page's clock moves by the stream's ping
// interval, the stream's clock moves as far, the stream sends a real ping and
// the page sets its watchdog again, so the connection stays live and is never
// opened a second time.
func TestBrowserRealStreamNoPolling(t *testing.T) {
	const stay = 5 * time.Minute
	p := openRealPage(t, "")
	p.Resize(1440, 900)
	p.Send("now/snapshot-busy.json")
	p.Wait(fmt.Sprintf(`document.querySelector(%q)?.textContent === "Live" &&
  document.querySelector('#main [data-key="now-columns"]') !== null`, realStatus))
	for _, view := range []string{"now", "work", "usage"} {
		tab := fmt.Sprintf(`body > header [role=navigation] a[data-focus-key="view:%s"]`, view)
		if view != "now" {
			p.Click(tab)
		}
		p.Wait(fmt.Sprintf(`document.querySelector(%q)?.getAttribute("aria-current") === "page"`, tab))
		for range int(stay / dashboard.RealPingInterval) {
			p.Clock.Tick(dashboard.RealPingInterval)
			p.srv.Ping()
			p.awaitTimeout("the watchdog", realWatchdog)
		}
		if got := p.Text(realStatus); got != "Live" {
			t.Errorf("after five minutes on the %s view the status reads %q, want Live", view, got)
		}
		if view == "work" {
			p.srv.Push("now/update-busy.json")
			p.Wait(cardPill("44", "Landed"))
		}
	}

	stream := "/" + dashboard.APIPrefix + "/" + dashboard.APIVersion + dashboard.PathStream
	streams := 0
	for _, r := range p.Requests() {
		switch {
		case strings.HasPrefix(r, stream):
			streams++
		case strings.HasPrefix(r, "/api/"):
			t.Errorf("the page requested %s", r)
		}
	}
	if streams != 1 {
		t.Errorf("the page requested the stream %d times, want once: %q", streams, p.Requests())
	}
	if n := len(p.Attempts()); n != 1 {
		t.Errorf("the stream was connected %d times, want once", n)
	}
	for _, v := range p.Violations() {
		t.Errorf("the page reported %s", v)
	}
}
