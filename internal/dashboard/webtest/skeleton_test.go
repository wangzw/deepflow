//go:build browser

package webtest

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/chromedp/cdproto/accessibility"
	"github.com/chromedp/cdproto/cdp"
	"github.com/chromedp/cdproto/runtime"
	"github.com/chromedp/chromedp"
)

// status selects the header's connection state, the panel after the tabs.
const status = "body > header > [role=navigation] + *"

// projectSwitch selects the header's project switch.
const projectSwitch = "body > header > [role=group]:not(.segmented)"

var sampleViews = map[string]string{"views/now.js": "sample-view.js", "views/chat.js": "side-view.js"}

func waitText(s *Skeleton, selector, want string) {
	s.page.t.Helper()
	s.Wait(fmt.Sprintf(`document.querySelector(%s)?.textContent === %s`, jsString(selector), jsString(want)))
}

// snapshotWith returns the data of snapshot.json after change.
func snapshotWith(t *testing.T, change func(data map[string]any)) map[string]any {
	t.Helper()
	raw, err := fs.ReadFile(sourceRoots().testdata, "events/snapshot.json")
	if err != nil {
		t.Fatal(err)
	}
	var ev struct {
		Data map[string]any `json:"data"`
	}
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	change(ev.Data)
	return ev.Data
}

// withProjects sets the projects block to project-a, project-b, … and the
// pending block to pending items.
func withProjects(n int, pending bool) func(map[string]any) {
	return func(data map[string]any) {
		blocks := data["blocks"].(map[string]any)
		list := []map[string]string{}
		for i := range n {
			c := string(rune('a' + i))
			list = append(list, map[string]string{"id": "project-" + c, "name": "Project " + strings.ToUpper(c)})
		}
		blocks["projects"] = map[string]any{"projects": list}
		if !pending {
			blocks["pending"] = map[string]any{"items": []any{}}
		}
	}
}

// wantPillIcons fails the test unless the header shows n warning or critical
// pills and each holds an icon hidden from assistive technology.
func wantPillIcons(t *testing.T, s *Skeleton, n int) {
	t.Helper()
	const pills = "body > header :is(.pill-warn, .pill-critical)"
	if got, icons := s.Count(pills), s.Count(pills+` > svg[aria-hidden="true"]`); got != n || icons != n {
		t.Errorf("the header shows %d warning or critical pills, %d with an icon; want %d with one each", got, icons, n)
	}
}

// accessibleName returns the name the browser computes for assistive
// technology for the first element matching the CSS selector.
func accessibleName(s *Skeleton, selector string) string {
	s.page.t.Helper()
	ctx, cancel := context.WithTimeout(s.page.ctx, waitLimit)
	defer cancel()
	name, err := chromedp.Run(ctx, func(ctx context.Context, tg *chromedp.Target) (string, error) {
		found, err := cdp.Call(ctx, tg, runtime.Evaluate, runtime.EvaluateParams{Expression: "document.querySelector(" + jsString(selector) + ")"})
		if err != nil {
			return "", err
		}
		if found.Result == nil || found.Result.ObjectID == "" {
			return "", fmt.Errorf("no element matches %q", selector)
		}
		relatives := false
		tree, err := cdp.Call(ctx, tg, accessibility.GetPartialAXTree,
			accessibility.GetPartialAXTreeParams{ObjectID: found.Result.ObjectID, FetchRelatives: &relatives})
		if err != nil {
			return "", err
		}
		if len(tree.Nodes) == 0 || tree.Nodes[0].Name == nil {
			return "", fmt.Errorf("%q has no accessible name", selector)
		}
		var name string
		return name, json.Unmarshal(tree.Nodes[0].Name.Value, &name)
	})
	if err != nil {
		s.page.t.Fatalf("webtest: %v", err)
	}
	return name
}

func waitViolations(t *testing.T, s *Skeleton, n int) []string {
	t.Helper()
	deadline := time.Now().Add(waitLimit)
	for {
		v := s.Violations()
		if len(v) >= n || time.Now().After(deadline) {
			return v
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestBrowserSkeletonLive(t *testing.T) {
	s := OpenSkeleton(t, SkeletonOptions{
		Views: map[string]string{"views/now.js": "sample-view.js", "views/work.js": "side-view.js"},
		Clock: true, AllowViolations: true,
	})
	var meta string
	s.Eval(`document.querySelector('meta[name="page-version"]').content`, &meta)
	if got := s.Text(status); meta != fixturePageVersion || got != "Connecting" {
		t.Errorf("before the snapshot: version %q, state %q; want %q, Connecting", meta, got, fixturePageVersion)
	}
	refused := `views: views/work.js: view descriptor: "slot" must be main`
	if v := s.Violations(); len(v) != 1 || !strings.Contains(v[0], refused) {
		t.Errorf("after loading the views the page reported %q, want one %q", v, refused)
	}

	s.Stream.Send("snapshot.json")
	waitText(s, status, "Live")
	if got := s.Count("main .project"); got != 2 {
		t.Errorf("the sample view shows %d projects, want 2", got)
	}
	s.Eval(`document.querySelector("main [data-key=projects]").webtestMark = true`, nil)
	units := s.Text("main [data-key=units]")
	s.Stream.Send("update.json")
	s.Wait(fmt.Sprintf(`document.querySelector("main [data-key=units]").textContent !== %s`, jsString(units)))
	var kept bool
	if s.Eval(`document.querySelector("main [data-key=projects]").webtestMark === true`, &kept); !kept {
		t.Error("an update that left the projects unchanged replaced their panel")
	}

	s.Eval(`document.querySelector("main .live").webtestMark = true`, nil)
	s.Stream.Send("reply.json")
	waitText(s, "main .live", "Unit 12 is paused; it is running again now.")
	if s.Eval(`document.querySelector("main .live").webtestMark === true`, &kept); !kept {
		t.Error("a reply for a live run rebuilt the panel instead of appending to its text")
	}

	updated := s.Text("main [data-key=units]")
	s.Stream.SendEvent("update", map[string]any{
		"now": "2027-01-01T10:33:00Z", "today": "2027-01-01", "blocks": map[string]any{"units": map[string]any{"units": nil}},
	})
	if v := waitViolations(t, s, 2); len(v) != 2 || !strings.Contains(v[1], "page: the update failed") {
		t.Fatalf("a failing build reported %q, want a second entry about the failed update", v)
	}
	if got := s.Text("main [data-key=units]"); got != updated {
		t.Errorf("after a failing build the units read %q, want the old %q", got, updated)
	}
	s.Stream.Send("snapshot.json")
	waitText(s, "main [data-key=units]", units)

	s.Click("[role=navigation] a:nth-child(2)")
	s.Wait(`document.querySelector("main .empty")?.textContent.includes("This view could not be loaded")`)
	if v := s.Violations(); len(v) != 2 {
		t.Errorf("the page reported %q, want no more than the two entries above", v)
	}
}

// TestBrowserSkeletonStreamHandler checks that the handler of
// SkeletonOptions.Stream serves the page's stream in place of the scripted
// one and that its request is logged.
func TestBrowserSkeletonStreamHandler(t *testing.T) {
	raw, err := fs.ReadFile(sourceRoots().testdata, "events/snapshot.json")
	if err != nil {
		t.Fatal(err)
	}
	var ev struct {
		Data json.RawMessage `json:"data"`
	}
	var data bytes.Buffer
	if err := json.Unmarshal(raw, &ev); err != nil {
		t.Fatal(err)
	}
	if err := json.Compact(&data, ev.Data); err != nil {
		t.Fatal(err)
	}
	frame := []byte("event: snapshot\ndata: " + data.String() + "\n\n")
	connected := make(chan struct{}, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		if _, err := w.Write(frame); err != nil {
			return
		}
		if err := http.NewResponseController(w).Flush(); err != nil {
			return
		}
		select {
		case connected <- struct{}{}:
		default:
		}
		<-r.Context().Done()
	})

	s := OpenSkeleton(t, SkeletonOptions{Views: sampleViews, Stream: handler})
	if s.Stream != nil {
		t.Error("a skeleton served by a stream handler has a scripted stream")
	}
	select {
	case <-connected:
	case <-time.After(waitLimit):
		t.Fatalf("the page did not connect to the stream handler within %v", waitLimit)
	}
	waitText(s, status, "Live")
	if got := s.Count("main .project"); got != 2 {
		t.Errorf("the sample view shows %d projects of the handler's snapshot, want 2", got)
	}
	streams := 0
	for _, r := range s.Requests() {
		if strings.HasPrefix(r, streamPath) {
			streams++
		}
	}
	if streams != 1 {
		t.Errorf("the request log lists %d stream requests, want 1", streams)
	}
}

func TestBrowserHeader(t *testing.T) {
	s := OpenSkeleton(t, SkeletonOptions{Views: sampleViews})
	s.Resize(1400, 900)
	s.Stream.Send("snapshot.json")
	waitText(s, status, "Live")

	var tabs []string
	s.Eval(`[...document.querySelectorAll("[role=navigation] a")].map((a) => [a.firstChild.textContent,
		a.getAttribute("aria-current") ?? "", a.querySelector(".pill-critical")?.textContent ?? ""].join("|"))`, &tabs)
	if want := []string{"Sample|page|1", "Work||", "Usage||"}; !slices.Equal(tabs, want) {
		t.Errorf("tabs %q, want %q", tabs, want)
	}
	wantPillIcons(t, s, 1)
	if got, dots := s.Title(), s.Count("body > header > button > span:empty"); got != "(1) deepflow" || dots != 1 {
		t.Errorf("title %q with %d dots on the conversation button, want (1) deepflow and 1", got, dots)
	}
	if got := accessibleName(s, "body > header > button"); got != "Conversation (unread replies)" {
		t.Errorf("the conversation button with its dot is named %q, want it to say there are unread replies", got)
	}
	var sizes []string
	s.Eval(`[getComputedStyle(document.querySelector("body > header")).height, getComputedStyle(document.body).fontSize]`, &sizes)
	if !slices.Equal(sizes, []string{"52px", "14px"}) {
		t.Errorf("header height and body font size %q, want 52px and 14px", sizes)
	}

	s.Stream.SendEvent("snapshot", snapshotWith(t, withProjects(1, false)))
	waitText(s, projectSwitch, "Project A")
	if n, title := s.Count(projectSwitch+" :is(a, select)"), s.Title(); n != 0 || title != "deepflow" {
		t.Errorf("one project: %d links or selects and title %q, want none and deepflow", n, title)
	}

	s.Stream.SendEvent("snapshot", snapshotWith(t, withProjects(4, true)))
	s.Wait(fmt.Sprintf(`document.querySelectorAll(%s).length === 5`, jsString(projectSwitch+" ul a")))
	shown := func() []string {
		var d []string
		s.Eval(fmt.Sprintf(`[%[1]s + " ul", %[1]s + " select"].map((q) => getComputedStyle(document.querySelector(q)).display)`,
			jsString(projectSwitch)), &d)
		return d
	}
	if d := shown(); !slices.Equal(d, []string{"flex", "none"}) {
		t.Errorf("four projects in a wide header: links and select display %q, want flex and none", d)
	}
	s.Resize(900, 900)
	if d := shown(); !slices.Equal(d, []string{"none", "inline-block"}) {
		t.Errorf("four projects in a narrow header: links and select display %q, want none and inline-block", d)
	}
	s.Resize(1400, 900)
	attempts := len(s.Stream.Attempts())
	s.Click(projectSwitch + ` a[href*="project-c"]`)
	if a := s.Stream.WaitAttempts(attempts + 1); a[attempts].Get("project") != "project-c" {
		t.Errorf("choosing project C connected with %v", a[attempts])
	}
	if got := s.Location().Query().Get("project"); got != "project-c" {
		t.Errorf("choosing project C left project=%q in the address", got)
	}

	s.Stream.SendEvent("snapshot", snapshotWith(t, withProjects(5, true)))
	s.Wait(fmt.Sprintf(`document.querySelectorAll(%s).length === 6`, jsString(projectSwitch+" select option")))
	if n := s.Count(projectSwitch + " ul"); n != 0 {
		t.Errorf("five projects show %d link rows, want only the select", n)
	}

	s.Click(`.segmented button[lang="zh-CN"]`)
	waitText(s, status, "实时")
	chinese := func(when string) {
		var texts []string
		s.Eval(`[...document.querySelectorAll("[role=navigation] a")].map((a) => a.firstChild.textContent)
			.concat([document.querySelector("main [data-key=projects] h2").textContent, document.querySelector("body > header > button").textContent])`, &texts)
		if want := []string{"样例", "工作", "用量", "项目", "对话"}; !slices.Equal(texts, want) {
			t.Errorf("%s: texts %q, want %q", when, texts, want)
		}
	}
	chinese("after the switch")
	s.Reload()
	waitText(s, status, "正在连接")
	s.Stream.Send("snapshot.json")
	waitText(s, status, "实时")
	chinese("after a reload")
	if got := accessibleName(s, "body > header > button"); got != "对话（有未读回复）" {
		t.Errorf("in Chinese the conversation button with its dot is named %q", got)
	}

	s.Stream.SendEvent("snapshot", snapshotWith(t, func(data map[string]any) {
		data["blocks"].(map[string]any)["conversations"] = map[string]any{"conversations": []any{}}
	}))
	s.Wait(`document.querySelector("body > header > button > span:empty") === null`)
	if got := accessibleName(s, "body > header > button"); got != "对话" {
		t.Errorf("the conversation button without a dot is named %q, want 对话", got)
	}
}

func TestBrowserConnectionBanner(t *testing.T) {
	s := OpenSkeleton(t, SkeletonOptions{Views: sampleViews, Clock: true})
	s.Stream.Send("snapshot.json")
	waitText(s, status, "Live")

	s.Stream.Refuse(1000, 503)
	s.Stream.Drop()
	s.Wait(`document.querySelector("body > header .pill-warn") !== null`)
	wantPillIcons(t, s, 2)
	s.Clock.Tick(3 * time.Minute)
	if got := s.Text(status); got != "Cannot reach the service; the content is from 3 min ago" {
		t.Errorf("disconnected for 3 minutes, the header reads %q", got)
	}
	if got, said := s.Count("main .project"), s.Text("#live"); got != 2 || said != "Disconnected" {
		t.Errorf("while disconnected: %d projects shown and %q announced, want the old 2 and Disconnected", got, said)
	}

	s.Stream.Refuse(0, 0)
	s.Clock.Tick(10 * time.Second)
	s.Stream.Send("snapshot.json")
	waitText(s, status, "Live")

	s.Eval(`globalThis.webtestMark = true`, nil)
	s.Stream.SendEvent("snapshot", snapshotWith(t, func(data map[string]any) { data["page_version"] = "2027.2" }))
	waitText(s, status, "The page has been updated. Click to reload.")
	if s.Count(status+`[href=""]`) != 1 || s.Text("#live") != "The page has been updated. Click to reload." {
		t.Errorf("a new page version shows %q announced as %q, want the reload link announced", s.Text(status), s.Text("#live"))
	}
	var kept bool
	if s.Eval(`globalThis.webtestMark === true`, &kept); !kept {
		t.Error("a new page version reloaded the page")
	}

	s.Clock.SetHidden(true)
	waitText(s, status, "Away")
}

func TestBrowserConversationBar(t *testing.T) {
	s := OpenSkeleton(t, SkeletonOptions{Views: sampleViews, Query: "conversation=conv-7"})
	s.Resize(1400, 900)
	if a := s.Stream.WaitAttempts(1); a[0].Get("conversation") != "conv-7" {
		t.Errorf("the first attempt carries %v, want conversation conv-7", a[0])
	}
	hidden := func() bool {
		var h bool
		s.Eval(`document.querySelector("body > aside").hidden`, &h)
		return h
	}
	if hidden() {
		t.Error("a conversation in the address leaves the bar closed")
	}

	s.Stream.Send("chat/snapshot-gone.json")
	s.Wait(`!new URLSearchParams(location.search).has("conversation")`)
	if a := s.Stream.WaitAttempts(2); a[1].Has("conversation") {
		t.Errorf("after a gone conversation the page connected with %v", a[1])
	}
	s.Wait(`document.querySelector("body > aside .chat-list") !== null`)
	if hidden() {
		t.Error("a gone conversation closed the bar, want its list")
	}

	s.Stream.Send("snapshot.json")
	waitText(s, status, "Live")
	s.Click("body > header > button")
	s.Wait(`document.querySelector("body > aside").hidden`)
	if got := s.Attr("body > header > button", "aria-expanded"); got != "false" {
		t.Errorf("the closed bar's button has aria-expanded %q", got)
	}
	s.Click("main .talk")
	waitText(s, "body > aside .chat-seed", "pd-9")
	if hidden() {
		t.Error("talk did not open the bar")
	}
	s.Click(`.segmented button[lang="zh-CN"]`)
	waitText(s, status, "实时")
	if hidden() || s.Text("body > aside .chat-seed") != "pd-9" {
		t.Error("a language switch closed the bar or lost the talk text")
	}

	s.Eval(`history.pushState(null, "", "?conversation=conv-7"); dispatchEvent(new PopStateEvent("popstate"))`, nil)
	if a := s.Stream.WaitAttempts(3); a[2].Get("conversation") != "conv-7" {
		t.Errorf("opening conv-7 by the address connected with %v", a[2])
	}
	var width float64
	if s.Eval(`document.querySelector("body > aside").getBoundingClientRect().width`, &width); width != 420 {
		t.Errorf("the open bar in a wide window is %v px wide, want 420", width)
	}
	s.Resize(600, 800)
	var narrow struct {
		Bar, Page float64
		Main      string
	}
	s.Eval(`({bar: document.querySelector("body > aside").getBoundingClientRect().width,
		page: document.documentElement.clientWidth, main: getComputedStyle(document.querySelector("body > main")).display})`, &narrow)
	if narrow.Bar != narrow.Page || narrow.Main != "none" {
		t.Errorf("in a narrow window the bar is %v of %v px and main displays %q, want the whole width and none", narrow.Bar, narrow.Page, narrow.Main)
	}

	s.Resize(1400, 900)
	s.Click("body > header > button")
	s.Wait(`document.querySelector("body > aside").hidden`)
	if s.Location().Query().Has("conversation") {
		t.Error("closing the bar kept the conversation in the address")
	}
	if a := s.Stream.WaitAttempts(4); a[3].Has("conversation") {
		t.Errorf("closing the bar connected with %v", a[3])
	}
}

func TestBrowserNoRequestsWhileIdle(t *testing.T) {
	s := OpenSkeleton(t, SkeletonOptions{Clock: true})
	s.Stream.Send("snapshot.json")
	waitText(s, status, "Live")
	// Mounting the view makes the page load the two font faces its text
	// uses, the text face and the mono face of the branch names; the idle
	// window starts once both are in. A declared face no text uses is never
	// loaded, so the wait counts loaded faces.
	s.Wait(`document.querySelector('main [data-key="now-columns"]') !== null &&
		document.body.offsetHeight > 0 &&
		document.fonts.status === "loaded" &&
		[...document.fonts].filter((f) => f.status === "loaded").length >= 2`)

	before := s.Requests()
	streams := 0
	for _, r := range before {
		switch {
		case strings.HasPrefix(r, streamPath):
			streams++
		case strings.HasPrefix(r, "/api/"):
			t.Errorf("the page requested %s", r)
		}
	}
	if streams != 1 {
		t.Errorf("the page opened %d stream connections, want 1", streams)
	}
	for range 15 {
		s.Clock.Tick(20 * time.Second)
		s.Stream.Send("ping.json")
	}
	if after := s.Requests(); !slices.Equal(after, before) {
		t.Errorf("five idle minutes added requests %q", after[len(before):])
	}
	if got := s.Text(status); got != "Live" {
		t.Errorf("after five idle minutes with pings the page reads %q, want Live", got)
	}
	timers := s.Clock.Pending()
	if len(timers) != 2 || timers[0].Interval == timers[1].Interval {
		t.Errorf("pending timers %+v, want the time-text interval and the 60-second check", timers)
	}
}
