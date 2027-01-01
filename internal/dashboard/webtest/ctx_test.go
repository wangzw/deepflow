//go:build browser

package webtest

import (
	"strings"
	"testing"
	"time"

	"github.com/chromedp/chromedp"
)

// ctxSetup opens every ctx check script: it imports the modules and defines
// the helpers the scripts use.
const ctxSetup = `
  const i18n = await __probe.load("skeleton/i18n.js");
  const { zh } = await __probe.load("skeleton/messages.js");
  const { createFormats } = await __probe.load("skeleton/format.js");
  const { createContexts, createLocal } = await __probe.load("skeleton/ctx.js");
  const time = await __probe.load("skeleton/timetext.js");
  const problems = [];
  const check = (name, got, want) => {
    if (JSON.stringify(got) !== JSON.stringify(want)) {
      problems.push(name + ": got " + JSON.stringify(got) + ", want " + JSON.stringify(want));
    }
  };
  const throws = (f) => {
    try {
      f();
      return false;
    } catch {
      return true;
    }
  };
`

// runCtxChecks runs script after ctxSetup in a probe page and fails the test
// for every problem the script returns.
func runCtxChecks(t *testing.T, p *Probe, script string) {
	t.Helper()
	var problems []string
	p.Eval("(async () => {"+ctxSetup+script+"\n  return problems;\n})()", &problems)
	for _, problem := range problems {
		t.Error(problem)
	}
}

func TestBrowserCtxTextAndFormats(t *testing.T) {
	p := OpenProbe(t, ProbeOptions{AllowViolations: true})
	runCtxChecks(t, p, `
  check("saved language wins", [i18n.chooseLang("en", "zh-CN"), i18n.chooseLang("zh", "en-US")], ["en", "zh"]);
  check("browser language", [i18n.chooseLang(null, "zh-TW"), i18n.chooseLang(undefined, "en-US"), i18n.chooseLang("fr", "de")], ["zh", "en", "en"]);
  check("placeholders", i18n.fill("{a} of {b} {c}", { a: 1, b: "x" }), "1 of x {c}");

  const view = { messages: { zh: { "Units": "单元", "Hello {name}": "你好 {name}", "Now": "此刻" } } };
  const english = i18n.createTranslator("en", zh).forView(view.messages.zh);
  check("english text", [english("Hello {name}", { name: "Ann" }), english("No table entry")], ["Hello Ann", "No table entry"]);

  const translator = i18n.createTranslator("zh", zh);
  const t = translator.forView(view.messages.zh);
  check("view table first", [t("Units"), t("Hello {name}", { name: "Ann" }), t("Now")], ["单元", "你好 Ann", "此刻"]);
  check("skeleton table second", [t("Live"), t("Skip to main content")], ["实时", "跳到主内容"]);
  check("own table", [translator.own("Now"), translator.own("Cannot reach the service; the content is from {ago}", { ago: "3 分钟前" })],
    ["当前", "连不上服务，内容是 3 分钟前的"]);
  check("two views never clash", i18n.createTranslator("zh", zh).forView({ "Now": "现在" })("Now"), "现在");
  check("missing text shown in English", [t("Only in English"), t("Only in English")], ["Only in English", "Only in English"]);
  t("Another missing text");

  const en = createFormats("en");
  const cn = createFormats("zh");
  check("number", [en.number(1234567.5), cn.number(1234567.5)], ["1,234,567.5", "1,234,567.5"]);
  check("tokens", [en.tokens(1200), en.tokens(12345), cn.tokens(12345)], ["1.2K", "12.3K", "1.2万"]);
  check("cost", [en.cost(1234567), cn.cost(1234567).includes("1.23"), en.cost(0)], ["$1.23", true, "$0.00"]);
  check("duration en", [45000, 190000, 3600000, 7500000, 3 * 86400000 + 4 * 3600000, -5, NaN].map(en.duration),
    ["45 s", "3 min", "1 h", "2 h 5 min", "3 d 4 h", "0 s", "0 s"]);
  check("duration zh", [45000, 190000, 3600000, 7500000, 3 * 86400000 + 4 * 3600000].map(cn.duration),
    ["45 秒", "3 分钟", "1 小时", "2 小时 5 分钟", "3 天 4 小时"]);
  check("date", [en.date("2027-01-01"), cn.date("2027-01-01"), en.date("soon")], ["Jan 1, 2027", "2027年1月1日", "soon"]);
  check("date and time en", /^[A-Z][a-z]{2} \d{1,2}, 20\d\d, \d{1,2}:\d\d\s[AP]M$/.test(en.dateTime("2027-01-01T10:30:00Z")), true);
  check("date and time zh", /^20\d\d年\d{1,2}月\d{1,2}日 \d{1,2}:\d\d$/.test(cn.dateTime("2027-01-01T10:30:00Z")), true);
  check("bad time", en.dateTime("later"), "later");
  const at = Date.parse("2027-01-01T10:30:00Z");
  check("relative texts zh", [["2027-01-01T10:27:00Z", "ago"], ["2027-01-01T10:27:00Z", "since"], ["2027-01-01T10:33:00Z", "until"]]
    .map(([iso, format]) => time.relativeText(iso, format, at, "zh")), ["3 分钟前", "已过 3 分钟", "3 分钟后"]);
`)
	var errs []string
	for _, v := range p.Violations() {
		if strings.Contains(v, "no Chinese text") {
			errs = append(errs, v)
		}
	}
	if len(errs) != 2 || !strings.Contains(errs[0], "Only in English") || !strings.Contains(errs[1], "Another missing text") {
		t.Errorf("console errors about missing Chinese texts = %q, want one for each of the two texts, none for English", errs)
	}
	if all := p.Violations(); len(all) != len(errs) {
		t.Errorf("violations = %q, want only the missing-text errors", all)
	}
}

func TestBrowserTimeTextTicks(t *testing.T) {
	p := OpenProbe(t, ProbeOptions{Clock: true})
	p.Eval("(async () => {"+ctxSetup+`
  const { startTicker } = await __probe.load("skeleton/ticker.js");
  const { el } = await __probe.load("lib/dom.js");
  const clock = time.createServerClock();
  clock.sync(Date.parse("2027-01-01T10:30:00Z"));
  const fmt = createFormats("en");
  const env = { now: clock.now, lang: "en", fmt };
  const mark = (iso, format) => {
    const node = time.timeText(el("span"), iso, format, env);
    document.body.append(node);
    return node;
  };
  __probe.marks = [mark("2027-01-01T10:29:50Z", "ago"), mark("2027-01-01T10:30:30Z", "until"), mark("2027-01-01T10:00:00Z", "since")];
  __probe.texts = () => __probe.marks.map((node) => node.textContent);
  __probe.bad = throws(() => time.timeText(el("span"), "2027-01-01T10:00:00Z", "soon", env));
  __probe.ticker = startTicker({ now: clock.now, lang: () => "en" });
  return null;
`+"})()", nil)
	var got struct {
		Texts []string
		Attrs [][]string
		Bad   bool
	}
	read := func() {
		p.Eval(`({ texts: __probe.texts(), bad: __probe.bad, attrs: __probe.marks.map((n) => [n.getAttribute("data-time"), n.getAttribute("data-time-format"), n.title]) })`, &got)
	}
	intervals := func() (n int) {
		for _, timer := range p.Clock.Pending() {
			if timer.Interval {
				n++
			}
		}
		return n
	}
	eq := func(name string, got, want []string) {
		t.Helper()
		if strings.Join(got, "|") != strings.Join(want, "|") {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}

	read()
	eq("texts at the start", got.Texts, []string{"10 s ago", "in 30 s", "for 30 min"})
	if !got.Bad {
		t.Error("ctx.time accepted an unknown format")
	}
	if got.Attrs[1][0] != "2027-01-01T10:30:30Z" || got.Attrs[1][1] != "until" || !strings.Contains(got.Attrs[1][2], "2027") {
		t.Errorf("marks of the until text = %q, want its time, format and a title with the full time", got.Attrs[1])
	}
	if n := intervals(); n != 1 || len(p.Clock.Pending()) != 1 {
		t.Errorf("timers after the ticker started = %+v, want exactly one interval and nothing else", p.Clock.Pending())
	}

	p.Clock.Tick(5 * time.Second)
	read()
	eq("texts after 5 s", got.Texts, []string{"15 s ago", "in 25 s", "for 30 min"})

	p.Clock.SetHidden(true)
	if n := intervals(); n != 0 {
		t.Errorf("intervals while hidden = %d, want 0", n)
	}
	p.Clock.Tick(10 * time.Second)
	read()
	eq("texts while hidden", got.Texts, []string{"15 s ago", "in 25 s", "for 30 min"})

	p.Clock.SetHidden(false)
	read()
	eq("texts when visible again", got.Texts, []string{"25 s ago", "in 15 s", "for 30 min"})
	if n := intervals(); n != 1 {
		t.Errorf("intervals after becoming visible = %d, want 1", n)
	}

	p.Clock.Tick(time.Minute)
	read()
	eq("texts after a minute", got.Texts, []string{"1 min ago", "in 0 s", "for 31 min"})
}

func TestBrowserParams(t *testing.T) {
	p := OpenProbe(t, ProbeOptions{})
	runCtxChecks(t, p, `
  const { readParams, createParams } = await __probe.load("skeleton/params.js");
  check("read", readParams("?project=p1&view=usage&layout=wide&conversation=c1"),
    { project: "p1", view: "usage", layout: "wide", conversation: "c1" });
  check("defaults", [readParams(""), readParams("?view=bogus&project="), readParams("?view=work")].map((x) => [x.view, x.project]),
    [["now", null], ["now", null], ["work", null]]);

  history.replaceState(null, "", "/harness/probe.html?project=p1&view=usage&x=1#top");
  const changes = [];
  const params = createParams({ onChange: (next) => changes.push(next) });
  const entries = history.length;
  check("held", params.get(), { project: "p1", view: "usage", layout: null, conversation: null });

  params.navigate({ conversation: "c1" });
  check("merge and push", [location.search, history.length - entries, changes.length], ["?project=p1&view=usage&conversation=c1", 1, 1]);
  check("announced", changes[0], { project: "p1", view: "usage", layout: null, conversation: "c1" });
  params.navigate({ project: null });
  check("null removes", [location.search, params.get().project], ["?view=usage&conversation=c1", null]);
  params.navigate({ view: "work" });
  check("other keys stay", location.search, "?view=work&conversation=c1");
  params.navigate({ view: "work", layout: null });
  check("no change, no entry", [history.length - entries, changes.length], [3, 3]);
  params.replace({ layout: "wide" });
  check("replace", [location.search, history.length - entries, changes.length], ["?view=work&layout=wide&conversation=c1", 3, 4]);
  check("bad parameters", [throws(() => params.navigate({ view: "x" })), throws(() => params.navigate({ other: "x" })),
    throws(() => params.navigate({ project: 1 })), throws(() => params.navigate(null))], [true, true, true, true]);
  check("nothing else written", [location.pathname, location.hash], ["/harness/probe.html", ""]);

  const back = new Promise((resolve) => addEventListener("popstate", resolve, { once: true }));
  history.back();
  await back;
  check("back restores", [params.get(), changes.length, changes[4]],
    [{ project: null, view: "usage", layout: null, conversation: "c1" }, 5, { project: null, view: "usage", layout: null, conversation: "c1" }]);
  params.stop();
`)
}

func TestBrowserCtxStores(t *testing.T) {
	p := OpenProbe(t, ProbeOptions{})
	runCtxChecks(t, p, `
  const renders = { n: 0 };
  const contexts = createContexts({
    lang: "en",
    translator: i18n.createTranslator("en", zh),
    fmt: createFormats("en"),
    now: () => 0,
    local: createLocal(),
    navigate: () => {},
    api: {},
    render: () => { renders.n += 1; },
  });
  const ctx = contexts.forView({ messages: { zh: {} } });
  const tick = () => new Promise((resolve) => queueMicrotask(() => queueMicrotask(resolve)));

  ctx.ui.set("now.a", 1);
  ctx.ui.set("now.b", { list: [1] });
  contexts.ui.set("now.a", 2);
  check("no render inside the task", renders.n, 0);
  await tick();
  check("one render for several sets", renders.n, 1);
  check("ui values", [ctx.ui.get("now.a", 0), ctx.ui.get("now.b", null), ctx.ui.get("now.c", "fallback"), contexts.ui.get("now.a")],
    [2, { list: [1] }, "fallback", 2]);
  ctx.ui.set("now.a", 3);
  await tick();
  check("another task, another render", renders.n, 2);

  ctx.talk("first");
  ctx.talk("first");
  await tick();
  check("talk opens the bar", [ctx.ui.get("chat.open", false), ctx.ui.get("chat.seed", null)], [true, { text: "first", seq: 2 }]);
  check("talk renders once", renders.n, 3);
  check("ctx is frozen", [Object.isFrozen(ctx), Object.isFrozen(ctx.ui), Object.isFrozen(ctx.local)], [true, true, true]);

  const local = ctx.local;
  check("unset key", local.get("now.unset"), undefined);
  local.set("now.layout", { days: [7, 30], on: true });
  check("json value", [local.get("now.layout"), localStorage.getItem("deepflow.now.layout")],
    [{ days: [7, 30], on: true }, '{"days":[7,30],"on":true}']);
  local.set("now.kept", "across reload");
`)

	p.page.do(chromedp.Reload())
	p.Wait("globalThis.__probe?.ready === true")
	runCtxChecks(t, p, `
  check("local survives a reload", [createLocal().get("now.kept"), createLocal().get("now.layout")],
    ["across reload", { days: [7, 30], on: true }]);
  Object.defineProperty(globalThis, "localStorage", { configurable: true, get() { throw new Error("storage denied"); } });
  const memory = createLocal();
  memory.set("now.only", [1, 2]);
  check("memory fallback", [memory.get("now.only"), memory.get("now.nothing")], [[1, 2], undefined]);
`)
}

func TestBrowserHarnessMatchesSkeleton(t *testing.T) {
	p := openHarnessView(t, Options{Fixture: "snapshot.json"}, "sample-view.js")
	var problems []string
	p.eval(`(async () => {
  const { applyEvent, initialState } = await import("/web/skeleton/state.js");
  const { ATTR } = await import("/web/lib/contract.js");
  const events = {};
  for (const name of ["snapshot", "update", "message", "reply", "ping"]) {
    events[name] = await (await fetch("/testdata/events/" + name + ".json")).json();
  }
  const problems = [];
  const check = (name, got, want) => {
    if (JSON.stringify(got) !== JSON.stringify(want)) {
      problems.push(name + ": got " + JSON.stringify(got) + ", want " + JSON.stringify(want));
    }
  };
  let expected = initialState({ project: null, view: "sample", layout: null, conversation: "conv-7" });
  const step = async (name) => {
    expected = applyEvent(expected, events[name]).state;
    await __webtest.apply("/testdata/events/" + name + ".json");
    check("conversation after " + name, __webtest.state.conversation, expected.conversation);
    check("blocks after " + name, __webtest.state.blocks, expected.blocks);
  };
  await step("snapshot");

  const live = document.querySelector(".live");
  check("the sample view marks its live text", [live.getAttribute(ATTR.liveRun), live.firstChild.nodeType], ["run-104", Node.TEXT_NODE]);
  await step("reply");
  check("reply text goes to the same node", [document.querySelector(".live") === live, live.textContent],
    [true, "Unit 12 is paused; it is running again now."]);
  check("the state holds the live text", __webtest.state.conversation.live.text, "Unit 12 is paused; it is running again now.");
  await step("update");
  await step("message");
  check("the finished reply ends the live text", [document.querySelector(".live") === live, document.querySelector(".live").textContent],
    [false, "No reply in progress"]);
  await step("ping");

  await __webtest.apply("/testdata/events/reply.json").then(
    () => problems.push("a reply for a run that is not live did not fail"),
    () => {},
  );
  return problems;
})()`, &problems)
	for _, problem := range problems {
		t.Error(problem)
	}
}
