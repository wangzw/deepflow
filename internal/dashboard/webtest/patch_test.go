//go:build browser

package webtest

import "testing"

// patchSetup opens every patch check script: it imports the renderer and
// defines the helpers the scripts use.
const patchSetup = `
  const { createRenderer, prepareAll } = await __probe.load("skeleton/patch.js");
  const { el } = await __probe.load("lib/dom.js");
  const problems = [];
  const check = (name, got, want) => {
    if (JSON.stringify(got) !== JSON.stringify(want)) {
      problems.push(name + ": got " + JSON.stringify(got) + ", want " + JSON.stringify(want));
    }
  };
  const nodesOf = (root) => {
    const all = [];
    const walker = document.createTreeWalker(root);
    for (let node = walker.currentNode; node !== null; node = walker.nextNode()) {
      all.push(node);
    }
    return all;
  };
  const same = (a, b) => a.length === b.length && a.every((node, i) => node === b[i]);
  const mount = () => document.body.appendChild(el("div"));
  const throws = (f) => {
    try {
      f();
      return null;
    } catch (err) {
      return err;
    }
  };
  const text = (node) => node.firstChild.textContent;
`

// runPatchChecks runs script after patchSetup in a probe page and fails the
// test for every problem the script returns.
func runPatchChecks(t *testing.T, script string) {
	t.Helper()
	p := OpenProbe(t, ProbeOptions{})
	var problems []string
	p.Eval("(async () => {"+patchSetup+script+"\n  return problems;\n})()", &problems)
	for _, problem := range problems {
		t.Error(problem)
	}
}

const patchSkipChecks = `
  const builds = {};
  const panel = (key, signature, title = key + " " + signature) => ({ key, signature, build() {
    builds[key] = (builds[key] ?? 0) + 1;
    return el("section", { class: "panel" }, el("h2", null, title), el("div", { "data-key": "row" }, "row of " + key));
  } });
  const box = mount();
  const r = createRenderer(box);
  r.prepare([panel("a", "1"), panel("b", "1"), panel("c", "1")]).commit();
  check("first update", [builds, [...box.children].map(text)], [{ a: 1, b: 1, c: 1 }, ["a 1", "b 1", "c 1"]]);

  const all = nodesOf(box);
  r.prepare([panel("a", "1"), panel("b", "1"), panel("c", "1")]).commit();
  check("equal signatures build nothing", builds, { a: 1, b: 1, c: 1 });
  check("equal signatures keep every node", same(nodesOf(box), all), true);

  const [a, b, c] = box.children;
  const [aNodes, cNodes, bRow] = [nodesOf(a), nodesOf(c), b.lastChild];
  r.prepare([panel("a", "1"), panel("b", "2"), panel("c", "1")]).commit();
  const b2 = box.children[1];
  check("a changed signature builds once", builds, { a: 1, b: 2, c: 1 });
  check("the changed panel is replaced", [b2 !== b, text(b2), b.isConnected], [true, "b 2", false]);
  check("its unchanged keyed row keeps its node", b2.lastChild === bRow, true);
  check("unchanged panels keep every node", [box.children[0] === a, same(nodesOf(a), aNodes), box.children[2] === c, same(nodesOf(c), cNodes)],
    [true, true, true, true]);

  r.prepare([panel("a", "1"), panel("b", "3", "b 2"), panel("c", "1")]).commit();
  check("an equal build keeps the committed node", [builds.b, box.children[1] === b2], [3, true]);

  const nested = (title) => ({ key: "n", signature: title, build: () => el("section", { class: "panel" },
    el("div", { "data-key": "group" }, el("h3", null, title), el("p", { "data-key": "inner" }, "inner"),
      el("p", { "data-key": "twin" }, "twin"), el("p", { "data-key": "twin" }, "twin"))) });
  const box2 = mount();
  const r2 = createRenderer(box2);
  r2.prepare([nested("one")]).commit();
  const inner = box2.querySelector("[data-key=inner]");
  r2.prepare([nested("two")]).commit();
  check("a keyed row inside a changed keyed group keeps its node",
    [box2.querySelector("h3").textContent, box2.querySelector("[data-key=inner]") === inner], ["two", true]);
  check("a repeated key uses the committed row once", box2.querySelectorAll("[data-key=twin]").length, 2);

  r.prepare([panel("c", "1"), panel("d", "1"), panel("a", "1")]).commit();
  check("panels follow the new order", [box.children.length, box.children[0] === c, text(box.children[1]), box.children[2] === a],
    [3, true, "d 1", true]);
  check("a key that disappears removes its panel", b2.isConnected, false);
  check("builds after reordering", builds, { a: 1, b: 3, c: 1, d: 1 });

  const held = nodesOf(box);
  r.prepare([panel("c", "2")]);
  check("prepare alone changes nothing", same(nodesOf(box), held), true);

  r.clear();
  r.prepare([panel("c", "1"), panel("d", "1"), panel("a", "1")]).commit();
  check("clear builds every panel again", builds, { a: 2, b: 3, c: 3, d: 2 });
  check("rebuilt equal panels keep their nodes", same(nodesOf(box), held), true);
`

// TestBrowserPatchSkipsUnchanged checks that only panels whose signature
// changed are built, that unchanged nodes stay, and the panel order,
// removal and clear.
func TestBrowserPatchSkipsUnchanged(t *testing.T) {
	runPatchChecks(t, patchSkipChecks)
}

const patchUserStateChecks = `
  const sheet = new CSSStyleSheet();
  sheet.replaceSync(".scroll { height: 60px; width: 120px; overflow: auto; } .scroll > div { height: 40px; width: 300px; }");
  document.adoptedStyleSheets = [sheet];
  const rows = (v) => ["r1", "r2", "r3", "r4", "r5", "r6"].map((k) => el("div", { "data-key": k }, k === "r2" ? "row two v" + v : "row " + k + " text"));
  const user = (v, value = "") => ({ key: "user", signature: v + "/" + value, build: () => el("section", { class: "panel" },
    el("input", { "data-focus-key": "q", value }),
    el("button", { type: "button", "data-focus-key": "go" }, "Go"),
    el("details", { "data-open-key": "more" }, el("summary", null, "More"), el("p", null, "more")),
    el("button", { type: "button", "data-open-key": "menu", "aria-expanded": "false" }, "Menu"),
    el("div", { class: "scroll", "data-scroll-key": "list" }, rows(v))) });
  const other = (v) => ({ key: "other", signature: String(v), build: () => el("section", { class: "panel" }, "other " + v) });
  const box = mount();
  const r = createRenderer(box);
  const find = (selector) => box.querySelector(selector);
  r.prepare([other(1), user(1)]).commit();

  const input = find("[data-focus-key=q]");
  input.value = "hello world";
  input.setSelectionRange(2, 7, "backward");
  find("details").open = true;
  find("[data-open-key=menu]").setAttribute("aria-expanded", "true");
  find(".scroll").scrollTop = 50;
  find(".scroll").scrollLeft = 30;
  const go = find("[data-focus-key=go]");
  go.focus();
  const r1 = find("[data-key=r1]");
  const sel = document.getSelection();
  sel.setBaseAndExtent(r1.firstChild, 4, r1.firstChild, 7);
  check("before the update", [document.activeElement === go, sel.toString()], [true, "r1 "]);
  const [otherPanel, userPanel] = box.children;

  r.prepare([other(2), user(2)]).commit();
  check("both panels are rebuilt", [box.children[0] !== otherPanel, box.children[1] !== userPanel, find("[data-key=r2]").textContent],
    [true, true, "row two v2"]);
  check("the unchanged row keeps its node", find("[data-key=r1]") === r1, true);
  const q = find("[data-focus-key=q]");
  check("typed value and selection range", [q !== input, q.value, q.selectionStart, q.selectionEnd, q.selectionDirection],
    [true, "hello world", 2, 7, "backward"]);
  check("focus", [find("[data-focus-key=go]") !== go, document.activeElement === find("[data-focus-key=go]")], [true, true]);
  check("open state", [find("details").open, find("[data-open-key=menu]").getAttribute("aria-expanded")], [true, "true"]);
  check("scroll offsets", [find(".scroll").scrollTop, find(".scroll").scrollLeft], [50, 30]);
  check("text selection", [sel.anchorNode === r1.firstChild, sel.anchorOffset, sel.focusNode === r1.firstChild, sel.focusOffset, sel.toString()],
    [true, 4, true, 7, "r1 "]);

  q.focus();
  q.setSelectionRange(1, 3);
  r.prepare([other(2), user(3)]).commit();
  const q3 = find("[data-focus-key=q]");
  check("a focused input keeps focus, value and caret", [q3 !== q, document.activeElement === q3, q3.value, q3.selectionStart, q3.selectionEnd],
    [true, true, "hello world", 1, 3]);
  r.prepare([other(2), user(4, "sent")]).commit();
  check("a value the view changed is kept", find("[data-focus-key=q]").value, "sent");
  sel.setBaseAndExtent(box, 0, box, 2);
  check("a selection that no longer fits is left", [throws(() => r.prepare([other(2)]).commit()), box.children.length], [null, 1]);

  const list = (keys) => ({ key: "rows", signature: keys.join(), build: () => el("section", { class: "panel" },
    el("div", { class: "panel-body" }, keys.map((k) => el("button", { type: "button", "data-key": k }, "row " + k)))) });
  const box2 = mount();
  const r2 = createRenderer(box2);
  r2.prepare([list(["k1", "k2", "k3", "k4"])]).commit();
  const [k1, k2, k3] = box2.querySelectorAll("[data-key]");
  k3.focus();
  r2.prepare([list(["k4", "k1", "k5", "k3"])]).commit();
  check("rows in the new order", [...box2.querySelectorAll("[data-key]")].map((n) => n.getAttribute("data-key")), ["k4", "k1", "k5", "k3"]);
  check("kept rows keep their nodes", [box2.querySelector("[data-key=k1]") === k1, box2.querySelector("[data-key=k3]") === k3, k2.isConnected],
    [true, true, false]);
  check("the focused row keeps the focus", document.activeElement === k3, true);
`

// TestBrowserPatchKeepsUserState checks that an update keeps the typed value,
// focus, caret, open state, scroll offsets and text selection, and the
// focused row's node when keyed rows move.
func TestBrowserPatchKeepsUserState(t *testing.T) {
	runPatchChecks(t, patchUserStateChecks)
}

const patchRollbackChecks = `
  let builds = 0;
  const panel = (key, signature, fail) => ({ key, signature, build() {
    builds += 1;
    if (fail === "throw") {
      throw new Error("build of " + key + " failed");
    }
    if (fail === "text") {
      return "not an element";
    }
    return el("section", { class: "panel" }, el("h2", null, key + " " + signature),
      el("div", { class: "panel-body" }, ["x", "y", "z"].map((k) => el("div", { "data-key": k, tabindex: "0" }, "row " + k))));
  } });
  const box = mount();
  const side = mount();
  const r = createRenderer(box);
  const rs = createRenderer(side);
  r.prepare([panel("a", "1"), panel("b", "1")]).commit();
  rs.prepare([panel("s", "1")]).commit();
  const pageOf = () => [nodesOf(box), nodesOf(side), box.outerHTML, side.outerHTML];
  const unchanged = (name, page) => {
    const now = pageOf();
    check(name + " leaves the page as it was", [same(now[0], page[0]), same(now[1], page[1]), now[2] === page[2], now[3] === page[3]],
      [true, true, true, true]);
  };
  let page = pageOf();

  check("a throwing build fails prepare", throws(() => r.prepare([panel("a", "2"), panel("b", "2", "throw")]))?.message, "build of b failed");
  unchanged("a throwing build", page);
  check("a build returning text", throws(() => r.prepare([panel("a", "1"), panel("t", "1", "text")])) instanceof TypeError, true);
  check("a build returning a node on the page", throws(() => r.prepare([{ key: "a", signature: "2", build: () => box.firstChild }])) instanceof TypeError, true);
  check("a repeated key", throws(() => r.prepare([panel("a", "1"), panel("a", "2")])) instanceof TypeError, true);
  check("a panel without build", throws(() => r.prepare([{ key: "a", signature: "2" }])) instanceof TypeError, true);
  unchanged("malformed panels", page);
  check("a throwing build in a group", throws(() => prepareAll([[r, [panel("a", "2"), panel("b", "1")]], [rs, [panel("s", "2", "throw")]]]))?.message,
    "build of s failed");
  unchanged("a throwing build in a group", page);

  builds = 0;
  prepareAll([[r, [panel("a", "2"), panel("b", "2")]], [rs, [panel("s", "2")]]]).commit();
  check("a later update builds and applies every panel", [builds, [...box.children].map(text), text(side.firstChild)], [3, ["a 2", "b 2"], "s 2"]);

  const y = box.children[0].querySelector("[data-key=y]");
  const x = box.children[1].querySelector("[data-key=x]").firstChild;
  const sel = document.getSelection();
  const userState = (name) => {
    check(name + ": focus and text selection", [document.activeElement === y, sel.anchorNode === x, sel.anchorOffset, sel.focusNode === x, sel.focusOffset],
      [true, true, 1, true, 3]);
  };
  y.focus();
  sel.setBaseAndExtent(x, 1, x, 3);
  page = pageOf();
  const { insertBefore, removeChild } = Node.prototype;
  for (let failAt = 1; ; failAt++) {
    builds = 0;
    const prepared = prepareAll([[r, [panel("b", "3"), panel("a", "3")]], [rs, [panel("s", "3")]]]);
    check("builds before commit " + failAt, builds, 3);
    let calls = 0;
    const counted = (op) => function (...args) {
      calls += 1;
      if (calls === failAt) {
        throw new Error("operation " + failAt);
      }
      return op.apply(this, args);
    };
    Node.prototype.insertBefore = counted(insertBefore);
    Node.prototype.removeChild = counted(removeChild);
    let failed;
    try {
      failed = throws(() => prepared.commit());
    } finally {
      Node.prototype.insertBefore = insertBefore;
      Node.prototype.removeChild = removeChild;
    }
    if (failed === null) {
      check("operations of the update", failAt > 3, true);
      break;
    }
    check("the commit failing at operation " + failAt + " rethrows", failed.message, "operation " + failAt);
    unchanged("the commit failing at operation " + failAt, page);
    userState("after the commit failing at operation " + failAt);
  }
  check("the update applies after the failures", [[...box.children].map(text), text(side.firstChild)], [["b 3", "a 3"], "s 3"]);
  userState("after the update");
`

// TestBrowserPatchRollsBack checks that a failing build leaves the page and
// the signatures as they were, and that a commit failing at any DOM
// operation puts every container and the user's state back.
func TestBrowserPatchRollsBack(t *testing.T) {
	runPatchChecks(t, patchRollbackChecks)
}
