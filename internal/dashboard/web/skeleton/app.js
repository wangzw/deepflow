// The page: it loads the views, follows the address and the stream, and
// renders the header and both slots as one update after each change.

import { ATTR } from "../lib/contract.js";
import { api } from "./api.js";
import { connect } from "./connection.js";
import { createContexts, createLocal } from "./ctx.js";
import { createFormats } from "./format.js";
import { headerPanels, statusWord } from "./header.js";
import { chooseLang, createTranslator } from "./i18n.js";
import { zh } from "./messages.js";
import { createParams } from "./params.js";
import { createRenderer, prepareAll } from "./patch.js";
import { applyEvent, initialState, withPage } from "./state.js";
import { startTicker } from "./ticker.js";
import { createServerClock, timeText } from "./timetext.js";
import { loadViews, viewParts } from "./views.js";

const ownVersion = document.querySelector('meta[name="page-version"]').content;
const slot = (id) => document.getElementById(id);
const renderers = { header: createRenderer(slot("header")), main: createRenderer(slot("main")), side: createRenderer(slot("side")) };
const local = createLocal();
const clock = createServerClock();
const views = await loadViews();
const params = createParams({ onChange: moved });
let state = initialState(params.get());
let lang;
let own;
let fmt;
let contexts;
let ctxs;
let said = "";
let queued = false;

function setLang(next) {
  lang = next;
  document.documentElement.lang = next === "zh" ? "zh-CN" : "en";
  const translator = createTranslator(next, zh);
  own = translator.own;
  fmt = createFormats(next);
  contexts = createContexts({
    lang, translator, fmt, now: clock.now, local, navigate: params.navigate, api, render: schedule, shared: contexts?.shared,
  });
  ctxs = new Map(views.filter((entry) => entry.view !== null).map((entry) => [entry.name, contexts.forView(entry.view)]));
  document.querySelector('a[href="#main"]').textContent = own("Skip to main content");
  Object.values(renderers).forEach((renderer) => renderer.clear());
  schedule();
}

function switchLang(next) {
  local.set("lang", next);
  setLang(next);
}

function schedule() {
  if (!queued) {
    queued = true;
    queueMicrotask(() => {
      queued = false;
      update();
    });
  }
}

function openOnConversation(address) {
  if (address.conversation !== null) {
    contexts.ui.set("chat.open", true);
  }
}

function moved(next) {
  openOnConversation(next);
  state = withPage(state, { params: { ...next, project: state.params.project } });
  connection.setParams(next);
  schedule();
}

function toggle() {
  const open = contexts.ui.get("chat.open", false) === true || params.get().conversation !== null;
  contexts.ui.set("chat.open", !open);
  if (open) {
    params.navigate({ conversation: null });
  }
}

// receive merges an event; a reply whose run has a live element on the page
// is appended there without an update.
function receive(event) {
  const held = state;
  const { state: next, mismatch } = applyEvent(held, event);
  if (mismatch) {
    return false;
  }
  state = next;
  if (event.event === "snapshot" || event.event === "update") {
    clock.sync(next.now);
  }
  if (event.event === "snapshot" && next.conversation?.gone) {
    contexts.ui.set("chat.open", true);
    params.replace({ conversation: null });
  }
  const live = event.event === "reply" && next !== held
    ? document.querySelector(`[${ATTR.liveRun}="${CSS.escape(event.data.run)}"]`)
    : null;
  if (live?.firstChild instanceof Text) {
    live.firstChild.appendData(event.data.text);
  } else if (next !== held) {
    schedule();
  }
  return true;
}

function update() {
  state = withPage(state, { connection: connection.state, disconnectedSince: connection.disconnectedSince });
  const address = params.get();
  const showSide = contexts.ui.get("chat.open", false) === true || address.conversation !== null;
  const h = {
    state,
    address,
    stale: state.pageVersion !== "" && state.pageVersion !== ownVersion,
    lang,
    t: own,
    number: fmt.number,
    ago: (node, pageMs) => timeText(node, new Date(pageMs + clock.now() - Date.now()).toISOString(), "ago",
      { now: clock.now, lang, fmt }),
    on: { navigate: params.navigate, lang: switchLang, toggle },
  };
  try {
    const parts = viewParts(views, state, { ctxOf: (name) => ctxs.get(name), own, showSide });
    const header = headerPanels({ ...h, tabs: parts.tabs, chat: { open: showSide, dot: parts.dot } });
    prepareAll([
      [renderers.header, header],
      [renderers.main, parts.main],
      ...(showSide ? [[renderers.side, parts.side]] : []),
    ]).commit();
  } catch (err) {
    console.error(`page: the update failed: ${err instanceof Error ? err.message : String(err)}`);
    return;
  }
  slot("side").hidden = !showSide;
  const pending = state.blocks.pending?.items.length ?? 0;
  document.title = pending > 0 ? `(${pending}) deepflow` : "deepflow";
  const word = statusWord(h);
  if (word !== said) {
    said = word;
    slot("live").textContent = word;
  }
}

setLang(chooseLang(local.get("lang"), navigator.language));
openOnConversation(params.get());
const connection = connect({ params: params.get(), onEvent: receive, onChange: schedule });
startTicker({ now: clock.now, lang: () => lang });
