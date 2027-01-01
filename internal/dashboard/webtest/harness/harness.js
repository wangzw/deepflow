// A fake page skeleton for browser tests of view modules. It mounts the view
// named by the address parameter "view" on the snapshot fixture named by
// "fixture", rebuilds every panel on each change, and records what the view
// asks of ctx. webtest.Page drives it through globalThis.__webtest.

import { ATTR, TIME_FORMATS, checkView } from "../web/lib/contract.js";

const query = new URLSearchParams(location.search);
const lang = query.get("lang") === "zh" ? "zh" : "en";
const locale = lang === "zh" ? "zh-CN" : "en-US";
const API_OPS = ["create", "earlier", "say", "discard"];
const NO_ANSWER = Object.freeze({ ok: false, status: 0, problem: null });

const record = {
  ready: false,
  error: null,
  calls: [],
  apply,
  setAPI,
};
globalThis.__webtest = record;

let view = null;
let state = null;
let renderQueued = false;
const uiValues = new Map();
const localValues = new Map();
const apiResults = new Map();

function message(err) {
  return err instanceof Error ? err.message : String(err);
}

function deepFreeze(value) {
  if (value !== null && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const member of Object.values(value)) {
      deepFreeze(member);
    }
  }
  return value;
}

function recordCall(name, args) {
  record.calls.push({ name, args: JSON.parse(JSON.stringify(args)) });
}

function fill(template, params) {
  return template.replace(/\{(\w+)\}/g, (whole, name) =>
    params && Object.hasOwn(params, name) ? String(params[name]) : whole);
}

// A text missing from the Chinese table is reported, so a view test in "zh"
// finds untranslated UI strings.
function t(text, params) {
  let template = text;
  if (lang === "zh") {
    if (Object.hasOwn(view.messages.zh, text)) {
      template = view.messages.zh[text];
    } else {
      console.error(`harness: no Chinese text for ${JSON.stringify(text)}`);
    }
  }
  return fill(template, params);
}

function duration(ms) {
  const seconds = Math.round(ms / 1000);
  if (seconds < 60) {
    return `${seconds}s`;
  }
  const minutes = Math.floor(seconds / 60);
  if (minutes < 60) {
    return `${minutes}m`;
  }
  const hours = Math.floor(minutes / 60);
  if (hours < 24) {
    return `${hours}h ${minutes % 60}m`;
  }
  return `${Math.floor(hours / 24)}d ${hours % 24}h`;
}

const numberFormat = new Intl.NumberFormat(locale);
const tokenFormat = new Intl.NumberFormat(locale, { notation: "compact", maximumFractionDigits: 1 });
const costFormat = new Intl.NumberFormat(locale, { style: "currency", currency: "USD" });
const dateTimeFormat = new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeStyle: "short", timeZone: "UTC" });

const fmt = Object.freeze({
  number: (n) => numberFormat.format(n),
  tokens: (n) => tokenFormat.format(n),
  cost: (microUSD) => costFormat.format(microUSD / 1e6),
  duration,
  dateTime: (iso) => dateTimeFormat.format(new Date(iso)),
  date: (day) => day,
});

const RELATIVE = {
  en: { ago: "{d} ago", since: "for {d}", until: "in {d}" },
  zh: { ago: "{d}前", since: "已 {d}", until: "{d}后" },
};

function time(node, iso, format) {
  if (!TIME_FORMATS.includes(format)) {
    throw new Error(`ctx.time: unknown format ${JSON.stringify(format)}`);
  }
  node.setAttribute(ATTR.time, iso);
  node.setAttribute(ATTR.timeFormat, format);
  node.textContent = fill(RELATIVE[lang][format], { d: duration(Math.abs(Date.parse(iso) - state.now)) });
  return node;
}

function scheduleRender() {
  if (renderQueued) {
    return;
  }
  renderQueued = true;
  queueMicrotask(() => {
    renderQueued = false;
    try {
      render();
    } catch (err) {
      console.error(`harness: render failed: ${message(err)}`);
    }
  });
}

function apiCall(op) {
  return (...args) => {
    recordCall(`api.${op}`, args);
    return Promise.resolve(structuredClone(apiResults.get(op) ?? NO_ANSWER));
  };
}

const ctx = Object.freeze({
  lang,
  t,
  fmt,
  now: () => state.now,
  time,
  ui: Object.freeze({
    get: (key, fallback) => (uiValues.has(key) ? uiValues.get(key) : fallback),
    set: (key, value) => {
      recordCall("ui.set", [key, value]);
      uiValues.set(key, value);
      scheduleRender();
    },
  }),
  local: Object.freeze({
    get: (key) => localValues.get(key),
    set: (key, value) => {
      recordCall("local.set", [key, value]);
      localValues.set(key, value);
    },
  }),
  navigate: (params) => recordCall("navigate", [params]),
  talk: (text) => recordCall("talk", [text]),
  api: Object.freeze(Object.fromEntries(API_OPS.map((op) => [op, apiCall(op)]))),
});

function checkPanels(panels) {
  if (!Array.isArray(panels)) {
    throw new Error("panels() must return an array");
  }
  const keys = new Set();
  for (const panel of panels) {
    if (panel === null || typeof panel !== "object" || typeof panel.key !== "string" || panel.key === "") {
      throw new Error("a panel must have a non-empty string key");
    }
    if (keys.has(panel.key)) {
      throw new Error(`panel key ${JSON.stringify(panel.key)} is repeated`);
    }
    keys.add(panel.key);
    if (typeof panel.signature !== "string" || typeof panel.build !== "function") {
      throw new Error(`panel ${JSON.stringify(panel.key)} must have a string signature and a build function`);
    }
  }
}

function checkBadge(badge) {
  if (badge === null) {
    return;
  }
  const ok = typeof badge === "object" &&
    (badge.count === null || typeof badge.count === "number") &&
    [null, "warn", "critical"].includes(badge.tone) &&
    typeof badge.dot === "boolean";
  if (!ok) {
    throw new Error("badge() must return null or {count, tone, dot}");
  }
}

function showBadge(badge) {
  const node = document.getElementById("harness-badge");
  node.textContent = badge === null || badge.count === null ? "" : String(badge.count);
  node.setAttribute("data-tone", badge === null || badge.tone === null ? "" : badge.tone);
  node.setAttribute("data-dot", badge !== null && badge.dot ? "true" : "false");
}

// Everything is built before the document changes, so a failing build leaves
// the previous panels in place.
function render() {
  const panels = view.panels(state, ctx);
  checkPanels(panels);
  const built = panels.map((panel) => {
    const node = panel.build();
    if (!(node instanceof Element)) {
      throw new Error(`panel ${JSON.stringify(panel.key)}: build() must return an Element`);
    }
    return node;
  });
  const badge = view.badge(state, ctx);
  checkBadge(badge);
  document.getElementById("harness-label").textContent = t(view.label);
  showBadge(badge);
  document.getElementById("harness-view").replaceChildren(...built);
}

function fromSnapshot(data) {
  return {
    now: Date.parse(data.now),
    today: data.today,
    pageVersion: data.page_version,
    connection: "live",
    disconnectedSince: null,
    params: {
      project: data.project === "" ? null : data.project,
      view: view.name,
      layout: null,
      conversation: data.conversation === null ? null : data.conversation.id,
    },
    blocks: data.blocks,
    conversation: data.conversation,
  };
}

function withEntry(conv, data) {
  if (conv === null || conv.id !== data.conversation) {
    return conv;
  }
  const entries = conv.entries.filter((entry) => entry.no !== data.entry.no).concat([data.entry]);
  entries.sort((a, b) => a.no - b.no);
  const ended = data.entry.kind === "reply" && conv.live !== null && data.entry.reply.run === conv.live.run;
  return { ...conv, entries, live: ended ? null : conv.live };
}

function withReply(conv, data) {
  if (conv === null || conv.id !== data.conversation) {
    return conv;
  }
  const live = conv.live !== null && conv.live.run === data.run ? conv.live : { run: data.run, from: 0, text: "" };
  const length = live.from + live.text.length;
  if (data.from !== length) {
    throw new Error(`reply of ${data.run} starts at ${data.from}, the page holds ${length}`);
  }
  return { ...conv, live: { run: live.run, from: live.from, text: live.text + data.text } };
}

function nextState(event) {
  const data = event.data;
  switch (event.event) {
    case "snapshot":
      return fromSnapshot(data);
    case "update":
      return { ...state, now: Date.parse(data.now), today: data.today, blocks: { ...state.blocks, ...data.blocks } };
    case "message":
      return { ...state, conversation: withEntry(state.conversation, data) };
    case "reply":
      return { ...state, conversation: withReply(state.conversation, data) };
    case "ping":
      return state;
    default:
      throw new Error(`unknown event ${JSON.stringify(event.event)}`);
  }
}

async function loadEvent(path) {
  const response = await fetch(new URL(path, location.href));
  if (!response.ok) {
    throw new Error(`fixture ${path}: HTTP ${response.status}`);
  }
  return response.json();
}

// apply loads the event fixture at path and applies it; on failure the state
// and the panels stay as they were.
async function apply(path) {
  const next = deepFreeze(nextState(await loadEvent(path)));
  const previous = state;
  state = next;
  try {
    render();
  } catch (err) {
    state = previous;
    throw err;
  }
}

function setAPI(op, result) {
  if (!API_OPS.includes(op)) {
    throw new Error(`setAPI: unknown operation ${JSON.stringify(op)}`);
  }
  apiResults.set(op, deepFreeze(structuredClone(result)));
}

async function mount() {
  document.documentElement.lang = locale;
  const module = await import(new URL(query.get("view"), location.href).href);
  view = checkView(module.default);
  for (const path of view.styles) {
    const link = document.createElement("link");
    link.rel = "stylesheet";
    link.href = new URL(`../web/${path}`, import.meta.url).href;
    document.head.append(link);
  }
  const first = await loadEvent(query.get("fixture"));
  if (first.event !== "snapshot") {
    throw new Error(`fixture ${query.get("fixture")} is a ${first.event} event, not a snapshot`);
  }
  state = deepFreeze(fromSnapshot(first.data));
  render();
}

mount().then(
  () => {
    record.ready = true;
  },
  (err) => {
    record.error = message(err);
  },
);
