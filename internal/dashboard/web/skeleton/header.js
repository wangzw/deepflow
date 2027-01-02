// The page header as panels of the renderer: the name, the project switch,
// the view tabs, the connection state, the language switch and the
// conversation button. Event handlers read the page's current values through
// HeaderInput.on, because an unchanged header keeps its committed nodes.

import { ATTR, signature } from "../lib/contract.js";
import { el, svg } from "../lib/dom.js";

const STATES = { connecting: "Connecting", live: "Live", disconnected: "Disconnected", away: "Away" };
const LANGS = [["zh", "中文", "zh-CN"], ["en", "English", "en"]];
const MARK = "\u0000";
const ICONS = {
  warn: "M8 1 15.5 14.5H.5ZM7.25 5.5v4.5h1.5V5.5ZM7.25 11.25v1.5h1.5v-1.5Z",
  critical: "M8 .5a7.5 7.5 0 1 1 0 15a7.5 7.5 0 1 1 0-15ZM7.25 4v5h1.5V4ZM7.25 10.5V12h1.5v-1.5Z",
};

// icon draws the mark a warning or critical pill opens with: a triangle or a
// circle with an exclamation mark cut out.
function icon(tone) {
  return svg("svg", { viewBox: "0 0 16 16", width: 12, height: 12, "aria-hidden": "true" },
    svg("path", { d: ICONS[tone], fill: "currentColor", "fill-rule": "evenodd" }));
}

/**
 * @typedef {object} HeaderInput
 * @property {import("../lib/contract.js").State} state
 * @property {import("../lib/contract.js").State["params"]} address The address's parameters.
 * @property {boolean} stale The server's page version is not the page's own.
 * @property {"zh"|"en"} lang
 * @property {(text: string, params?: object) => string} t The skeleton's texts.
 * @property {(n: number) => string} number
 * @property {(node: Element, pageMs: number) => Element} ago Makes node an "ago" time text
 *   for a time of the page's own clock.
 * @property {Array<{name: string, label: string, badge: import("../lib/contract.js").Badge|null}>} tabs
 * @property {{open: boolean, dot: boolean}} chat
 * @property {{navigate: (params: object) => void, lang: (lang: string) => void, toggle: () => void}} on
 */

/**
 * The connection state as the header writes it and the live region
 * announces it: the reload link's text while live on a stale page.
 *
 * @param {HeaderInput} h
 * @returns {string}
 */
export function statusWord(h) {
  const { connection } = h.state;
  return h.t(connection === "live" && h.stale ? "The page has been updated. Click to reload." : STATES[connection]);
}

function href(address, changes) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries({ ...address, ...changes })) {
    if (value !== null) {
      query.set(key, value);
    }
  }
  return `?${query}`;
}

function go(h, changes) {
  return (event) => {
    if (event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) {
      event.preventDefault();
      h.on.navigate(changes);
    }
  };
}

function badge(b, number) {
  if (b === null) {
    return null;
  }
  return [
    b.count === null ? null : el("span", { class: b.tone === null ? null : ["pill", `pill-${b.tone}`] },
      b.tone === null ? null : icon(b.tone), number(b.count)),
    b.dot ? el("span", { "aria-hidden": "true" }) : null,
  ];
}

function projects(h, list) {
  const current = h.address.project;
  const label = h.t("Project");
  if (list.length === 1) {
    return el("span", { role: "group", "aria-label": label, title: list[0].name }, list[0].name);
  }
  const all = [{ id: null, name: h.t("All projects") }, ...list];
  const links = list.length > 4 ? null : el("ul", null, all.map((p) => el("li", null,
    el("a", {
      href: href(h.address, { project: p.id }),
      "aria-current": p.id === current ? "true" : null,
      title: p.name,
      [ATTR.focusKey]: `project:${p.id ?? ""}`,
      on: { click: go(h, { project: p.id }) },
    }, p.name))));
  const select = el("select", {
    "aria-label": label,
    title: (all.find((p) => p.id === current) ?? all[0]).name,
    [ATTR.focusKey]: "project",
    on: { change: (event) => h.on.navigate({ project: event.target.value === "" ? null : event.target.value }) },
  }, all.map((p) => el("option", { value: p.id ?? "", selected: p.id === current }, p.name)));
  return el("span", { role: "group", "aria-label": label }, links, select);
}

function status(h) {
  const { connection, disconnectedSince, today } = h.state;
  const word = statusWord(h);
  if (connection === "live" && h.stale) {
    return el("a", { href: "", title: word }, word);
  }
  if (connection !== "disconnected" || today === "") {
    return el("span", { title: word }, word);
  }
  const [before, after] = h.t("Cannot reach the service; the content is from {ago}", { ago: MARK }).split(MARK);
  const ago = h.ago(el("span"), disconnectedSince);
  // The ticker rewrites the time's text but not this title, so the title
  // takes the full time from the time's own title.
  return el("span", { class: ["pill", "pill-warn"] }, icon("warn"),
    el("span", { title: before + ago.title + after }, before, ago, after));
}

/**
 * The header's panels. With no registered project there is no project
 * switch; with one it is the project's name; with up to four it holds links
 * and a select, of which the style sheet shows one by the header's width;
 * with more it is the select.
 *
 * @param {HeaderInput} h
 * @returns {import("../lib/contract.js").Panel[]}
 */
export function headerPanels(h) {
  const list = h.state.blocks.projects?.projects ?? [];
  const { connection, disconnectedSince, today } = h.state;
  const panels = [{ key: "name", signature: "", build: () => el("strong", null, "deepflow") }];
  if (list.length > 0) {
    panels.push({ key: "projects", signature: signature([h.lang, list, h.address]), build: () => projects(h, list) });
  }
  panels.push(
    {
      key: "views",
      signature: signature([h.lang, h.tabs, h.address]),
      build: () => el("span", { role: "navigation", "aria-label": h.t("Views") }, h.tabs.map((tab) => el("a", {
        href: href(h.address, { view: tab.name }),
        "aria-current": tab.name === h.address.view ? "page" : null,
        [ATTR.focusKey]: `view:${tab.name}`,
        on: { click: go(h, { view: tab.name }) },
      }, tab.label, badge(tab.badge, h.number)))),
    },
    {
      key: "status",
      signature: signature([h.lang, h.stale, connection, disconnectedSince, today === ""]),
      build: () => status(h),
    },
    {
      key: "lang",
      signature: h.lang,
      build: () => el("span", { class: "segmented", role: "group", "aria-label": h.t("Language") },
        LANGS.map(([lang, name, tag]) => el("button", {
          type: "button",
          lang: tag,
          "aria-pressed": lang === h.lang ? "true" : "false",
          [ATTR.focusKey]: `lang:${lang}`,
          on: { click: () => h.on.lang(lang) },
        }, name))),
    },
    {
      key: "chat",
      signature: signature([h.lang, h.chat]),
      build: () => el("button", {
        type: "button",
        "aria-expanded": h.chat.open ? "true" : "false",
        "aria-controls": "side",
        "aria-label": h.chat.dot ? h.t("Conversation (unread replies)") : null,
        title: h.t(h.chat.open ? "Close the conversation" : "Open the conversation"),
        [ATTR.focusKey]: "chat",
        on: { click: () => h.on.toggle() },
      }, h.t("Conversation"), h.chat.dot ? el("span", { "aria-hidden": "true" }) : null),
    },
  );
  return panels;
}
