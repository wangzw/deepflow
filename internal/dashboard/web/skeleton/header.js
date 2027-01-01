// The page header as panels of the renderer: the name, the project switch,
// the view tabs, the connection state, the language switch and the
// conversation button. Event handlers read the page's current values through
// HeaderInput.on, because an unchanged header keeps its committed nodes.

import { ATTR, signature } from "../lib/contract.js";
import { el } from "../lib/dom.js";

const STATES = { connecting: "Connecting", live: "Live", disconnected: "Disconnected", away: "Away" };
const LANGS = [["zh", "中文", "zh-CN"], ["en", "English", "en"]];
const MARK = "\u0000";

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
    b.count === null ? null : el("span", { class: b.tone === null ? null : ["pill", `pill-${b.tone}`] }, number(b.count)),
    b.dot ? el("span", { "aria-hidden": "true" }) : null,
  ];
}

function projects(h, list) {
  const current = h.address.project;
  const label = h.t("Project");
  if (list.length === 1) {
    return el("span", { role: "group", "aria-label": label }, list[0].name);
  }
  const all = [{ id: null, name: h.t("All projects") }, ...list];
  const links = list.length > 4 ? null : el("ul", null, all.map((p) => el("li", null,
    el("a", {
      href: href(h.address, { project: p.id }),
      "aria-current": p.id === current ? "true" : null,
      [ATTR.focusKey]: `project:${p.id ?? ""}`,
      on: { click: go(h, { project: p.id }) },
    }, p.name))));
  const select = el("select", {
    "aria-label": label,
    [ATTR.focusKey]: "project",
    on: { change: (event) => h.on.navigate({ project: event.target.value === "" ? null : event.target.value }) },
  }, all.map((p) => el("option", { value: p.id ?? "", selected: p.id === current }, p.name)));
  return el("span", { role: "group", "aria-label": label }, links, select);
}

function status(h) {
  const { connection, disconnectedSince, today } = h.state;
  const word = statusWord(h);
  if (connection === "live" && h.stale) {
    return el("a", { href: "" }, word);
  }
  if (connection !== "disconnected" || today === "") {
    return el("span", null, word);
  }
  const [before, after] = h.t("Cannot reach the service; the content is from {ago}", { ago: MARK }).split(MARK);
  return el("span", { class: ["pill", "pill-warn"] },
    el("span", null, before, h.ago(el("span"), disconnectedSince), after));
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
        title: h.t(h.chat.open ? "Close the conversation" : "Open the conversation"),
        [ATTR.focusKey]: "chat",
        on: { click: () => h.on.toggle() },
      }, h.t("Conversation"), h.chat.dot ? el("span", { "aria-hidden": "true" }) : null),
    },
  );
  return panels;
}
