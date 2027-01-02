// DOM helpers the current view's panel modules share, built on el, svg and
// insertServerHTML. UI state lives in ctx.ui under "now.open.<row key>" and
// "now.more.<list>"; a panel's signature must include what it reads there.
//
// Exports: nowPanel, panelRoot, timeMark, refNode, issueRef, itemLabel,
// sessionLabel, objectLabel, projectTag, icon, pill, isOpen, expander, shown,
// paged, talkButton, sentence, joined, serverHTML, columns.

import { ATTR, CLASS, signature } from "../../lib/contract.js";
import { el, insertServerHTML, svg } from "../../lib/dom.js";
import { projectName, projectTagsShown, talkText } from "./model.js";
import { OBJECT_KINDS, SESSION_KINDS, term, text } from "./vocab.js";

/** @typedef {import("../../lib/contract.js").Ctx} Ctx */
/** @typedef {import("../../lib/contract.js").Panel} Panel */

const LINK_PROTOCOLS = new Set(["http:", "https:"]);

const ICONS = {
  warn: "M8 1 15.5 14.5H.5ZM7.25 5.5v4.5h1.5V5.5ZM7.25 11.25v1.5h1.5v-1.5Z",
  critical: "M8 .5a7.5 7.5 0 1 1 0 15a7.5 7.5 0 1 1 0-15ZM7.25 4v5h1.5V4ZM7.25 10.5V12h1.5v-1.5Z",
};

const ARROW = "M6 3.5 10.5 8 6 12.5";

/**
 * A panel whose key is `now-<key>` and whose signature is the
 * {@link signature} of `parts`, which must cover everything `build` reads.
 *
 * @param {string} key
 * @param {*} parts
 * @param {() => Element} build
 * @returns {Panel}
 */
export function nowPanel(key, parts, build) {
  return { key: `now-${key}`, signature: signature(parts), build };
}

/**
 * The root of a panel: a `section` with `data-key="now-<key>"` whose head
 * holds an `h2` with `title`, the count when it is not null, and
 * `tabindex="-1"` and a focus key so a jump or the last "show more" press
 * can leave the focus on it, then `note`; the children follow the head.
 *
 * @param {Ctx} ctx
 * @param {string} key
 * @param {{title: string, count?: number|null, note?: *, className?: string|null}} head
 * @param {...*} children
 * @returns {HTMLElement}
 */
export function panelRoot(ctx, key, { title, count = null, note = null, className = null }, ...children) {
  return el("section", { class: [CLASS.panel, className], [ATTR.key]: `now-${key}` },
    el("div", { class: CLASS.panelHead },
      el("h2", { tabindex: "-1", [ATTR.focusKey]: `now.head.${key}` }, title, count === null ? null : [" ", el("span", null, ctx.fmt.number(count))]),
      note),
    ...children);
}

/**
 * A live time text of `iso` in `format` ("ago", "since" or "until"), with
 * the full time in its `title`.
 *
 * @param {Ctx} ctx
 * @param {string} iso
 * @param {"ago"|"since"|"until"} [format]
 * @returns {Element}
 */
export function timeMark(ctx, iso, format = "ago") {
  return ctx.time(el("time", { datetime: iso, title: ctx.fmt.dateTime(iso) }), iso, format);
}

/**
 * A Ref as a link with `rel="noopener noreferrer"` and `data-focus-key`
 * `focusKey` when its URL is http or https, otherwise as text.
 *
 * @param {{text: string, url: string}} ref
 * @param {string} focusKey
 * @returns {HTMLElement}
 */
export function refNode(ref, focusKey) {
  let link = false;
  try {
    link = LINK_PROTOCOLS.has(new URL(ref.url).protocol);
  } catch {
    link = false;
  }
  return link ? el("a", { href: ref.url, rel: "noopener noreferrer", [ATTR.focusKey]: focusKey }, ref.text) : el("span", null, ref.text);
}

function linkKey(scope, item) {
  return `now.link.${scope}.${item.project}.${item.id}`;
}

/**
 * The issue of an item label or unit as {@link refNode}, or `#<id>` as text
 * without an issue. `scope` names where it sits, so that its link's focus
 * key is unique on the page.
 *
 * @param {{id: string, project: string, issue: {text: string, url: string}|null}} item
 * @param {string} scope
 * @returns {HTMLElement|string}
 */
export function issueRef(item, scope) {
  return item.issue === null
    ? `#${item.id}`
    : refNode({ text: item.issue.text === "" ? `#${item.id}` : item.issue.text, url: item.issue.url }, linkKey(scope, item));
}

/**
 * An item label or unit: its {@link issueRef}, then its title as text.
 *
 * @param {{id: string, project: string, issue: {text: string, url: string}|null, title: string}} item
 * @param {string} scope As for {@link issueRef}.
 * @returns {HTMLElement}
 */
export function itemLabel(item, scope) {
  return el("span", { class: "now-item" }, issueRef(item, scope), item.title === "" ? null : [" ", item.title]);
}

/**
 * A session label: the translated session kind, then its item label or,
 * without an item, its id.
 *
 * @param {Ctx} ctx
 * @param {{id: string, kind: string, item: object|null}} session
 * @param {string} scope As for {@link itemLabel}.
 * @returns {HTMLElement}
 */
export function sessionLabel(ctx, session, scope) {
  return el("span", { class: "now-session" }, term(ctx, SESSION_KINDS, session.kind), " ",
    session.item === null ? session.id : itemLabel(session.item, scope));
}

/**
 * An object label: its title as text; without a title, the translated kind
 * followed by its item label, its session label or its identifier.
 *
 * @param {Ctx} ctx
 * @param {object} object An ObjectLabel.
 * @param {string} scope As for {@link itemLabel}.
 * @returns {HTMLElement}
 */
export function objectLabel(ctx, object, scope) {
  if (object.title !== "") {
    return el("span", { class: "now-object" }, object.title);
  }
  let owner = object.id === "" ? null : object.id;
  if (object.item !== null) {
    owner = itemLabel(object.item, scope);
  } else if (object.session !== null) {
    owner = sessionLabel(ctx, object.session, scope);
  }
  return el("span", { class: "now-object" }, term(ctx, OBJECT_KINDS, object.kind), owner === null ? null : [" ", owner]);
}

/**
 * A tag with the name of project `id`, or null when rows carry no project
 * tag (see projectTagsShown in model.js).
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {string} id
 * @returns {HTMLElement|null}
 */
export function projectTag(state, id) {
  return projectTagsShown(state) ? el("span", { class: CLASS.tag }, projectName(state, id)) : null;
}

/**
 * The hidden-from-readers icon a warning or critical mark opens with: a
 * triangle or a circle with an exclamation mark; a text always goes with it.
 *
 * @param {"warn"|"critical"} tone
 * @returns {SVGElement}
 */
export function icon(tone) {
  return svg("svg", { class: "now-icon", viewBox: "0 0 16 16", width: 12, height: 12, "aria-hidden": "true" },
    svg("path", { d: ICONS[tone], fill: "currentColor", "fill-rule": "evenodd" }));
}

/**
 * A status pill with `text`: with a tone, the tone's class and icon; with a
 * stage, the stage's class for the dot's colour.
 *
 * @param {string} text
 * @param {{tone?: "warn"|"critical"|null, stage?: string|null}} [options]
 * @returns {HTMLElement}
 */
export function pill(text, { tone = null, stage = null } = {}) {
  return el("span", { class: [CLASS.pill, tone === null ? null : `pill-${tone}`, stage === null ? null : `stage-${stage}`] },
    tone === null ? null : icon(tone), text);
}

function openKey(key) {
  return `now.open.${key}`;
}

/**
 * Whether the row `key` is expanded.
 *
 * @param {Ctx} ctx
 * @param {string} key
 * @returns {boolean}
 */
export function isOpen(ctx, key) {
  return ctx.ui.get(openKey(key), false) === true;
}

/**
 * A button that expands or folds the row `key`: it carries `aria-expanded`
 * and `data-focus-key`, opens with an arrow, and its children name it. A
 * click only toggles the row's state in ctx.ui.
 *
 * @param {Ctx} ctx
 * @param {string} key
 * @param {...*} children
 * @returns {HTMLElement}
 */
export function expander(ctx, key, ...children) {
  return el("button", {
    type: "button",
    class: "now-expander",
    "aria-expanded": isOpen(ctx, key) ? "true" : "false",
    [ATTR.focusKey]: openKey(key),
    on: { click: () => ctx.ui.set(openKey(key), !isOpen(ctx, key)) },
  },
  svg("svg", { class: "now-arrow", viewBox: "0 0 16 16", width: 12, height: 12, "aria-hidden": "true" },
    svg("path", { d: ARROW, fill: "none", stroke: "currentColor", "stroke-width": 2 })),
  ...children);
}

function moreKey(list) {
  return `now.more.${list}`;
}

/**
 * How many entries of `list` are shown: `first`, or more after "show more".
 *
 * @param {Ctx} ctx
 * @param {string} list
 * @param {number} first
 * @returns {number}
 */
export function shown(ctx, list, first) {
  const n = ctx.ui.get(moreKey(list), first);
  return Number.isInteger(n) ? Math.max(first, n) : first;
}

// The button goes with the press that shows the last entries: the focus moves
// first to the last keyed element above it, at least the panel heading, which
// the rebuilt panel keeps.
function handOverFocus(button) {
  const keyed = button.closest("section").querySelectorAll(`[${ATTR.focusKey}]`);
  [...keyed].filter((c) => c !== button).at(-1)?.focus({ preventScroll: true });
}

/**
 * The shown part of `entries` and, when some remain, a "Show N more" button
 * that raises the shown count of `list` by `step`; `more` is null otherwise.
 * The press that removes the button first moves the focus to the last
 * keyed control of the panel.
 *
 * @template T
 * @param {Ctx} ctx
 * @param {string} list
 * @param {T[]} entries
 * @param {number} first
 * @param {number} step
 * @returns {{entries: T[], more: HTMLElement|null}}
 */
export function paged(ctx, list, entries, first, step) {
  const n = shown(ctx, list, first);
  const rest = entries.length - n;
  const more = rest <= 0 ? null : el("button", {
    type: "button",
    class: CLASS.more,
    [ATTR.focusKey]: moreKey(list),
    on: {
      click: (event) => {
        const now = shown(ctx, list, first);
        if (entries.length - now <= step) {
          handOverFocus(event.currentTarget);
        }
        ctx.ui.set(moreKey(list), now + step);
      },
    },
  }, ctx.t("Show {n} more", { n: ctx.fmt.number(Math.min(step, rest)) }));
  return { entries: entries.slice(0, n), more };
}

/**
 * A "Talk about it" button that passes talkText (model.js) of a unit,
 * pending item or anomaly to ctx.talk.
 *
 * @param {Ctx} ctx
 * @param {"unit"|"pending"|"anomaly"} kind
 * @param {object} value
 * @returns {HTMLElement}
 */
export function talkButton(ctx, kind, value) {
  const id = kind === "anomaly" ? value.key : kind === "unit" ? `${value.project}.${value.id}` : value.id;
  return el("button", {
    type: "button",
    class: "now-talk",
    [ATTR.focusKey]: `now.talk.${kind}.${id}`,
    on: { click: () => ctx.talk(talkText(ctx, kind, value)) },
  }, ctx.t("Talk about it"));
}

/**
 * The text `key` in the page's language with each `{name}` placeholder
 * replaced by `parts[name]`, a string or a node, so that the words and
 * punctuation between the parts come from the message table.
 *
 * @param {Ctx} ctx
 * @param {string} key
 * @param {Object<string, *>} parts
 * @returns {Array<*>}
 */
export function sentence(ctx, key, parts) {
  const marks = Object.fromEntries(Object.keys(parts).map((name) => [name, `{${name}}`]));
  return ctx.t(key, marks).split(/\{(\w+)\}/).map((s, i) => (i % 2 === 0 ? s : parts[s]));
}

/**
 * `parts`, strings or nodes, joined as a list in the page's language, or
 * null when there is none.
 *
 * @param {Ctx} ctx
 * @param {Array<*>} parts
 * @returns {*}
 */
export function joined(ctx, parts) {
  return parts.length === 0 ? null : parts.reduce((list, item) => sentence(ctx, text("{list}, {item}"), { list, item }));
}

/**
 * A `div` of class `className` holding server HTML through
 * insertServerHTML, or null when `html` is empty. Its links get the focus
 * keys `now.html.<scope>.<n>.<href>`, `<n>` numbering the links with the
 * same address from 1, so `scope` must be unique on the page.
 *
 * @param {string} html
 * @param {string} scope
 * @param {string} [className]
 * @returns {HTMLElement|null}
 */
export function serverHTML(html, scope, className = "now-html") {
  if (html === "") {
    return null;
  }
  const box = insertServerHTML(el("div", { class: className }), html);
  const seen = new Map();
  for (const a of box.querySelectorAll("a")) {
    const href = a.getAttribute("href");
    seen.set(href, (seen.get(href) ?? 0) + 1);
    a.setAttribute(ATTR.focusKey, `now.html.${scope}.${seen.get(href)}.${href}`);
  }
  return box;
}

/**
 * One panel `now-<key>` holding the panels of `left` and `right` in two
 * keyed columns; its signature is that of the children's keys and
 * signatures.
 *
 * @param {string} key
 * @param {Panel[]} left
 * @param {Panel[]} right
 * @returns {Panel}
 */
export function columns(key, left, right) {
  const part = (panels) => panels.map((p) => [p.key, p.signature]);
  const side = (name, panels) =>
    el("div", { class: ["now-column", `now-column-${name}`], [ATTR.key]: name }, panels.map((p) => p.build()));
  return nowPanel(key, [part(left), part(right)], () =>
    el("div", { class: "now-columns", [ATTR.key]: `now-${key}` }, side("left", left), side("right", right)));
}
