// Time texts: text relative to the estimated server time that the ticker
// refreshes, with the full time in the hover title.

import { ATTR, TIME_FORMATS } from "../lib/contract.js";
import { duration } from "./format.js";
import { fill } from "./i18n.js";

const RELATIVE = {
  en: { ago: "{d} ago", since: "for {d}", until: "in {d}" },
  zh: { ago: "{d}前", since: "已过 {d}", until: "{d}后" },
};

/**
 * The server's clock as the page estimates it: the server time of the last
 * event plus the time that has passed on the page since.
 *
 * @returns {{sync: (serverMs: number) => void, now: () => number}} `now`
 *   is the page's own time until the first `sync`.
 */
export function createServerClock() {
  let base = null;
  return Object.freeze({
    sync(serverMs) {
      base = { server: serverMs, local: performance.now() };
    },
    now: () => (base === null ? Date.now() : Math.floor(base.server + performance.now() - base.local)),
  });
}

/**
 * The text of a time: "ago" counts from `iso` to `now`, "since" likewise
 * ("for 3 min"), "until" from `now` to `iso`; a time on the wrong side of
 * `now` counts as zero.
 *
 * @param {string} iso
 * @param {"ago"|"since"|"until"} format
 * @param {number} now ms since the epoch.
 * @param {"zh"|"en"} lang
 * @returns {string}
 */
export function relativeText(iso, format, now, lang) {
  const at = Date.parse(iso);
  const ms = format === "until" ? at - now : now - at;
  return fill(RELATIVE[lang][format], { d: duration(ms, lang) });
}

/**
 * Implements Ctx.time: marks `node` with `data-time` and `data-time-format`
 * and sets its text and its `title`.
 *
 * @param {Element} node
 * @param {string} iso
 * @param {string} format
 * @param {{now: () => number, lang: "zh"|"en", fmt: import("../lib/contract.js").Ctx["fmt"]}} env
 * @returns {Element} `node`
 */
export function timeText(node, iso, format, env) {
  if (!TIME_FORMATS.includes(format)) {
    throw new Error(`ctx.time: unknown format ${JSON.stringify(format)}`);
  }
  node.setAttribute(ATTR.time, iso);
  node.setAttribute(ATTR.timeFormat, format);
  node.setAttribute("title", env.fmt.dateTime(iso));
  node.textContent = relativeText(iso, format, env.now(), env.lang);
  return node;
}

/**
 * Sets the text of every element under `root` marked by {@link timeText} to
 * what it reads at `now`, leaving those that already read so untouched.
 *
 * @param {ParentNode} root
 * @param {number} now
 * @param {"zh"|"en"} lang
 */
export function refreshTimeTexts(root, now, lang) {
  for (const node of root.querySelectorAll(`[${ATTR.time}]`)) {
    const format = node.getAttribute(ATTR.timeFormat);
    if (!TIME_FORMATS.includes(format)) {
      continue;
    }
    const text = relativeText(node.getAttribute(ATTR.time), format, now, lang);
    if (node.textContent !== text) {
      node.textContent = text;
    }
  }
}
