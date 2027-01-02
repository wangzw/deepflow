// Helpers the panels of the usage view share: category names, the measures,
// percentages and links to the code hosting platform.

import { ATTR } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";

/** English names of the usage categories, in the block's order. */
export const CATEGORY_NAMES = Object.freeze({
  implementation: "Implementation",
  review: "Review",
  architect: "Architect",
  coordination: "Coordination",
});

/** The measures the category shares and the chart follow; tokens first. */
export const METRICS = Object.freeze(["tokens", "cost"]);

/** Chinese texts of this module. */
export const MESSAGES = Object.freeze({
  "Implementation": "实施",
  "Review": "评审",
  "Architect": "architect",
  "Coordination": "协调",
});

const LINK_PROTOCOLS = new Set(["http:", "https:"]);

const percentFormats = new Map();

/**
 * Returns the translated name of a category, or the value as received when
 * the view does not know it.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {string} category
 * @returns {string}
 */
export function categoryName(ctx, category) {
  return Object.hasOwn(CATEGORY_NAMES, category) ? ctx.t(CATEGORY_NAMES[category]) : String(category);
}

/**
 * Returns the sum of the four kinds of tokens.
 *
 * @param {{input: number, output: number, cache_read: number, cache_write: number}} tokens
 * @returns {number}
 */
export function tokenSum(tokens) {
  return tokens.input + tokens.output + tokens.cache_read + tokens.cache_write;
}

/**
 * Returns a usage in the measure: the token sum, or the estimated cost in
 * micro-USD.
 *
 * @param {{tokens: object, cost_micro_usd: number}} usage
 * @param {"tokens"|"cost"} metric
 * @returns {number}
 */
export function measureOf(usage, metric) {
  return metric === "cost" ? usage.cost_micro_usd : tokenSum(usage.tokens);
}

/**
 * Formats a fraction from 0 to 1 as a percentage in the page's language.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {number} fraction
 * @returns {string}
 */
export function percent(ctx, fraction) {
  let format = percentFormats.get(ctx.lang);
  if (format === undefined) {
    format = new Intl.NumberFormat(ctx.lang === "zh" ? "zh-CN" : "en-US", { style: "percent", maximumFractionDigits: 1 });
    percentFormats.set(ctx.lang, format);
  }
  return format.format(fraction);
}

/**
 * Returns a link to a platform object when its URL is absolute http or https,
 * its text otherwise, and nothing when there is no reference. `focusKey` is
 * the link's `data-focus-key`.
 *
 * @param {{text: string, url: string}|null} ref
 * @param {string} focusKey
 * @returns {HTMLElement|string|null}
 */
export function refLink(ref, focusKey) {
  if (ref === null) {
    return null;
  }
  let url = null;
  try {
    url = new URL(ref.url);
  } catch {
    url = null;
  }
  return url !== null && LINK_PROTOCOLS.has(url.protocol)
    ? el("a", { href: url.href, rel: "noopener noreferrer", [ATTR.focusKey]: focusKey }, ref.text)
    : ref.text;
}

/**
 * Returns the table in a box that scrolls sideways when the container is
 * narrower than the table; it takes the keyboard focus so the scrolling
 * works without a mouse. Its focus key is `usage.scroll.<key>`, so each box
 * on the page needs its own key.
 *
 * @param {HTMLElement} table
 * @param {string} label The name of the region.
 * @param {string} key The same in every language.
 * @returns {HTMLElement}
 */
export function scrollBox(table, label, key) {
  return el("div", { class: "usage-scroll", role: "region", tabindex: "0", "aria-label": label, [ATTR.focusKey]: `usage.scroll.${key}` }, table);
}

/**
 * Returns the four figure cells of a usage: tokens with the exact number in
 * the title, cost, runs and duration.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} usage
 * @returns {HTMLElement[]}
 */
export function figures(ctx, usage) {
  const sum = tokenSum(usage.tokens);
  return [
    el("td", null, el("span", { title: ctx.fmt.number(sum) }, ctx.fmt.tokens(sum))),
    el("td", null, ctx.fmt.cost(usage.cost_micro_usd)),
    el("td", null, ctx.fmt.number(usage.runs)),
    el("td", null, ctx.fmt.duration(usage.duration_ms)),
  ];
}

/**
 * Returns a table row of a name and the figure cells of a usage.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {string} key
 * @param {string} name
 * @param {object} usage
 * @returns {HTMLElement}
 */
export function row(ctx, key, name, usage) {
  return el("tr", { "data-key": key }, el("th", { scope: "row" }, name), figures(ctx, usage));
}
