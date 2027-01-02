// The daily line chart of the usage view: one line per category in the
// chosen measure, and a data table that is hidden until asked for.

import { ATTR, signature } from "../../lib/contract.js";
import { el, svg } from "../../lib/dom.js";
import { CATEGORY_NAMES, categoryName, measureOf, scrollBox } from "./common.js";
import { panel } from "./totals.js";

const WIDTH = 640;
const HEIGHT = 240;
const LEFT = 56;
const RIGHT = 16;
const TOP = 12;
const BOTTOM = 28;
const DAY_MS = 86400000;

const CATEGORIES = Object.keys(CATEGORY_NAMES);

/** Chinese texts of this module. */
export const MESSAGES = Object.freeze({
  "Daily usage": "按天的用量",
  "Daily tokens by category, {from} to {to}": "按类别分的每日 token，{from} 至 {to}",
  "Daily estimated cost by category, {from} to {to}": "按类别分的每日折算的费用，{from} 至 {to}",
  "Show data table": "显示数据表",
  "Hide data table": "隐藏数据表",
  "Day": "日期",
});

/**
 * Returns the calendar days from `from` to `to` inclusive as YYYY-MM-DD
 * strings; the dates carry no time zone, so the arithmetic is on UTC.
 *
 * @param {string} from
 * @param {string} to
 * @returns {string[]}
 */
export function daysBetween(from, to) {
  const days = [];
  const end = Date.parse(to);
  for (let t = Date.parse(from); t <= end; t += DAY_MS) {
    days.push(new Date(t).toISOString().slice(0, 10));
  }
  return days;
}

/**
 * Returns the smallest of 1, 2 and 5 times a power of ten that is not below
 * the value, or 1 for a value of zero.
 *
 * @param {number} max
 * @returns {number}
 */
export function niceTop(max) {
  if (max <= 0) {
    return 1;
  }
  const unit = 10 ** Math.floor(Math.log10(max));
  return unit * ([1, 2, 5, 10].find((m) => m * unit >= max));
}

function valueText(ctx, metric, value) {
  return metric === "cost" ? ctx.fmt.cost(value) : ctx.fmt.tokens(value);
}

function series(category, index, days, values, x, y) {
  const points = days.map((_, i) => `${x(i).toFixed(1)},${y(values[i]).toFixed(1)}`);
  const base = y(0).toFixed(1);
  const last = days.length - 1;
  return svg("g", { class: `series-${category}`, "data-series": category },
    svg("path", {
      class: "usage-area",
      d: `M${x(0).toFixed(1)},${base} L${points.join(" L")} L${x(last).toFixed(1)},${base} Z`,
    }),
    svg("polyline", { class: `usage-line usage-dash-${index}`, points: points.join(" ") }),
    svg("circle", { class: "usage-dot", cx: x(last).toFixed(1), cy: y(values[last]).toFixed(1), r: 3.5 }));
}

function drawing(ctx, metric, range, days, values) {
  const innerWidth = WIDTH - LEFT - RIGHT;
  const innerHeight = HEIGHT - TOP - BOTTOM;
  const top = niceTop(Math.max(0, ...CATEGORIES.flatMap((c) => values[c])));
  const x = (i) => LEFT + (days.length === 1 ? innerWidth / 2 : (i * innerWidth) / (days.length - 1));
  const y = (v) => TOP + innerHeight - (v / top) * innerHeight;
  const step = innerWidth / days.length;
  const ticks = [[0, y(0)], [top, y(top)]];
  const axis = [[0, "start"], [Math.floor((days.length - 1) / 2), "middle"], [days.length - 1, "end"]];
  const label = metric === "cost"
    ? "Daily estimated cost by category, {from} to {to}"
    : "Daily tokens by category, {from} to {to}";
  return svg("svg", {
    class: "usage-chart",
    viewBox: `0 0 ${WIDTH} ${HEIGHT}`,
    role: "img",
    "aria-label": ctx.t(label, { from: ctx.fmt.date(range.from), to: ctx.fmt.date(range.to) }),
  },
  ticks.map(([v, at]) => svg("g", { class: "usage-tick" },
    svg("line", { class: "usage-grid", x1: LEFT, x2: WIDTH - RIGHT, y1: at, y2: at }),
    svg("text", { x: LEFT - 6, y: at + 4, "text-anchor": "end" }, valueText(ctx, metric, v)))),
  axis.filter(([i], k, all) => all.findIndex(([j]) => j === i) === k).map(([i, anchor]) =>
    svg("text", { class: "usage-date", x: x(i), y: HEIGHT - 8, "text-anchor": anchor }, ctx.fmt.date(days[i]))),
  CATEGORIES.map((c, index) => series(c, index, days, values[c], x, y)),
  days.map((day, i) => svg("rect", {
    class: "usage-hit",
    x: x(i) - step / 2,
    y: TOP,
    width: step,
    height: innerHeight,
  }, svg("title", null, [ctx.fmt.date(day), ...CATEGORIES.map((c) =>
    `${categoryName(ctx, c)}: ${valueText(ctx, metric, values[c][i])}`)].join("\n")))));
}

function legend(ctx) {
  return el("ul", { class: "usage-legend" }, CATEGORIES.map((c, index) =>
    el("li", { class: `series-${c}`, "data-key": c },
      svg("svg", { class: "usage-swatch", viewBox: "0 0 24 8", "aria-hidden": "true" },
        svg("line", { class: `usage-line usage-dash-${index}`, x1: 0, x2: 24, y1: 4, y2: 4 })),
      categoryName(ctx, c))));
}

function dataTable(ctx, metric, days, values) {
  return scrollBox(el("table", { class: "usage-table usage-chart-table" },
    el("caption", { class: "usage-caption" }, ctx.t("Daily usage")),
    el("thead", null, el("tr", null,
      el("th", { scope: "col" }, ctx.t("Day")),
      CATEGORIES.map((c) => el("th", { scope: "col" }, categoryName(ctx, c))))),
    el("tbody", null, days.map((day, i) => el("tr", { "data-key": day },
      el("th", { scope: "row" }, ctx.fmt.date(day)),
      CATEGORIES.map((c) => el("td", null, valueText(ctx, metric, values[c][i]))))))),
    ctx.t("Daily usage"), "chart");
}

/**
 * The panel `chart`: the daily line chart of a range, its legend, and the
 * data table when the reader has asked for it.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} range A range of 7 or 30 days.
 * @param {"tokens"|"cost"} metric
 * @returns {import("../../lib/contract.js").Panel}
 */
export function chartPanel(ctx, range, metric) {
  const shown = ctx.ui.get("usage.chartTable", false) === true;
  const perDay = range.summary.per_day;
  return {
    key: "chart",
    signature: signature([ctx.lang, metric, range.from, range.to, perDay, shown]),
    build: () => {
      const days = daysBetween(range.from, range.to);
      const values = Object.fromEntries(CATEGORIES.map((c) => [c, days.map((day) => {
        const entry = perDay.find((d) => d.date === day)?.categories.find((e) => e.category === c);
        return entry === undefined ? 0 : measureOf(entry.usage, metric);
      })]));
      return panel("chart", ctx.t("Daily usage"), null,
        drawing(ctx, metric, range, days, values),
        legend(ctx),
        el("button", {
          type: "button",
          class: "usage-table-toggle",
          "aria-expanded": shown ? "true" : "false",
          [ATTR.focusKey]: "usage.chart-table",
          on: { click: () => ctx.ui.set("usage.chartTable", !shown) },
        }, ctx.t(shown ? "Hide data table" : "Show data table")),
        shown ? dataTable(ctx, metric, days, values) : null);
    },
  };
}
