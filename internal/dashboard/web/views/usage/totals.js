// The top of the usage view: the choice of days and measure, the totals, the
// categories, and the panel that stands in for them when a period has no
// usage.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { CATEGORY_NAMES, categoryName, percent, scrollBox, tokenSum } from "./common.js";

const DAYS = [[1, "1 day"], [7, "7 days"], [30, "30 days"]];

const METRIC_LABELS = [["tokens", "Tokens"], ["cost", "Estimated cost"]];

const KINDS = [["input", "Input"], ["output", "Output"], ["cache_read", "Cache read"], ["cache_write", "Cache write"]];

/** Chinese texts of this module. */
export const MESSAGES = Object.freeze({
  "Period": "期间",
  "Days": "天数",
  "1 day": "1 天",
  "7 days": "7 天",
  "30 days": "30 天",
  "{from} to {to}": "{from} 至 {to}",
  "Measure": "度量",
  "Tokens": "token",
  "Estimated cost": "折算的费用",
  "Estimated at public prices, not a bill": "按公开价格折算的估计，不是账单",
  "All projects": "全部项目",
  "Total": "合计",
  "{n} tokens": "{n} token",
  "Input": "输入",
  "Output": "输出",
  "Cache read": "读缓存",
  "Cache write": "写缓存",
  "Runs": "运行的次数",
  "Duration": "用时",
  "Provisional": "暂计",
  "Runs still going: {runs}, so far {tokens} tokens and {cost}, not included in the total":
    "仍在进行的运行：{runs} 个，到目前为止 {tokens} token、{cost}，不计入合计",
  "Finished runs without usage: {n}": "已经结束而没有用量的运行：{n} 个",
  "Runs with back-filled usage, possibly too small: {n}": "用量为补记、可能偏小的运行：{n} 个",
  "Categories": "类别",
  "Category": "类别",
  "Share of tokens": "token 占比",
  "Share of estimated cost": "折算的费用占比",
  "{category}: share of tokens": "{category}：token 占比",
  "{category}: share of estimated cost": "{category}：折算的费用占比",
  "No usage in this period": "这段时间没有用量",
});

export function panel(key, title, aside, ...body) {
  return el("section", { class: "panel", "data-key": key },
    el("div", { class: "panel-head" }, el("h2", null, title), aside),
    el("div", { class: "panel-body" }, ...body));
}

function segmented(label, choices, chosen, focusPrefix, choose) {
  return el("div", { class: "segmented", role: "group", "aria-label": label },
    choices.map(([value, text]) => el("button", {
      type: "button",
      "aria-pressed": value === chosen ? "true" : "false",
      [ATTR.focusKey]: `${focusPrefix}.${value}`,
      on: { click: () => choose(value) },
    }, text)));
}

function exactTokens(ctx, n) {
  return el("span", { title: ctx.fmt.number(n) }, ctx.fmt.tokens(n));
}

export function figure(key, label, value, exact) {
  return el("div", { "data-key": key }, el("dt", null, label), el("dd", { title: exact }, value));
}

/**
 * The panel `range`: the days and the measure to show, the period, the note
 * that costs are estimates, and for one project its name and the way back to
 * all projects.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {{days: *, metric: string, range: object|null, scope: {id: string, name: string}|null}} choice
 * @returns {import("../../lib/contract.js").Panel}
 */
export function rangePanel(ctx, { days, metric, range, scope }) {
  const period = range === null ? null : [range.from, range.to];
  return {
    key: "range",
    signature: signature([ctx.lang, days, metric, period, scope]),
    build: () => panel("range", ctx.t("Period"),
      scope === null ? null : el("div", { class: "usage-scope" },
        el("span", { class: "usage-project" }, scope.name),
        el("button", {
          type: "button",
          class: "usage-all",
          [ATTR.focusKey]: "usage.all-projects",
          on: { click: () => ctx.navigate({ project: null }) },
        }, ctx.t("All projects"))),
      el("div", { class: "usage-controls" },
        segmented(ctx.t("Days"), DAYS.map(([n, text]) => [n, ctx.t(text)]), days, "usage.days",
          (n) => ctx.ui.set("usage.days", n)),
        period === null ? null : el("span", { class: "usage-period" }, period[0] === period[1]
          ? ctx.fmt.date(period[0])
          : ctx.t("{from} to {to}", { from: ctx.fmt.date(period[0]), to: ctx.fmt.date(period[1]) })),
        segmented(ctx.t("Measure"), METRIC_LABELS.map(([m, text]) => [m, ctx.t(text)]), metric, "usage.metric",
          (m) => ctx.ui.set("usage.metric", m))),
      el("p", { class: "usage-estimate" }, ctx.t("Estimated at public prices, not a bill"))),
  };
}

/**
 * The panel `totals`: the token sum with its four kinds, the estimated cost,
 * the runs and their duration, then the provisional usage of runs still going
 * and the counts of runs without usage or with back-filled usage, each only
 * when present.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} summary The range's `summary`.
 * @returns {import("../../lib/contract.js").Panel}
 */
export function totalsPanel(ctx, summary) {
  const { total, in_progress: going, without_usage: without, back_filled: backFilled } = summary;
  return {
    key: "totals",
    signature: signature([ctx.lang, total, going, without, backFilled]),
    build: () => {
      const sum = tokenSum(total.tokens);
      return panel("totals", ctx.t("Total"), null,
        el("p", { class: "usage-headline", title: ctx.fmt.number(sum) }, ctx.t("{n} tokens", { n: ctx.fmt.tokens(sum) })),
        el("dl", { class: "usage-figures" },
          KINDS.map(([kind, label]) => figure(kind, ctx.t(label), ctx.fmt.tokens(total.tokens[kind]),
            ctx.fmt.number(total.tokens[kind]))),
          figure("cost", ctx.t("Estimated cost"), ctx.fmt.cost(total.cost_micro_usd), null),
          figure("runs", ctx.t("Runs"), ctx.fmt.number(total.runs), null),
          figure("duration", ctx.t("Duration"), ctx.fmt.duration(total.duration_ms), null)),
        going === null ? null : el("p", { class: "usage-provisional" },
          el("span", { class: "tag" }, ctx.t("Provisional")), " ",
          el("span", null, ctx.t("Runs still going: {runs}, so far {tokens} tokens and {cost}, not included in the total", {
            runs: ctx.fmt.number(going.runs),
            tokens: ctx.fmt.tokens(tokenSum(going.provisional.tokens)),
            cost: ctx.fmt.cost(going.provisional.cost_micro_usd),
          }))),
        without === 0 ? null : el("p", { class: "usage-without" },
          ctx.t("Finished runs without usage: {n}", { n: ctx.fmt.number(without) })),
        backFilled === 0 ? null : el("p", { class: "usage-backfilled" },
          ctx.t("Runs with back-filled usage, possibly too small: {n}", { n: ctx.fmt.number(backFilled) })));
    },
  };
}

/**
 * The panel `categories`: one row per category in the block's order with its
 * tokens, its estimated cost and its share of the chosen measure, as text and
 * as a bar.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} summary The range's `summary`.
 * @param {"tokens"|"cost"} metric
 * @returns {import("../../lib/contract.js").Panel}
 */
export function categoriesPanel(ctx, summary, metric) {
  const { categories } = summary;
  const byCost = metric === "cost";
  return {
    key: "categories",
    signature: signature([ctx.lang, metric, categories]),
    build: () => panel("categories", ctx.t("Categories"), null,
      scrollBox(el("table", { class: "usage-categories" },
        el("thead", null, el("tr", null,
          el("th", { scope: "col" }, ctx.t("Category")),
          el("th", { scope: "col" }, ctx.t("Tokens")),
          el("th", { scope: "col" }, ctx.t("Estimated cost")),
          el("th", { scope: "col", class: "usage-share-head" },
            ctx.t(byCost ? "Share of estimated cost" : "Share of tokens")))),
        el("tbody", null, categories.map((c) => {
          const name = categoryName(ctx, c.category);
          const share = byCost ? c.share.cost : c.share.tokens;
          return el("tr", { "data-key": c.category },
            el("th", { scope: "row" }, name),
            el("td", null, exactTokens(ctx, tokenSum(c.usage.tokens))),
            el("td", null, ctx.fmt.cost(c.usage.cost_micro_usd)),
            el("td", { class: "usage-share" },
              el("span", null, percent(ctx, share)),
              el("progress", {
                class: ["progress", Object.hasOwn(CATEGORY_NAMES, c.category) && `series-${c.category}`],
                max: 1,
                value: share,
                "aria-label": ctx.t(byCost ? "{category}: share of estimated cost" : "{category}: share of tokens",
                  { category: name }),
              })));
        }))), ctx.t("Categories"), "categories")),
  };
}

/**
 * The panel `empty`: the sentence that the period has no usage.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel}
 */
export function emptyPanel(ctx) {
  return {
    key: "empty",
    signature: signature([ctx.lang]),
    build: () => panel("empty", ctx.t("Total"), null, el("p", { class: "empty" }, ctx.t("No usage in this period"))),
  };
}
