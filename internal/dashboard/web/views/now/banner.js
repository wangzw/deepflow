// The status banner and the stage strip of the current view.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el, svg } from "../../lib/dom.js";
import { icon, nowPanel, timeMark } from "./common.js";
import { attention, landedToday, lastLanding, stageTotals } from "./model.js";
import { STAGES, term, text } from "./vocab.js";

const CATEGORY_LABELS = Object.freeze({
  "pending": text("Pending items"),
  "dispatch-stop": text("Dispatch stops"),
  "anomalies": text("Anomalies"),
  "blockers": text("Units blocking the train"),
  "broken": text("Broken target branches"),
});

const STATIONS = Object.freeze([
  { stage: "queued", css: CLASS.stageQueued },
  { stage: "in-progress", css: CLASS.stageInProgress },
  { stage: "in-review", css: CLASS.stageInReview },
  { stage: "ready", css: CLASS.stageReady },
]);

/** Chinese text of every English text of banner.js. */
export const messages = Object.freeze({
  "Pending items": "待定事项",
  "Dispatch stops": "停止派发",
  "Anomalies": "异常",
  "Units blocking the train": "挡住合并列车的单元",
  "Broken target branches": "目标分支的故障",
  "Needs you:": "要你处理：",
  "Nothing needs you": "没有要你处理的事",
  "Last landing": "最近一次落地",
  "No landing yet": "还没有落地",
  "Last check": "最近一次核对成功",
  "No check has finished yet": "还没有核对成功过",
  "Landed today": "今天落地",
  "{caption}, needs attention": "{caption}，需要关注",
});

function jump(event, panel) {
  const doc = event.currentTarget.ownerDocument;
  const target = doc.querySelector(`[${ATTR.key}="${panel}"]`);
  if (target === null) {
    return;
  }
  target.scrollIntoView({ block: "start" });
  target.querySelector('[tabindex="-1"]')?.focus({ preventScroll: true });
}

function categoryItem(ctx, c) {
  return el("button", {
    type: "button",
    class: "now-banner-item",
    [ATTR.focusKey]: `now.banner.${c.key}`,
    on: { click: (event) => jump(event, c.panel) },
  }, el("span", { class: "now-banner-count" }, ctx.fmt.number(c.count)), " ", term(ctx, CATEGORY_LABELS, c.key));
}

function stageCounts(ctx, totals) {
  return STATIONS.map(({ stage }) => el("span", { class: "now-banner-stage" },
    term(ctx, STAGES, stage), " ", el("strong", null, ctx.fmt.number(totals[stage] ?? 0))));
}

function landing(ctx, at) {
  return el("span", { class: "now-banner-landing" }, ctx.t("Last landing"), " ",
    at === null ? ctx.t("No landing yet") : timeMark(ctx, at));
}

function checked(ctx, at) {
  return el("span", { class: "now-banner-checked" },
    at === null ? ctx.t("No check has finished yet") : [ctx.t("Last check"), " ", timeMark(ctx, at)]);
}

function banner(state, ctx) {
  const { categories, total } = attention(state);
  const items = categories.filter((c) => c.count > 0);
  const tone = items.some((c) => c.key === "pending") ? CLASS.bannerCritical : total > 0 ? CLASS.bannerWarn : null;
  const checkedAt = state.blocks.anomalies.checked_at;
  const clear = total === 0;
  const totals = clear ? stageTotals(state) : null;
  const last = clear ? lastLanding(state) : null;
  const parts = [ctx.lang, items.map((c) => [c.key, c.count]), checkedAt, totals, last];
  return nowPanel("banner", parts, () => el("section", { class: [CLASS.banner, tone], [ATTR.key]: "now-banner" },
    el("div", { role: "status", class: "now-banner-main" },
      clear
        ? [el("strong", null, ctx.t("Nothing needs you")), " ", stageCounts(ctx, totals)]
        : [el("strong", null, ctx.t("Needs you:")), " ", items.map((c) => categoryItem(ctx, c))]),
    el("div", { class: "now-banner-foot" }, clear ? landing(ctx, last) : null, checked(ctx, checkedAt))));
}

function hasAttention(state, stage) {
  return state.blocks.units.units.some((u) => u.status !== "ended" && u.stage === stage && u.attention.length > 0);
}

function station(ctx, { css, caption, count, warn, end }) {
  const label = warn ? ctx.t("{caption}, needs attention", { caption }) : null;
  return el("button", {
    type: "button",
    class: ["now-station", css, count === 0 ? "now-station-empty" : null, warn ? "now-station-warn" : null, end ? "now-station-end" : null],
    [ATTR.focusKey]: `now.strip.${css}`,
    "aria-label": label === null ? null : `${ctx.fmt.number(count)} ${label}`,
    on: { click: () => ctx.navigate({ view: "work" }) },
  },
  svg("svg", { class: "now-station-mark", viewBox: "0 0 48 24", width: 48, height: 24, "aria-hidden": "true" },
    svg("line", { class: "now-route", x1: 0, y1: 12, x2: end ? 24 : 48, y2: 12 }),
    end ? svg("circle", { class: "now-station-ring", cx: 24, cy: 12, r: 11 }) : null,
    svg("circle", { class: "now-station-dot", cx: 24, cy: 12, r: 7 })),
  el("span", { class: "now-station-count" }, ctx.fmt.number(count)),
  " ",
  el("span", { class: "now-station-caption" }, caption),
  warn ? icon("warn") : null);
}

function strip(state, ctx) {
  const totals = stageTotals(state);
  const today = landedToday(state).length;
  const warn = STATIONS.map(({ stage }) => hasAttention(state, stage));
  const parts = [ctx.lang, totals, state.today, today, warn];
  return nowPanel("strip", parts, () => el("section", { class: "now-strip", [ATTR.key]: "now-strip" },
    STATIONS.map((s, i) => station(ctx, {
      css: s.css, caption: term(ctx, STAGES, s.stage), count: totals[s.stage] ?? 0, warn: warn[i], end: false,
    })),
    station(ctx, { css: CLASS.stageDone, caption: ctx.t("Landed today"), count: today, warn: false, end: true })));
}

/**
 * The banner and the stage strip, in that order.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  return [banner(state, ctx), strip(state, ctx)];
}
