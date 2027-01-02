// The recent activity panel of the current view, with the marks of events
// that are new since the page was last left.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { nowPanel, objectLabel, panelRoot, projectTag, serverHTML, timeMark } from "./common.js";
import { projectName, projectTagsShown } from "./model.js";
import { ANOMALY_CAUSES, RECENT_KINDS, term, text } from "./vocab.js";

const LIMIT = 12;
const SEEN_KEY = "now.recent-seen";

/** Chinese text of every English text of recent.js. */
export const messages = Object.freeze({
  "Recent activity": "最近动态",
  "Nothing has happened recently": "最近没有动态",
  "New": "新",
  "Completed": "已完成",
  "Cancelled": "已撤销",
  "Landed": "已落地",
  "Done": "已做完",
  "Withdrawn": "已撤回",
  "Accepted": "已受理",
  "Declined": "没有受理",
  "Insufficient": "信息不够",
  "Cancel": "撤销",
  "Pause": "暂停",
  "Resume": "恢复",
});

const END_KINDS = Object.freeze({
  "completed": text("Completed"),
  "cancelled": text("Cancelled"),
  "landed": text("Landed"),
});

const DEMAND_OUTCOMES = Object.freeze({
  "done": text("Done"),
  "withdrawn": text("Withdrawn"),
});

const REPORT_OUTCOMES = Object.freeze({
  "accepted": text("Accepted"),
  "declined": text("Declined"),
  "insufficient": text("Insufficient"),
});

const CONTROLS = Object.freeze({
  "cancel": text("Cancel"),
  "pause": text("Pause"),
  "resume": text("Resume"),
});

const OUTCOME_TABLES = Object.freeze({
  "unit-ended": END_KINDS,
  "demand-done": DEMAND_OUTCOMES,
  "report-concluded": REPORT_OUTCOMES,
  "control-not-applied": CONTROLS,
  "anomaly-appeared": ANOMALY_CAUSES,
  "anomaly-cleared": ANOMALY_CAUSES,
});

function outcomeText(ctx, event) {
  if (event.outcome === "") {
    return null;
  }
  return Object.hasOwn(OUTCOME_TABLES, event.kind) ? term(ctx, OUTCOME_TABLES[event.kind], event.outcome) : event.outcome;
}

function seenIds(ctx) {
  const stored = ctx.local.get(SEEN_KEY);
  return Array.isArray(stored) ? new Set(stored) : null;
}

function subject(ctx, event) {
  if (event.subject !== null) {
    return objectLabel(ctx, event.subject, `event.${event.id}`);
  }
  return event.demand === null ? null : el("span", { class: "now-object" }, event.demand.title);
}

function eventRow(ctx, state, event, seen) {
  const outcome = outcomeText(ctx, event);
  return el("div", { class: [CLASS.row, "now-event"], [ATTR.key]: event.id },
    el("div", { class: "now-event-head" },
      el("span", { class: "now-event-kind" }, term(ctx, RECENT_KINDS, event.kind)),
      subject(ctx, event),
      outcome === null ? null : el("span", { class: "now-event-outcome" }, outcome),
      projectTag(state, event.project),
      timeMark(ctx, event.at),
      seen !== null && !seen.has(event.id) ? el("span", { class: [CLASS.tag, "now-new"] }, ctx.t("New")) : null),
    serverHTML(event.detail_html, `event.${event.id}`));
}

const latest = { ctx: null, ids: [], registered: false };

function storeSeen() {
  if (latest.ctx !== null) {
    latest.ctx.local.set(SEEN_KEY, latest.ids);
  }
}

function register() {
  if (latest.registered) {
    return;
  }
  latest.registered = true;
  document.addEventListener("visibilitychange", () => {
    if (document.visibilityState === "hidden") {
      storeSeen();
    }
  });
  globalThis.addEventListener("pagehide", storeSeen);
}

/**
 * The panel `now-recent`: up to 12 events as the block gives them. Events
 * whose id is not in the set stored when the page was last left carry a
 * "new" mark; with nothing stored there is no mark. The first call registers
 * the listeners that store the ids last shown when the page becomes hidden
 * or is left.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const events = state.blocks.recent.events.slice(0, LIMIT);
  const seen = seenIds(ctx);
  latest.ctx = ctx;
  latest.ids = events.map((e) => e.id);
  register();
  const parts = {
    lang: ctx.lang,
    events,
    seen: seen === null ? null : [...seen],
    projects: projectTagsShown(state) ? events.map((e) => projectName(state, e.project)) : null,
  };
  return [nowPanel("recent", parts, () => panelRoot(ctx, "recent", { title: ctx.t("Recent activity"), count: events.length },
    events.length === 0 ? el("p", { class: CLASS.empty }, ctx.t("Nothing has happened recently")) : null,
    events.length === 0 ? null : el("div", { class: "now-rows" }, events.map((e) => eventRow(ctx, state, e, seen)))))];
}
