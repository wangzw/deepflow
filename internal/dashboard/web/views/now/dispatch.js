// The dispatch-stop panel of the current view.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { affectedItem, messages as anomalyMessages } from "./anomalies.js";
import { icon, nowPanel, panelRoot, timeMark } from "./common.js";
import { anomalyGroups, projectName } from "./model.js";
import { DISPATCH_STOP_ACTIONS, DISPATCH_STOP_REASONS, term } from "./vocab.js";

/** Chinese text of every English text of dispatch.js and anomalies.js. */
export const messages = Object.freeze({
  ...anomalyMessages,
  "Dispatch stopped": "停止派发",
  "Stopped": "停止",
  "Next retry": "下次重试",
  "No retry time": "没有重试时间",
  "What to do": "你要做的",
  "Blocked actions": "受阻的动作",
});

function projectLine(ctx, state, p) {
  return el("li", { class: "now-stop-project" },
    el("span", { class: CLASS.tag }, projectName(state, p.project)), " ",
    ctx.t("Stopped"), " ", timeMark(ctx, p.since, "since"), " ",
    ctx.t("Next retry"), " ",
    p.next_retry === null ? ctx.t("No retry time") : timeMark(ctx, p.next_retry, "until"));
}

function reasonEntry(ctx, state, r, blocked) {
  return el("div", { class: [CLASS.row, "now-stop"], [ATTR.key]: `stop.${r.reason}` },
    el("h3", null, icon("critical"), " ", term(ctx, DISPATCH_STOP_REASONS, r.reason)),
    el("ul", { class: "now-detail-list" }, r.projects.map((p) => projectLine(ctx, state, p))),
    Object.hasOwn(DISPATCH_STOP_ACTIONS, r.reason)
      ? el("p", { class: "now-stop-action" }, ctx.t("What to do"), " ", term(ctx, DISPATCH_STOP_ACTIONS, r.reason))
      : null,
    blocked.length === 0 ? null : el("div", { class: "now-blocked" },
      el("h4", null, ctx.t("Blocked actions")),
      el("ul", { class: "now-detail-list" }, blocked.flatMap((a) => a.affected.map((f, i) => affectedItem(ctx, f, false, `stop.${r.reason}.${a.key}.${i}`))))));
}

/**
 * The panel `now-dispatch-stop`, absent when no dispatch stop is in force:
 * one entry per reason with its projects, what the user does, and below it
 * the actions blocked by it (the anomalies listed under the reason).
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const { reasons } = state.blocks.dispatch_stop;
  if (reasons.length === 0) {
    return [];
  }
  const { stopped } = anomalyGroups(state);
  const parts = {
    lang: ctx.lang,
    reasons: reasons.map((r) => ({
      reason: r,
      projects: r.projects.map((p) => projectName(state, p.project)),
      blocked: stopped[r.reason] ?? [],
    })),
  };
  return [nowPanel("dispatch-stop", parts, () => panelRoot(ctx, "dispatch-stop",
    { title: ctx.t("Dispatch stopped"), count: reasons.length, className: "now-panel-critical" },
    reasons.map((r) => reasonEntry(ctx, state, r, stopped[r.reason] ?? []))))];
}
