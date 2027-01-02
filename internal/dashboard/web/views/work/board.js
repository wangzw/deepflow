// The board layout of the work view: one column per stage of the server's
// `stage`, the cards ordered by attention, priority and time in the status.
// It reads the units and projects blocks and the UI keys `work.open`,
// `work.limit.<stage>` and `work.done-days`; it reads no `state.now`.

import { signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { STAGES, endedSort, showProject, unitSort, vocab } from "./common.js";
import { messages as unitMessages, unitCard } from "./unit.js";

export const styles = ["views/work/unit.css", "views/work/board.css"];

export const messages = Object.freeze({
  ...unitMessages,
  "Board": "看板",
  "No units": "没有单元",
  "Show {n} more": "再显示 {n} 条",
  "1 day": "1 天",
  "3 days": "3 天",
  "7 days": "7 天",
  "Ended units shown for": "已结束的单元显示多久内的",
});

const PAGE = 8;
const STEP = 24;
const DAYS = Object.freeze([[1, "1 day"], [3, "3 days"], [7, "7 days"]]);

function inDays(unit, today, days) {
  return unit.ended_day === null || (Date.parse(today) - Date.parse(unit.ended_day)) / 864e5 < days;
}

function daysChoice(ctx, days) {
  return el("div", { class: "segmented work-days", role: "group", "aria-label": ctx.t("Ended units shown for") },
    DAYS.map(([n, label]) => el("button", {
      type: "button",
      "data-days": n,
      "aria-pressed": String(days === n),
      "data-focus-key": `days:${n}`,
      on: { click: () => ctx.ui.set("work.done-days", n) },
    }, ctx.t(label))));
}

// The button goes when nothing is left to show, so the focus moves first to
// the expand button of the last card, which the rebuilt column keeps.
function showMore(ctx, stage, limit, more, button) {
  if (more <= STEP) {
    button.closest(".work-column-body").querySelector(".work-card:last-child .work-expand")?.focus();
  }
  ctx.ui.set(`work.limit.${stage}`, limit + STEP);
}

function column(ctx, env, stage, list, limit, days) {
  const more = list.length - limit;
  return el("section", { class: ["work-column", `stage-${stage}`], "data-stage": stage },
    el("div", { class: "work-column-head" },
      el("h3", null, vocab(ctx, "stage", stage), " ", el("span", { class: "work-column-count" }, String(list.length))),
      stage === "done" ? daysChoice(ctx, days) : null),
    el("div", { class: "work-column-body", "data-scroll-key": `work:${stage}` },
      el("ul", { class: "work-cards" }, list.slice(0, limit).map((unit) => unitCard(unit, env))),
      more > 0
        ? el("button", {
          type: "button",
          class: "more work-more",
          "data-focus-key": `more:${stage}`,
          on: { click: (event) => showMore(ctx, stage, limit, more, event.currentTarget) },
        }, ctx.t("Show {n} more", { n: more }))
        : null));
}

/**
 * The panels of the board layout.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const units = state.blocks.units.units;
  const projects = state.blocks.projects;
  const open = ctx.ui.get("work.open", []);
  const chosen = ctx.ui.get("work.done-days", 1);
  const days = DAYS.some(([n]) => n === chosen) ? chosen : 1;
  const limits = STAGES.map((stage) => Math.max(PAGE, Number(ctx.ui.get(`work.limit.${stage}`, PAGE)) || PAGE));
  const tagProject = showProject(state);
  const env = { ctx, projects, tagProject, open };

  const result = [{
    key: "board",
    signature: signature([ctx.lang, state.today, units, projects, open, limits, days, tagProject]),
    build: () => el("section", { class: "panel work-board", "data-key": "board" },
      el("div", { class: "panel-head" }, el("h2", null, ctx.t("Board"))),
      el("div", { class: "panel-body work-columns" }, STAGES.map((stage, i) => {
        const list = units
          .filter((u) => u.stage === stage && (stage !== "done" || inDays(u, state.today, days)))
          .sort(stage === "done" ? endedSort : unitSort);
        return column(ctx, env, stage, list, limits[i], days);
      }))),
  }];
  if (units.length === 0) {
    result.push({
      key: "board-empty",
      signature: signature([ctx.lang]),
      build: () => el("section", { class: "panel", "data-key": "board-empty" }, el("p", { class: "empty panel-body" }, ctx.t("No units"))),
    });
  }
  return result;
}
