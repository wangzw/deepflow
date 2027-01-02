// The progress panel of requirements and reports of the current view.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { expander, isOpen, itemLabel, nowPanel, paged, panelRoot, pill, projectTag, shown } from "./common.js";
import { itemText, projectName, projectTagsShown } from "./model.js";
import { messages as barMessages, progressBar } from "./progress.js";
import { STAGES, UNIT_STATUSES, term, text } from "./vocab.js";

const LIST = Object.freeze({ list: "demands", first: 6, step: 10 });

/** Chinese text of every English text of demands.js and progress.js. */
export const messages = Object.freeze({
  ...barMessages,
  "Progress of requirements and reports": "需求和报告的进展",
  "No requirements or reports": "没有需求和报告",
  "Requirement": "需求",
  "Report": "报告",
  "Done": "已做完",
  "Withdrawn": "已撤回",
  "{ended} / {total} ended": "{ended} / {total} 已结束",
});

const KINDS = Object.freeze({
  "requirement": text("Requirement"),
  "report": text("Report"),
});

const STATES = Object.freeze({
  "done": text("Done"),
  "withdrawn": text("Withdrawn"),
});

function demandKey(d) {
  return `demand.${d.demand.project}.${d.demand.id}`;
}

function taskKey(d, t) {
  return `${demandKey(d)}.task.${t.task.id}`;
}

/** Open demands as given, then the others by newest state_day. */
function ordered(state) {
  const all = state.blocks.demands.demands;
  const open = all.filter((d) => d.state === "open");
  const rest = all.filter((d) => d.state !== "open");
  rest.sort((a, b) => (a.state_day === b.state_day ? 0 : a.state_day < b.state_day ? 1 : -1));
  return [...open, ...rest];
}

function lookup(state, project, id) {
  return state.blocks.units.units.find((u) => u.project === project && u.id === id) ?? null;
}

function countText(ctx, p) {
  return el("span", { class: "now-progress-text" },
    ctx.t("{ended} / {total} ended", { ended: ctx.fmt.number(p.units_ended), total: ctx.fmt.number(p.units_total) }));
}

function unitLine(ctx, state, project, id, scope) {
  const u = lookup(state, project, id);
  return el("li", { class: "now-task-unit" },
    u === null ? `#${id}` : [itemLabel(u, scope), " ", pill(term(ctx, UNIT_STATUSES, u.status), { stage: u.stage })]);
}

/** The row's title, as an expander only when there is detail to expand. */
function head(ctx, key, title, expandable) {
  return expandable ? expander(ctx, key, title) : title;
}

function taskRow(ctx, state, d, t) {
  const key = taskKey(d, t);
  return el("div", { class: "now-task", [ATTR.key]: key },
    el("div", { class: "now-task-head" },
      head(ctx, key, el("span", { class: "now-task-title", title: itemText(t.task) }, itemText(t.task)), t.units.length > 0),
      t.ended ? el("span", { class: CLASS.tag }, term(ctx, STAGES, "done")) : null,
      progressBar(ctx, t.stages),
      countText(ctx, t)),
    isOpen(ctx, key) && t.units.length > 0
      ? el("ul", { class: "now-task-units" }, t.units.map((id) => unitLine(ctx, state, t.task.project, id, key)))
      : null);
}

function demandRow(ctx, state, d) {
  const key = demandKey(d);
  return el("div", { class: [CLASS.row, "now-demand"], [ATTR.key]: key },
    el("div", { class: "now-demand-head" },
      head(ctx, key, el("span", { class: "now-demand-title", title: d.demand.title }, d.demand.title), d.tasks.length > 0),
      el("span", { class: CLASS.tag }, term(ctx, KINDS, d.demand.kind)),
      d.state === "open" ? null : el("span", { class: "now-demand-state" },
        el("span", { class: CLASS.tag }, term(ctx, STATES, d.state)), " ", ctx.fmt.date(d.state_day)),
      projectTag(state, d.demand.project),
      progressBar(ctx, d.stages),
      countText(ctx, d)),
    isOpen(ctx, key) && d.tasks.length > 0
      ? el("div", { class: "now-tasks" }, d.tasks.map((t) => taskRow(ctx, state, d, t)))
      : null);
}

/** What expanded rows read from the units block, for the signature. */
function expandedUnits(ctx, state, entries) {
  return entries.flatMap((d) => !isOpen(ctx, demandKey(d)) ? [] : d.tasks.flatMap((t) =>
    !isOpen(ctx, taskKey(d, t)) ? [] : t.units.map((id) => lookup(state, t.task.project, id))));
}

/**
 * The panel `now-demands`: one row per requirement or report, open ones
 * first; expanding a row lists its tasks and expanding a task its units,
 * looked up in the units block.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const demands = ordered(state);
  const { entries, more } = paged(ctx, LIST.list, demands, LIST.first, LIST.step);
  const parts = {
    lang: ctx.lang,
    total: demands.length,
    shown: shown(ctx, LIST.list, LIST.first),
    demands: entries,
    open: entries.map((d) => [isOpen(ctx, demandKey(d)), d.tasks.map((t) => isOpen(ctx, taskKey(d, t)))]),
    units: expandedUnits(ctx, state, entries),
    projects: projectTagsShown(state) ? entries.map((d) => projectName(state, d.demand.project)) : null,
  };
  return [nowPanel("demands", parts, () => panelRoot(ctx, "demands",
    { title: ctx.t("Progress of requirements and reports"), count: demands.length },
    demands.length === 0 ? el("p", { class: CLASS.empty }, ctx.t("No requirements or reports")) : null,
    demands.length === 0 ? null : el("div", { class: "now-rows" }, entries.map((d) => demandRow(ctx, state, d))),
    more))];
}
