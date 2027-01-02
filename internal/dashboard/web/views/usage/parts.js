// The parts panel of the usage view for one project: the usage of its tasks,
// judgement sessions and assistant sessions, their total, and the facts of
// the period.

import { signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { figures, row, scrollBox } from "./common.js";
import { figure, panel } from "./totals.js";

const PART_NAMES = Object.freeze({
  tasks: "Tasks",
  judgement: "Judgement sessions",
  assistant: "Assistant sessions",
});

/** Chinese texts of this module. */
export const MESSAGES = Object.freeze({
  "Parts": "组成部分",
  "Part": "部分",
  "Tasks": "任务",
  "Judgement sessions": "判断会话",
  "Assistant sessions": "助理会话",
  "Tasks ended": "结束的任务",
  "Units ended": "结束的单元",
  "Average per ended unit: {tokens} tokens and {cost}": "每个结束的单元平均：{tokens} token、{cost}",
  "No unit ended in this period": "这段时间没有结束的单元",
});

/**
 * The panel `parts`: one row per part in the block's order, the range's total,
 * the counts of tasks and units that ended, and the average per ended unit.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {{parts: object[], tasks_ended: number, units_ended: number, average_per_ended_unit: ?object}} project The range's `project`.
 * @param {object} total The range's `summary.total`.
 * @returns {import("../../lib/contract.js").Panel}
 */
export function partsPanel(ctx, project, total) {
  const { parts, tasks_ended: tasksEnded, units_ended: unitsEnded, average_per_ended_unit: average } = project;
  return {
    key: "parts",
    signature: signature([ctx.lang, parts.map((p) => [p.part, p.usage]), total, tasksEnded, unitsEnded, average]),
    build: () => panel("parts", ctx.t("Parts"), null,
      scrollBox(el("table", { class: "usage-table" },
        el("caption", { class: "usage-caption" }, ctx.t("Parts")),
        el("thead", null, el("tr", null,
          el("th", { scope: "col" }, ctx.t("Part")),
          el("th", { scope: "col" }, ctx.t("Tokens")),
          el("th", { scope: "col" }, ctx.t("Estimated cost")),
          el("th", { scope: "col" }, ctx.t("Runs")),
          el("th", { scope: "col" }, ctx.t("Duration")))),
        el("tbody", null, parts.map((p) =>
          row(ctx, p.part, Object.hasOwn(PART_NAMES, p.part) ? ctx.t(PART_NAMES[p.part]) : String(p.part), p.usage))),
        el("tfoot", null, row(ctx, "total", ctx.t("Total"), total))), ctx.t("Parts"), "parts"),
      el("dl", { class: "usage-figures" },
        figure("tasks_ended", ctx.t("Tasks ended"), ctx.fmt.number(tasksEnded), null),
        figure("units_ended", ctx.t("Units ended"), ctx.fmt.number(unitsEnded), null)),
      el("p", { class: "usage-average" }, average === null
        ? ctx.t("No unit ended in this period")
        : ctx.t("Average per ended unit: {tokens} tokens and {cost}", {
          tokens: ctx.fmt.tokens(average.tokens),
          cost: ctx.fmt.cost(average.cost_micro_usd),
        }))),
  };
}
