// The tasks panel of the usage view for one project: the tasks in the
// server's order, each opening to its units.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { refLink, scrollBox, tokenSum } from "./common.js";
import { panel } from "./totals.js";

const FIRST_TASKS = 8;
const MORE_TASKS = 24;

const STATUS_NAMES = Object.freeze({
  open: "Open",
  planning: "Planning",
  "plan-pending": "Plan pending",
  "to-start": "To start",
  implementing: "Implementing",
  "in-review": "In review",
  approved: "Approved",
  "on-train": "On the train",
  "boarding-problem": "Boarding problem",
  ended: "Ended",
});

/** Chinese texts of this module. */
export const MESSAGES = Object.freeze({
  "Task": "任务",
  "Issue": "Issue",
  "Status": "状态",
  "Open": "进行中",
  "Planning": "待计划",
  "Plan pending": "计划待生效",
  "To start": "待开工",
  "Implementing": "实施中",
  "In review": "评审中",
  "Approved": "已批准",
  "On the train": "在合并列车上",
  "Boarding problem": "处理上车问题",
  "Ended": "已结束",
  "{ended} of {total}": "{ended} / {total}",
  "Show {n} more": "再显示 {n} 条",
});

function statusTag(ctx, status) {
  return el("span", { class: "tag" }, Object.hasOwn(STATUS_NAMES, status) ? ctx.t(STATUS_NAMES[status]) : String(status));
}

function cells(ctx, label, status, usage, units) {
  const sum = tokenSum(usage.tokens);
  return [
    el("td", null, refLink(label.issue, `usage.issue.${label.kind}.${label.id}`)),
    el("td", null, statusTag(ctx, status)),
    el("td", null, el("span", { title: ctx.fmt.number(sum) }, ctx.fmt.tokens(sum))),
    el("td", null, ctx.fmt.cost(usage.cost_micro_usd)),
    el("td", null, units),
  ];
}

function taskRows(ctx, entry, open) {
  const { task } = entry;
  const rows = [el("tr", { class: "usage-task", "data-key": task.id },
    el("th", { scope: "row" }, el("button", {
      type: "button",
      class: "usage-toggle",
      "aria-expanded": open ? "true" : "false",
      [ATTR.focusKey]: `usage.task.${task.id}`,
      on: { click: () => ctx.ui.set(`usage.open.${task.id}`, !open) },
    }, task.title)),
    cells(ctx, task, entry.status, entry.total,
      ctx.t("{ended} of {total}", { ended: ctx.fmt.number(entry.units_ended), total: ctx.fmt.number(entry.units_total) })))];
  if (open) {
    for (const u of entry.units) {
      rows.push(el("tr", { class: "usage-unit", "data-key": u.unit.id },
        el("th", { scope: "row" }, u.unit.title), cells(ctx, u.unit, u.status, u.total, null)));
    }
  }
  return rows;
}

/**
 * The panel `tasks`: the first tasks of the block in its order, a button for
 * more, and for each opened task its units. Which tasks are open and how many
 * are listed are page state in `ctx.ui`.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object[]} tasks The range's `project.tasks`.
 * @returns {import("../../lib/contract.js").Panel}
 */
export function tasksPanel(ctx, tasks) {
  const limit = ctx.ui.get("usage.tasks.limit", FIRST_TASKS);
  const shown = tasks.slice(0, limit);
  const open = shown.map((t) => ctx.ui.get(`usage.open.${t.task.id}`, false) === true);
  const rest = tasks.length - shown.length;
  const more = Math.min(MORE_TASKS, rest);
  return {
    key: "tasks",
    signature: signature([ctx.lang, shown, open, rest]),
    build: () => panel("tasks", ctx.t("Tasks"), null,
      scrollBox(el("table", { class: "usage-table", tabindex: "-1", [ATTR.focusKey]: "usage.tasks.list" },
        el("caption", { class: "usage-caption" }, ctx.t("Tasks")),
        el("thead", null, el("tr", null,
          el("th", { scope: "col" }, ctx.t("Task")),
          el("th", { scope: "col" }, ctx.t("Issue")),
          el("th", { scope: "col" }, ctx.t("Status")),
          el("th", { scope: "col" }, ctx.t("Tokens")),
          el("th", { scope: "col" }, ctx.t("Estimated cost")),
          el("th", { scope: "col" }, ctx.t("Units ended")))),
        el("tbody", null, shown.map((t, i) => taskRows(ctx, t, open[i])))), ctx.t("Tasks"), "tasks"),
      more === 0 ? null : el("button", {
        type: "button",
        class: "more",
        [ATTR.focusKey]: "usage.tasks.more",
        on: { click: (event) => {
          if (more === rest) {
            event.currentTarget.closest("section").querySelector("table").focus();
          }
          ctx.ui.set("usage.tasks.limit", limit + more);
        } },
      }, ctx.t("Show {n} more", { n: ctx.fmt.number(more) }))),
  };
}
