// The projects table of the usage view: every project's usage, the global
// assistant sessions apart, and the total as the server gives it.

import { signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { tokenSum } from "./common.js";
import { panel } from "./totals.js";

/** Chinese texts of this module. */
export const MESSAGES = Object.freeze({
  "Projects": "项目",
  "Project": "项目",
  "Global assistant sessions": "全局的助理会话",
});

function figures(ctx, usage) {
  const sum = tokenSum(usage.tokens);
  return [
    el("td", null, el("span", { title: ctx.fmt.number(sum) }, ctx.fmt.tokens(sum))),
    el("td", null, ctx.fmt.cost(usage.cost_micro_usd)),
    el("td", null, ctx.fmt.number(usage.runs)),
    el("td", null, ctx.fmt.duration(usage.duration_ms)),
  ];
}

function row(ctx, key, name, usage) {
  return el("tr", { "data-key": key }, el("th", { scope: "row" }, name), figures(ctx, usage));
}

/**
 * The panel `projects`: one row per project in the block's order, the global
 * assistant sessions after them, and the range's total. Choosing a project
 * row navigates to that project.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {{projects: object[], global_assistant: object}} service The range's `service`.
 * @param {object} total The range's `summary.total`.
 * @returns {import("../../lib/contract.js").Panel}
 */
export function projectsPanel(ctx, service, total) {
  return {
    key: "projects",
    signature: signature([ctx.lang, service, total]),
    build: () => panel("projects", ctx.t("Projects"), null,
      el("table", { class: "usage-table" },
        el("caption", { class: "usage-caption" }, ctx.t("Projects")),
        el("thead", null, el("tr", null,
          el("th", { scope: "col" }, ctx.t("Project")),
          el("th", { scope: "col" }, ctx.t("Tokens")),
          el("th", { scope: "col" }, ctx.t("Estimated cost")),
          el("th", { scope: "col" }, ctx.t("Runs")),
          el("th", { scope: "col" }, ctx.t("Duration")))),
        el("tbody", { class: "usage-projects" }, service.projects.map((p) =>
          el("tr", { "data-key": p.project },
            el("th", { scope: "row" }, el("button", {
              type: "button",
              class: "usage-project-link",
              on: { click: () => ctx.navigate({ project: p.project }) },
            }, p.name)),
            figures(ctx, p.total)))),
        el("tbody", { class: "usage-global" },
          row(ctx, "global", ctx.t("Global assistant sessions"), service.global_assistant)),
        el("tfoot", null, row(ctx, "total", ctx.t("Total"), total)))),
  };
}
