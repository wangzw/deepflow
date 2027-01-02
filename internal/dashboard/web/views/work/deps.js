// The dependency layout of the work view: one panel per task, its unfinished
// units in four columns by the server's `steps_to_start`, and the direct
// relations of the selected unit, computed from unit ids only. It reads the
// units, demands and projects blocks and the UI keys `work.open` and
// `work.selected`; it reads no `state.now`.

import { signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { projectName, refLink, showProject, unitSort } from "./common.js";
import { messages as unitMessages, unitCard } from "./unit.js";

/** The style files of the layout, paths under web/. */
export const styles = ["views/work/unit.css", "views/work/deps.css"];

/** The Chinese texts of the layout and its cards, English text to Chinese. */
export const messages = Object.freeze({
  ...unitMessages,
  "Under way": "在做的",
  "Can start": "可以开工的",
  "One step away": "差一步",
  "Two or more steps away": "差两步及以上",
  "{ended} / {total} ended": "{ended} / {total} 已结束",
  "No unfinished units": "没有未结束的单元",
  "Select": "选中",
  "Required by the selected unit": "选中的单元依赖它",
  "Requires the selected unit": "它依赖选中的单元",
});

const COLUMNS = Object.freeze([["active", "Under way"], ["0", "Can start"], ["1", "One step away"], ["2", "Two or more steps away"]]);

const RELATION_TEXT = Object.freeze({
  "work-related-up": "Required by the selected unit",
  "work-related-down": "Requires the selected unit",
});

function idOrder(a, b) {
  return Number(a) - Number(b) || (a < b ? -1 : a > b ? 1 : 0);
}

function columnOf(unit) {
  const steps = unit.steps_to_start;
  return steps === null ? "active" : steps >= 2 ? "2" : steps >= 1 ? "1" : "0";
}

// relations maps the id of every listed unit to its relation class when the
// selected id is one of them; otherwise it is empty and nothing is marked.
function relations(units, selected) {
  const chosen = units.find((u) => u.id === selected);
  if (chosen === undefined) {
    return new Map();
  }
  const up = new Set(chosen.dependencies.map((d) => d.on.id));
  const down = new Set(chosen.blocks.map((b) => b.id));
  for (const unit of units) {
    if (unit.dependencies.some((d) => d.on.id === selected)) {
      down.add(unit.id);
    }
  }
  return new Map(units.map((u) => [u.id,
    u.id === selected ? "work-selected" : up.has(u.id) ? "work-related-up" : down.has(u.id) ? "work-related-down" : "work-dimmed"]));
}

function progressOf(demands) {
  const found = new Map();
  for (const demand of demands.demands) {
    for (const task of demand.tasks) {
      if (!found.has(task.task.id)) {
        found.set(task.task.id, { ended: task.units_ended, total: task.units_total });
      }
    }
  }
  return found;
}

function selectControl(ctx, unit, relation) {
  const click = () => ctx.ui.set("work.selected", ctx.ui.get("work.selected", null) === unit.id ? null : unit.id);
  return el("span", { class: "work-relation" },
    Object.hasOwn(RELATION_TEXT, relation ?? "") ? el("span", { class: "tag work-relation-text" }, ctx.t(RELATION_TEXT[relation])) : null,
    el("button", {
      type: "button",
      class: "work-select",
      "aria-pressed": String(relation === "work-selected"),
      "data-focus-key": `unit:${unit.id}:select`,
      on: { click },
    }, ctx.t("Select")));
}

function taskPanel(ctx, env, group, progress, rel) {
  const { task, units } = group;
  const card = (unit) => unitCard(unit, { ...env, cls: rel.get(unit.id), extra: (u) => selectControl(ctx, u, rel.get(u.id)) });
  return el("section", { class: "panel work-deps-task", "data-key": task.id },
    el("div", { class: "panel-head" },
      el("h2", null, refLink(task.issue, task.issue === null ? `#${task.id}` : task.issue.text, "work-issue"), " ", task.title),
      progress === undefined ? null : el("span", { class: "work-deps-progress" }, ctx.t("{ended} / {total} ended", progress))),
    el("div", { class: "panel-body work-deps-columns" }, COLUMNS.map(([steps, label]) => {
      const list = units.filter((u) => columnOf(u) === steps).sort(unitSort);
      return el("section", { class: "work-deps-column", "data-steps": steps },
        el("h3", null, ctx.t(label), " ", el("span", { class: "work-column-count" }, String(list.length))),
        list.length === 0 ? null : el("ul", { class: "work-cards" }, list.map(card)));
    })));
}

/**
 * The panels of the dependency layout: one per task with an unfinished unit,
 * ordered by task id, or one empty-state panel.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const units = state.blocks.units.units.filter((u) => u.ended === null);
  const projects = state.blocks.projects;
  const open = ctx.ui.get("work.open", []);
  const rel = relations(units, ctx.ui.get("work.selected", null));
  const progress = progressOf(state.blocks.demands);
  const tagProject = showProject(state);
  const env = { ctx, projects, tagProject, open };

  const groups = new Map();
  for (const unit of units) {
    if (!groups.has(unit.task.id)) {
      groups.set(unit.task.id, { task: unit.task, units: [] });
    }
    groups.get(unit.task.id).units.push(unit);
  }
  if (groups.size === 0) {
    return [{
      key: "deps-empty",
      signature: signature([ctx.lang]),
      build: () => el("section", { class: "panel", "data-key": "deps-empty" }, el("p", { class: "empty panel-body" }, ctx.t("No unfinished units"))),
    }];
  }
  return [...groups.values()].sort((a, b) => idOrder(a.task.id, b.task.id)).map((group) => {
    const ids = group.units.map((u) => u.id);
    const names = tagProject ? group.units.map((u) => projectName(projects, u.project)) : null;
    return {
      key: `task:${group.task.id}`,
      signature: signature([ctx.lang, group.units, progress.get(group.task.id), ids.map((id) => rel.get(id)),
        ids.filter((id) => open.includes(id)), tagProject, names]),
      build: () => taskPanel(ctx, env, group, progress.get(group.task.id), rel),
    };
  });
}
