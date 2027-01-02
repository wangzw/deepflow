// The usage view: the usage of the chosen 1, 7 or 30 days from the `usage`
// block.

import { MESSAGES as CHART_MESSAGES, chartPanel } from "./usage/chart.js";
import { MESSAGES as COMMON_MESSAGES, METRICS } from "./usage/common.js";
import { MESSAGES as PARTS_MESSAGES, partsPanel } from "./usage/parts.js";
import { MESSAGES as PROJECTS_MESSAGES, projectsPanel } from "./usage/projects.js";
import { MESSAGES as TASKS_MESSAGES, tasksPanel } from "./usage/tasks.js";
import { MESSAGES as TOTALS_MESSAGES, categoriesPanel, emptyPanel, rangePanel, totalsPanel } from "./usage/totals.js";

function hasUsage(summary) {
  return summary.total.runs > 0 || summary.in_progress !== null || summary.without_usage > 0 || summary.back_filled > 0;
}

function scopeOf(state, range) {
  const id = state.params.project;
  if (range === null || range.project === null || id === null) {
    return null;
  }
  const named = state.blocks.projects.projects.find((p) => p.id === id);
  return { id, name: named === undefined ? id : named.name };
}

export default {
  name: "usage",
  slot: "main",
  label: "Usage",
  messages: { zh: { "Usage": "用量", ...COMMON_MESSAGES, ...CHART_MESSAGES, ...TOTALS_MESSAGES, ...PROJECTS_MESSAGES, ...PARTS_MESSAGES, ...TASKS_MESSAGES } },
  styles: ["views/usage.css"],
  badge: () => null,
  panels(state, ctx) {
    const days = ctx.ui.get("usage.days", 1);
    const chosen = ctx.ui.get("usage.metric", METRICS[0]);
    const metric = METRICS.includes(chosen) ? chosen : METRICS[0];
    const range = state.blocks.usage.ranges.find((r) => r.days === days) ?? null;
    const top = rangePanel(ctx, { days, metric, range, scope: scopeOf(state, range) });
    if (range === null || !hasUsage(range.summary)) {
      return [top, emptyPanel(ctx)];
    }
    const panels = [top, totalsPanel(ctx, range.summary), categoriesPanel(ctx, range.summary, metric)];
    if (range.days > 1) {
      panels.push(chartPanel(ctx, range, metric));
    }
    if (range.service !== null) {
      panels.push(projectsPanel(ctx, range.service, range.summary.total));
    }
    if (range.project !== null) {
      panels.push(partsPanel(ctx, range.project, range.summary.total));
      if (range.project.tasks.length > 0) {
        panels.push(tasksPanel(ctx, range.project.tasks));
      }
    }
    return panels;
  },
};
