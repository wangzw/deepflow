// The merge train summary of the current view.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { itemLabel, joined, nowPanel, panelRoot, pill, sentence, timeMark } from "./common.js";
import { projectName } from "./model.js";
import { HOLD_KINDS, term, text } from "./vocab.js";

/** Chinese text of every English text of train.js. */
export const messages = Object.freeze({
  "Merge train": "合并列车",
  "Nothing on the merge train": "合并列车上没有东西",
  "Healthy": "正常",
  "Broken": "有故障",
  "Paused": "已暂停",
  "Segments on the train: {segments}, queued entries: {queued}": "车上的合并段：{segments}，排队的项：{queued}",
  "Last landed": "最近一次落地",
  "No landing yet": "还没有落地",
  "Blocking {unit}: {holds} {since}. Segments waiting behind: {n}": "挡着 {unit}：{holds} {since}。后面在等的合并段：{n}",
});

const BRANCH_STATES = Object.freeze({
  "normal": { label: text("Healthy"), tone: null },
  "broken": { label: text("Broken"), tone: "critical" },
  "paused": { label: text("Paused"), tone: "warn" },
});

function statePill(ctx, branch) {
  const known = Object.hasOwn(BRANCH_STATES, branch.state) ? BRANCH_STATES[branch.state] : null;
  return el("span", { class: "now-branch-state" },
    known === null ? pill(branch.state) : pill(ctx.t(known.label), { tone: known.tone }),
    branch.broken_since === null ? null : [" ", timeMark(ctx, branch.broken_since, "since")]);
}

function blockerLine(ctx, blocker, scope) {
  return el("li", { class: "now-blocker" }, sentence(ctx, text("Blocking {unit}: {holds} {since}. Segments waiting behind: {n}"), {
    unit: itemLabel(blocker.unit, scope),
    holds: joined(ctx, blocker.holds.map((h) => term(ctx, HOLD_KINDS, h.kind))),
    since: timeMark(ctx, blocker.since, "since"),
    n: ctx.fmt.number(blocker.segments_waiting),
  }));
}

function branchRow(ctx, project, branch) {
  return el("div", { class: [CLASS.row, "now-branch"], [ATTR.key]: `train.${project}.${branch.target}` },
    el("div", { class: "now-branch-head" },
      el("strong", { class: "now-branch-target" }, branch.target),
      statePill(ctx, branch),
      el("span", { class: "now-branch-counts" }, ctx.t("Segments on the train: {segments}, queued entries: {queued}", {
        segments: ctx.fmt.number(branch.segments.length),
        queued: ctx.fmt.number(branch.queue.length),
      })),
      el("span", { class: "now-branch-landing" },
        branch.last_landed === null
          ? ctx.t("No landing yet")
          : [ctx.t("Last landed"), " ", itemLabel(branch.last_landed.unit, `train.${project}.${branch.target}.landed`), " ", timeMark(ctx, branch.last_landed.at)])),
    branch.blockers.length === 0 ? null : el("ul", { class: "now-blockers" }, branch.blockers.map((b, i) => blockerLine(ctx, b, `train.${project}.${branch.target}.blocker.${i}`))));
}

function projectBlock(ctx, state, entry, named) {
  return el("div", { class: "now-train-project", [ATTR.key]: `train.${entry.project}` },
    named || entry.paused
      ? el("div", { class: "now-train-project-head" },
        named ? el("h3", { class: "now-train-project-name" }, projectName(state, entry.project)) : null,
        entry.paused
          ? el("span", { class: "now-train-paused" }, pill(ctx.t("Paused"), { tone: "warn" }),
            entry.paused_since === null ? null : [" ", timeMark(ctx, entry.paused_since, "since")])
          : null)
      : null,
    entry.branches.map((b) => branchRow(ctx, entry.project, b)));
}

/**
 * The panel `now-train`: per project one row per target branch with its
 * state, counts, last landing and blockers. A project heading shows only
 * when several projects have branches; a paused project is marked.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const all = state.blocks.train.projects;
  const entries = all.filter((p) => p.branches.length > 0 || p.paused);
  const named = all.filter((p) => p.branches.length > 0).length > 1;
  const parts = { lang: ctx.lang, entries, names: named ? entries.map((e) => projectName(state, e.project)) : null };
  return [nowPanel("train", parts, () => panelRoot(ctx, "train", { title: ctx.t("Merge train") },
    entries.length === 0 ? el("p", { class: CLASS.empty }, ctx.t("Nothing on the merge train")) : null,
    entries.map((e) => projectBlock(ctx, state, e, named))))];
}
