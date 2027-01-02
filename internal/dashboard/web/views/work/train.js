// The merge train panel of the work view: per project its pause, and per
// target branch the branch's own state, the last landing, the segments and the
// queue in the order the server gives, and the units that block the branch. It
// reads the train and projects blocks and the stream project; it reads no
// `state.now`.

import { signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { itemText, messages as commonMessages, projectName, reasonHTML, refLink, showProject, vocab, waitNode } from "./common.js";

export const styles = ["views/work/train.css"];

const BRANCH_STATES = {
  normal: ["Healthy", "正常"],
  broken: ["Broken", "有故障"],
  paused: ["Paused", "已暂停"],
};

export const messages = Object.freeze({
  ...commonMessages,
  ...Object.fromEntries(Object.values(BRANCH_STATES)),
  "Merge train": "合并列车",
  "No merge train": "没有合并列车",
  "No target branches": "没有目标分支",
  "Last landed": "最近落地",
  "Segments on the train": "车上的合并段",
  "Queue": "队列",
  "Nothing on the train": "车上没有内容",
  "Nothing in the queue": "队列里没有内容",
  "Urgent": "加急",
  "Blocked by": "被挡住，因为",
  "Segments waiting: {n}": "等着的合并段：{n}",
  "Held unit": "搁置的单元",
});

function unitLine(unit, scope) {
  return [refLink(unit.issue, unit.issue === null ? `#${unit.id}` : unit.issue.text, "work-issue", `${scope}:${unit.id}:issue`), " ", el("span", { class: "work-title" }, unit.title)];
}

function item(ctx, it, scope) {
  return el("li", { class: "work-train-item row", "data-key": it.unit.id },
    el("span", { class: "work-train-unit" }, unitLine(it.unit, scope)),
    el("span", { class: "pill work-train-item-state" }, vocab(ctx, "train", it.state)),
    it.urgent
      ? el("span", { class: "pill pill-warn work-urgent", "data-urgent-key": it.unit.id }, el("span", { "aria-hidden": "true" }, "▲ "), ctx.t("Urgent"))
      : null,
    it.waiting === null ? null : waitNode(ctx, it.waiting),
    it.behind === null ? null : el("span", { class: "work-behind" }, ctx.t("behind {unit}", { unit: itemText(it.behind) })),
    ctx.time(el("span", { class: "work-time" }), it.since, "since"),
    it.check_request === null ? null : refLink(it.check_request, it.check_request.text, "tag work-check", `${scope}:${it.unit.id}:check`));
}

function itemList(ctx, scope, cls, label, items, emptyText) {
  return el("div", { class: cls },
    el("h4", null, ctx.t(label)),
    items.length === 0
      ? el("p", { class: "empty" }, ctx.t(emptyText))
      : el("ul", { class: "work-train-items" }, items.map((it) => item(ctx, it, `${scope}:${cls}`))));
}

function blocker(ctx, b, scope) {
  return el("li", { class: "work-train-blocker row row-attention", "data-key": b.unit.id },
    el("span", { class: "work-train-unit" }, el("span", { class: "work-blocked-by" }, ctx.t("Blocked by"), " "), unitLine(b.unit, `${scope}:blocker`)),
    ctx.time(el("span", { class: "work-time" }), b.since, "since"),
    el("span", { class: "work-segments-waiting" }, ctx.t("Segments waiting: {n}", { n: b.segments_waiting })),
    el("ul", { class: "work-holds" }, b.holds.map((h) => el("li", { class: "work-hold" },
      el("span", { class: "pill pill-warn" }, vocab(ctx, "hold", h.kind)),
      reasonHTML(h.reason_html, `${scope}:blocker:${b.unit.id}:hold:${h.kind}:${h.since}`)))));
}

function stateText(ctx, branch) {
  const state = branch.state;
  const since = state === "broken" ? branch.broken_since : null;
  const text = Object.hasOwn(BRANCH_STATES, state) ? ctx.t(BRANCH_STATES[state][0]) : String(state);
  return el("span", { class: ["pill", state !== "normal" && "pill-warn", "work-train-state"] },
    text, since === null ? null : [" ", ctx.time(el("span", { class: "work-time" }), since, "since")]);
}

function branchBlock(ctx, project, branch) {
  const scope = `${project.project}/${branch.target}`;
  return el("section", { class: "work-train-branch", "data-key": scope },
    el("div", { class: "work-train-branch-head" },
      el("h4", { class: "work-train-target" }, branch.target),
      stateText(ctx, branch),
      branch.last_landed === null ? null : el("span", { class: "work-last-landed" },
        ctx.t("Last landed"), " ", itemText(branch.last_landed.unit), " ",
        ctx.time(el("span", { class: "work-time" }), branch.last_landed.at, "ago"))),
    branch.blockers.length === 0 ? null : el("ul", { class: "work-train-blockers" }, branch.blockers.map((b) => blocker(ctx, b, scope))),
    itemList(ctx, scope, "work-train-segments", "Segments on the train", branch.segments, "Nothing on the train"),
    itemList(ctx, scope, "work-train-queue", "Queue", branch.queue, "Nothing in the queue"));
}

function projectBlock(ctx, env, project) {
  return el("div", { class: "work-train-project", "data-key": project.project },
    env.tagProject ? el("h3", { class: "work-train-project-name" }, projectName(env.projects, project.project)) : null,
    project.paused
      ? el("p", { class: "work-train-paused" }, el("span", { class: "pill pill-warn" }, ctx.t("Paused")),
        project.paused_since === null ? null : [" ", ctx.time(el("span", { class: "work-time" }), project.paused_since, "since")])
      : null,
    project.branches.length === 0
      ? el("p", { class: "empty" }, ctx.t("No target branches"))
      : project.branches.map((branch) => branchBlock(ctx, project, branch)));
}

/**
 * The panel of the merge train.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const train = state.blocks.train;
  const projects = state.blocks.projects;
  const env = { projects, tagProject: showProject(state) };
  return [{
    key: "train",
    signature: signature([ctx.lang, train, projects.projects.map((p) => [p.id, p.name]), env.tagProject]),
    build: () => el("section", { class: "panel work-train", "data-key": "train" },
      el("div", { class: "panel-head" }, el("h2", null, ctx.t("Merge train"))),
      el("div", { class: "panel-body" }, train.projects.length === 0
        ? el("p", { class: "empty" }, ctx.t("No merge train"))
        : train.projects.map((project) => projectBlock(ctx, env, project)))),
  }];
}
