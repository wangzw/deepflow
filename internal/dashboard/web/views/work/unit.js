// The unit card of the work view, shared by the board and the dependency
// layout. The open state of a card is the UI key `work.open` (an array of unit
// ids), so a rebuilt panel keeps it.

import { el } from "../../lib/dom.js";
import { itemText, messages as commonMessages, projectName, reasonHTML, refLink, sessionText, vocab, waitNode } from "./common.js";

export const styles = ["views/work/unit.css"];

export const messages = Object.freeze({
  ...commonMessages,
  "Task": "任务",
  "Demand": "需求",
  "Issue": "issue",
  "Priority": "优先级",
  "Work items": "工作项",
  "{done} / {total}": "{done} / {total}",
  "Waiting": "在等",
  "Ends at": "最终在等",
  "Through": "经过",
  "Dependencies": "依赖",
  "Holds": "搁置",
  "Questions": "没有答复的问题",
  "Blocks": "挡着",
  "Tokens": "token",
  "Input": "输入",
  "Output": "输出",
  "Cache read": "缓存读取",
  "Cache write": "缓存写入",
  "Talk about it": "在对话里谈",
});

function field(ctx, label, ...content) {
  return [el("dt", null, ctx.t(label)), el("dd", null, ...content)];
}

function list(cls, items, build) {
  return items.length === 0 ? null : el("ul", { class: cls }, items.map(build));
}

function dependency(ctx, dep) {
  return el("li", { class: ["work-dep", !dep.met && "work-unmet"] },
    vocab(ctx, "dependency", dep.kind), " ", itemText(dep.on),
    dep.step === "" ? null : ` · ${dep.step}`,
    ` · ${vocab(ctx, "limit", dep.limits)} · `,
    el("span", { class: "work-met" }, el("span", { "aria-hidden": "true" }, dep.met ? "✓ " : "✗ "), ctx.t(dep.met ? "Met" : "Not met")));
}

function hold(ctx, h, key) {
  return el("li", { class: "work-hold" },
    el("span", { class: ["pill", h.kind === "iteration-limit" && "pill-warn"] }, vocab(ctx, "hold", h.kind)),
    h.by_user ? el("span", { class: "tag" }, ctx.t("Set by the user")) : null,
    " ", ctx.time(el("span", { class: "work-time" }), h.since, "since"),
    reasonHTML(h.reason_html, key));
}

function question(ctx, q, key) {
  return el("li", { class: "work-question" },
    reasonHTML(q.html, key),
    el("span", { class: "work-meta" },
      q.by === null ? null : [ctx.t("Asked by {who}", { who: sessionText(ctx, q.by) }), " "],
      ctx.time(el("span", { class: "work-time" }), q.asked_at, "ago")));
}

function waiting(ctx, w) {
  return [
    list("work-waits", w.facts, (fact) => el("li", null, waitNode(ctx, fact))),
    w.behind === null ? null : el("p", null, ctx.t("behind {unit}", { unit: itemText(w.behind) })),
    w.since === null ? null : el("p", null, ctx.time(el("span", { class: "work-time" }), w.since, "since")),
    w.end === null ? null : el("p", null, ctx.t("Ends at"), " ", waitNode(ctx, w.end, "work-wait-end")),
    w.via.length === 0 ? null : el("p", null, ctx.t("Through"), " ", w.via.map(itemText).join(", ")),
  ];
}

function detail(ctx, unit) {
  const items = unit.work_items;
  const tokens = unit.tokens;
  const rows = [
    field(ctx, "Task", refLink(unit.task.issue, itemText(unit.task), undefined, `unit:${unit.id}:task`)),
    unit.demand === null ? null : field(ctx, "Demand", unit.demand.title),
    unit.issue === null ? null : field(ctx, "Issue", refLink(unit.issue, itemText(unit), undefined, `unit:${unit.id}:detail-issue`)),
    field(ctx, "Priority", vocab(ctx, "priority", unit.priority)),
    field(ctx, "Work items", el("span", { class: "work-items" },
      items.total > 0 ? el("progress", { class: "progress", value: items.done, max: items.total }) : null,
      ctx.t("{done} / {total}", { done: items.done, total: items.total }))),
    unit.waiting === null ? null : field(ctx, "Waiting", waiting(ctx, unit.waiting)),
    unit.dependencies.length === 0 ? null : field(ctx, "Dependencies", list("work-deps-list", unit.dependencies, (d) => dependency(ctx, d))),
    unit.holds.length === 0 ? null : field(ctx, "Holds", list("work-holds", unit.holds, (h) => hold(ctx, h, `unit:${unit.id}:hold:${h.kind}:${h.since}`))),
    unit.questions.length === 0 ? null : field(ctx, "Questions", list("work-questions", unit.questions,
      (q) => question(ctx, q, `unit:${unit.id}:question:${q.by === null ? "" : q.by.id}:${q.asked_at}`))),
    unit.blocks.length === 0 ? null : field(ctx, "Blocks", list("work-blocks", unit.blocks, (b) => el("li", { class: "work-blocked" }, itemText(b)))),
    tokens === null ? null : field(ctx, "Tokens", el("ul", { class: "work-tokens" },
      [["Input", tokens.input], ["Output", tokens.output], ["Cache read", tokens.cache_read], ["Cache write", tokens.cache_write]]
        .map(([label, n]) => el("li", null, `${ctx.t(label)} ${ctx.fmt.tokens(n)}`)))),
  ];
  return el("div", { class: "work-detail" },
    el("dl", { class: "work-fields" }, rows),
    el("button", { type: "button", class: "work-talk", "data-focus-key": `unit:${unit.id}:talk`, on: { click: () => ctx.talk(itemText(unit)) } },
      ctx.t("Talk about it")));
}

function marks(ctx, unit) {
  return [
    unit.attention.map((a) => el("span", { class: "pill pill-warn work-mark" },
      el("span", { "aria-hidden": "true" }, "▲ "), vocab(ctx, "attention", a))),
    unit.priority === "high" ? el("span", { class: "tag" }, vocab(ctx, "priority", "high")) : null,
    unit.running ? el("span", { class: "work-running" }, el("span", { "aria-hidden": "true" }, "● "), ctx.t("Running")) : null,
  ];
}

/**
 * The card of a unit. `env` holds `ctx`, `projects` (the projects block),
 * `tagProject` (show the project tag), `open` (the ids in `work.open`) and
 * `extra(unit)`, which returns an element for the card's head or null.
 *
 * @param {object} unit
 * @param {{ctx: object, projects: object, tagProject: boolean, open: string[], extra?: (unit: object) => Element|null, cls?: string}} env
 * @returns {HTMLElement}
 */
export function unitCard(unit, env) {
  const { ctx } = env;
  const isOpen = env.open.includes(unit.id);
  const ended = unit.ended !== null;
  const since = ended ? unit.ended_at : unit.status_since;
  const toggle = () => {
    const now = ctx.ui.get("work.open", []);
    ctx.ui.set("work.open", now.includes(unit.id) ? now.filter((id) => id !== unit.id) : [...now, unit.id]);
  };
  const first = !isOpen && unit.waiting !== null && unit.waiting.facts.length > 0 ? unit.waiting : null;
  return el("li", { class: ["work-card", env.cls], "data-key": unit.id },
    el("div", { class: ["row", "work-head", unit.attention.length > 0 && "row-attention"] },
      el("button", { type: "button", class: "work-expand", "aria-expanded": String(isOpen), "data-focus-key": `unit:${unit.id}:expand`, on: { click: toggle } },
        el("span", { class: "work-chevron", "aria-hidden": "true" }, isOpen ? "▾" : "▸"),
        el("span", { class: "work-title" }, unit.title)),
      refLink(unit.issue, unit.issue === null ? `#${unit.id}` : unit.issue.text, "work-issue", `unit:${unit.id}:issue`),
      el("span", { class: ["pill", `stage-${unit.stage}`] }, ended ? vocab(ctx, "end", unit.ended) : vocab(ctx, "status", unit.status)),
      marks(ctx, unit),
      env.tagProject ? el("span", { class: "tag work-project" }, projectName(env.projects, unit.project)) : null,
      since === null ? null : ctx.time(el("span", { class: "work-time" }), since, ended ? "ago" : "since"),
      env.extra === undefined ? null : env.extra(unit)),
    first === null ? null : el("p", { class: "work-waitline" }, waitNode(ctx, first.facts[0]),
      first.behind === null ? null : ` · ${ctx.t("behind {unit}", { unit: itemText(first.behind) })}`),
    isOpen ? detail(ctx, unit) : null);
}
