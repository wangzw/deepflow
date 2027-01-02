// The expanded detail of a unit row: a two-column field table.
//
// Exports: unitDetail, messages.

import { el } from "../../lib/dom.js";
import { itemLabel, refNode, serverHTML, sessionLabel, timeMark } from "./common.js";
import { HOLD_KINDS, STEPS, term, text } from "./vocab.js";

const PRIORITIES = Object.freeze({
  "high": text("High"),
  "normal": text("Normal"),
});

const DEPENDENCY_KINDS = Object.freeze({
  "dependency": text("Dependency"),
  "wait": text("Wait"),
});

const LIMITS = Object.freeze({
  "plan": text("Holds back planning"),
  "start": text("Holds back starting"),
  "board": text("Holds back boarding"),
});

/** Chinese text of every English text of unit-detail.js. */
export const messages = Object.freeze({
  "High": "优先",
  "Normal": "普通",
  "Dependency": "依赖",
  "Wait": "等待",
  "Holds back planning": "不满足就不能计划",
  "Holds back starting": "不满足就不能开工",
  "Holds back boarding": "不满足就不能上车",
  "Met": "已满足",
  "Not met": "未满足",
  "Task": "任务",
  "Demand": "需求",
  "Issue": "issue",
  "Priority": "优先级",
  "Work items": "工作项",
  "{done} of {total} done": "完成 {done} 个，共 {total} 个",
  "Dependencies and waits": "依赖和等待",
  "Holds": "搁置",
  "Placed by the user": "用户搁置的",
  "Placed by the engine": "引擎搁置的",
  "Unanswered questions": "没有答复的问题",
  "Asked": "提出",
  "Asked by": "提出者",
  "Blocks": "挡着的单元",
  "Tokens": "token",
  "Input {input}, output {output}, cache read {read}, cache write {write}": "输入 {input}，输出 {output}，缓存读 {read}，缓存写 {write}",
});

function field(label, ...value) {
  return [el("dt", null, label), el("dd", null, ...value)];
}

function list(items) {
  return el("ul", { class: "now-detail-list" }, items.map((item) => el("li", null, item)));
}

function dependency(ctx, d, scope) {
  return [
    term(ctx, DEPENDENCY_KINDS, d.kind), " ", itemLabel(d.on, scope),
    d.step === "" ? null : [" ", term(ctx, STEPS, d.step)],
    " ", term(ctx, LIMITS, d.limits),
    " ", el("span", { class: ["now-met", d.met ? "now-met-yes" : "now-met-no"] }, ctx.t(d.met ? "Met" : "Not met")),
  ];
}

function hold(ctx, h, scope) {
  return [
    el("span", { class: "tag" }, term(ctx, HOLD_KINDS, h.kind)), " ",
    serverHTML(h.reason_html, scope), " ",
    ctx.t(h.by_user ? "Placed by the user" : "Placed by the engine"), " ",
    timeMark(ctx, h.since, "since"),
  ];
}

function question(ctx, q, scope) {
  return [
    serverHTML(q.html, scope), " ",
    q.by === null ? ctx.t("Asked") : [ctx.t("Asked by"), " ", sessionLabel(ctx, q.by, scope)], " ",
    timeMark(ctx, q.asked_at, "ago"),
  ];
}

function tokens(ctx, counts) {
  const total = counts.input + counts.output + counts.cache_read + counts.cache_write;
  const title = ctx.t("Input {input}, output {output}, cache read {read}, cache write {write}", {
    input: ctx.fmt.tokens(counts.input),
    output: ctx.fmt.tokens(counts.output),
    read: ctx.fmt.tokens(counts.cache_read),
    write: ctx.fmt.tokens(counts.cache_write),
  });
  return el("span", { title }, ctx.fmt.tokens(total));
}

/**
 * The detail of unit `u` as a field table: its task and demand, issue link,
 * priority, work item counts, dependencies and waits, holds with their
 * reasons, unanswered questions, the units it blocks, and its token total
 * (the sum of the four counts, each in the `title`). Empty lists and absent
 * values leave their field out.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} u A unit of the units block.
 * @returns {HTMLElement}
 */
export function unitDetail(ctx, u) {
  const scope = `unit.${u.project}.${u.id}`;
  return el("dl", { class: "now-fields" },
    field(ctx.t("Task"), itemLabel(u.task, `${scope}.task`)),
    u.demand === null ? null : field(ctx.t("Demand"), `${u.demand.id} ${u.demand.title}`),
    u.issue === null ? null : field(ctx.t("Issue"), refNode(u.issue, `now.link.${scope}.issue`)),
    field(ctx.t("Priority"), term(ctx, PRIORITIES, u.priority)),
    field(ctx.t("Work items"), ctx.t("{done} of {total} done", {
      done: ctx.fmt.number(u.work_items.done),
      total: ctx.fmt.number(u.work_items.total),
    })),
    u.dependencies.length === 0 ? null :
      field(ctx.t("Dependencies and waits"), list(u.dependencies.map((d) => dependency(ctx, d, `${scope}.dependency.${d.kind}.${d.step}.${d.limits}`)))),
    u.holds.length === 0 ? null : field(ctx.t("Holds"), list(u.holds.map((h) => hold(ctx, h, `${scope}.hold.${h.kind}.${h.since}`)))),
    u.questions.length === 0 ? null :
      field(ctx.t("Unanswered questions"), list(u.questions.map((q) => question(ctx, q, `${scope}.question.${q.by === null ? "" : q.by.id}.${q.asked_at}`)))),
    u.blocks.length === 0 ? null : field(ctx.t("Blocks"), list(u.blocks.map((b, i) => itemLabel(b, `${scope}.blocks.${i}`)))),
    u.tokens === null ? null : field(ctx.t("Tokens"), tokens(ctx, u.tokens)));
}
