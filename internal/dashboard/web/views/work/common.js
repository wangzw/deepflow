// Helpers the parts of the work view share: the texts of the closed
// vocabularies, object and unit texts, links, server HTML, ordering and the
// project tag rule.

import { el, insertServerHTML } from "../../lib/dom.js";

/** Stages in column order. */
export const STAGES = Object.freeze(["queued", "in-progress", "in-review", "ready", "done"]);

// Each vocabulary maps a wire value to [English text, Chinese text]. `waitKind`
// is the text of a wait whose object is null, for the kinds whose `wait` text
// names one: the kind alone.
const VOCAB = {
  stage: {
    queued: ["Queued", "排队"],
    "in-progress": ["In progress", "进行中"],
    "in-review": ["In review", "评审中"],
    ready: ["Ready to land", "待落地"],
    done: ["Ended", "已结束"],
  },
  status: {
    planning: ["Planning", "待计划"],
    "plan-pending": ["Plan pending", "计划待生效"],
    "to-start": ["To start", "待开工"],
    implementing: ["Implementing", "实施中"],
    "in-review": ["In review", "评审中"],
    approved: ["Approved", "已批准"],
    "on-train": ["On the train", "在合并列车上"],
    "boarding-problem": ["Boarding problem", "处理上车问题"],
    ended: ["Ended", "已结束"],
  },
  end: {
    landed: ["Landed", "已落地"],
    completed: ["Completed", "已完成"],
    cancelled: ["Cancelled", "已撤销"],
  },
  attention: {
    held: ["On hold", "搁置中"],
    rework: ["Rework", "返工"],
    "boarding-problem": ["Boarding problem", "处理上车问题"],
    "iteration-limit": ["Iteration limit reached", "到了迭代上限"],
  },
  priority: {
    high: ["High priority", "优先"],
    normal: ["Normal priority", "普通"],
  },
  train: {
    queued: ["Queued", "排队"],
    building: ["Building", "构建中"],
    "awaiting-answer": ["Awaiting an answer", "等答复"],
    "awaiting-check": ["Awaiting a check", "等待检查"],
    checking: ["Checking", "检查中"],
    passed: ["Passed", "已通过"],
    failed: ["Failed", "已失败"],
  },
  hold: {
    halted: ["Halted", "已停下"],
    "re-review": ["Re-review", "重新评审"],
    "user-pause": ["Paused by the user", "用户暂停"],
    conflict: ["Conflict", "冲突"],
    architect: ["Held by the architect", "architect 搁置"],
    "iteration-limit": ["Iteration limit reached", "到了迭代上限"],
    pending: ["Waiting for an answer", "等待答复"],
    other: ["Held", "搁置"],
  },
  wait: {
    action: ["Action: {object}", "动作：{object}"],
    run: ["Run: {object}", "运行：{object}"],
    session: ["Session: {object}", "会话：{object}"],
    item: ["{object}", "{object}"],
    pending: ["Pending item: {object}", "待定事项：{object}"],
    hold: ["Hold on {object}", "搁置着：{object}"],
    "user-pause": ["Paused by the user", "用户暂停"],
    "dispatch-stop": ["Dispatch is stopped", "停止派发"],
    "scheduled-resume": ["Scheduled resume", "到点恢复"],
    "engineer-quota": ["Engineer quota", "engineer 的名额"],
    "check-capacity": ["Check capacity", "检查的容量"],
    "target-broken": ["Target branch is broken", "目标分支有故障"],
    "train-entry": ["Boarding entry: {object}", "上车项：{object}"],
    segment: ["Segment: {object}", "合并段：{object}"],
    "stall-record": ["Stall record", "停滞记录"],
    other: ["Other: {detail}", "其他：{detail}"],
  },
  waitKind: {
    action: ["Action", "动作"],
    run: ["Run", "运行"],
    session: ["Session", "会话"],
    item: ["Item", "条目"],
    pending: ["Pending item", "待定事项"],
    hold: ["Hold", "搁置"],
    "train-entry": ["Boarding entry", "上车项"],
    segment: ["Segment", "合并段"],
  },
  session: {
    architect: ["architect", "architect"],
    engineer: ["engineer", "engineer"],
    reviewer: ["reviewer", "reviewer"],
    triager: ["triager", "triager"],
    dispatcher: ["dispatcher", "dispatcher"],
    assistant: ["assistant", "助理"],
    other: ["session", "会话"],
  },
  dependency: {
    dependency: ["Depends on", "依赖"],
    wait: ["Waits for", "等待"],
  },
  limit: {
    plan: ["limits planning", "限制计划"],
    start: ["limits starting", "限制开工"],
    board: ["limits boarding", "限制上车"],
  },
};

const OWN = {
  "Execution environment": "执行环境",
  "Unnamed object": "未命名的对象",
  "{text}, step {step}": "{text}，步骤 {step}",
  "behind {unit}": "排在 {unit} 后面",
  "Met": "已满足",
  "Not met": "未满足",
  "Set by the user": "用户设置",
  "Asked by {who}": "{who} 提出",
  "Running": "运行中",
};

/**
 * The Chinese texts of the vocabularies in this file, English text to Chinese.
 * Parts merge them into their own fragment.
 */
export const messages = Object.freeze({
  ...OWN,
  ...Object.fromEntries(Object.values(VOCAB).flatMap((set) => Object.values(set))),
});

/**
 * The text of a vocabulary value; a value outside the set is shown as it is.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {keyof VOCAB} set
 * @param {string} value
 * @param {Object<string, *>} [params]
 * @returns {string}
 */
export function vocab(ctx, set, value, params) {
  return Object.hasOwn(VOCAB[set], value) ? ctx.t(VOCAB[set][value][0], params) : String(value);
}

/**
 * A link to `ref.url` showing `text` when the URL is an absolute http or https
 * one, else the plain text. `focusKey`, when given, is the link's
 * `data-focus-key`.
 *
 * @param {{url: string}|null} ref
 * @param {string} text
 * @param {string} [cls]
 * @param {string} [focusKey]
 * @returns {HTMLElement}
 */
export function refLink(ref, text, cls, focusKey) {
  let href = null;
  try {
    const url = new URL(ref === null ? "" : ref.url);
    href = url.protocol === "http:" || url.protocol === "https:" ? url.href : null;
  } catch {
    href = null;
  }
  return href === null
    ? el("span", { class: cls }, text)
    : el("a", { class: cls, href, rel: "noopener noreferrer", "data-focus-key": focusKey }, text);
}

/**
 * A `div` of class `work-reason` holding server HTML through
 * insertServerHTML. Its links get the focus keys `<key>:link:<n>:<href>`,
 * `<n>` numbering the links with the same address from 1, so `key` must be
 * unique on the page.
 *
 * @param {string} html
 * @param {string} key
 * @returns {HTMLElement}
 */
export function reasonHTML(html, key) {
  const box = insertServerHTML(el("div", { class: "work-reason" }), html);
  const seen = new Map();
  for (const a of box.querySelectorAll("a")) {
    const href = a.getAttribute("href");
    seen.set(href, (seen.get(href) ?? 0) + 1);
    a.setAttribute("data-focus-key", `${key}:link:${seen.get(href)}:${href}`);
  }
  return box;
}

/**
 * The text of an item label or a unit: its issue text (else `#<id>`) and its
 * title, which is also the text `ctx.talk` gets for a unit.
 *
 * @param {{id: string, issue: {text: string}|null, title: string}} item
 * @returns {string}
 */
export function itemText(item) {
  return `${item.issue === null ? `#${item.id}` : item.issue.text} ${item.title}`;
}

/**
 * The text of the object a wait points at; an identifier is never shown.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {{kind: string, title: string, item: object|null}|null} object
 * @returns {string}
 */
export function objectText(ctx, object) {
  if (object === null) {
    return ctx.t("Unnamed object");
  }
  if (object.kind === "sandbox") {
    return ctx.t("Execution environment");
  }
  if (object.kind === "item" && object.item !== null) {
    return itemText(object.item);
  }
  return object.title === "" ? ctx.t("Unnamed object") : object.title;
}

/**
 * The text of a session label: its kind and the item it works on.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {{kind: string, item: object|null}} session
 * @returns {string}
 */
export function sessionText(ctx, session) {
  const kind = vocab(ctx, "session", session.kind);
  return session.item === null ? kind : `${kind} (${itemText(session.item)})`;
}

/**
 * One fact of waiting as a span: its text, which names no object when the
 * object is null, and the times it carries as live time marks.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {object} wait
 * @param {string} [cls]
 * @returns {HTMLElement}
 */
export function waitNode(ctx, wait, cls = "work-wait") {
  const set = wait.object === null && Object.hasOwn(VOCAB.waitKind, wait.kind) ? "waitKind" : "wait";
  let text = vocab(ctx, set, wait.kind, { object: objectText(ctx, wait.object), detail: wait.detail });
  if (wait.step !== "") {
    text = ctx.t("{text}, step {step}", { text, step: wait.step });
  }
  const node = el("span", { class: cls }, text);
  if (wait.since !== null) {
    node.append(" ", ctx.time(el("span", { class: "work-time" }), wait.since, "since"));
  }
  if (wait.until !== null) {
    node.append(" ", ctx.time(el("span", { class: "work-time" }), wait.until, "until"));
  }
  return node;
}

/**
 * The name of a project from the `projects` block; the id when it is not there.
 *
 * @param {{projects: {id: string, name: string}[]}} block
 * @param {string} id
 * @returns {string}
 */
export function projectName(block, id) {
  return block.projects.find((p) => p.id === id)?.name ?? id;
}

/** Whether cards and headings carry a project tag: the stream is not narrowed and there is more than one project. */
export function showProject(state) {
  return state.params.project === null && state.blocks.projects.projects.length > 1;
}

/** Orders ids numerically, then as text. */
export function idOrder(a, b) {
  return Number(a) - Number(b) || (a < b ? -1 : a > b ? 1 : 0);
}

/**
 * Orders units of a column: attention first, then high priority, then the
 * longest in the status, then the numeric id.
 *
 * @param {object} a
 * @param {object} b
 * @returns {number}
 */
export function unitSort(a, b) {
  return (b.attention.length > 0) - (a.attention.length > 0) ||
    (b.priority === "high") - (a.priority === "high") ||
    Date.parse(a.status_since) - Date.parse(b.status_since) ||
    idOrder(a.id, b.id);
}

/** Orders the ended units: newest end first, then the numeric id. */
export function endedSort(a, b) {
  const at = (u) => Date.parse(u.ended_at ?? "") || 0;
  return at(b) - at(a) || idOrder(a.id, b.id);
}
