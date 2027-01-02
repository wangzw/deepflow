// The body panel with no conversation open: the conversations in the order
// pushed, and the form that creates one.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { handFocus, moveFocus, scopeName, warnIcon } from "./labels.js";
import { newKey } from "./outbox.js";
import { rowUnseen } from "./seen.js";

export const zh = {
  "No conversations yet.": "还没有对话。",
  "The text will be placed in the input of the conversation you choose or create.":
    "选定或新建对话之后，这段文字会放进它的输入框。",
  "Stopped": "已停止",
  "Discarding": "正在丢弃",
  "Unread": "未读",
  "Scope": "范围",
  "The scope cannot be changed after the conversation is created.": "范围选定之后不能更改。",
  "Create": "创建",
  "Cancel": "取消",
  "The service did not answer. Try again.": "服务没有应答，请重试。",
  "This project is not registered.": "这个项目没有登记。",
  "The request was not accepted.": "请求没有被接受。",
};

const FORM = "chat.new";

const PROBLEMS = {
  "dashboard.project-not-registered": (ctx) => ctx.t("This project is not registered."),
  "dashboard.invalid-request": (ctx) => ctx.t("The request was not accepted."),
};

/**
 * Opens the form that creates a conversation, with the page's project as the
 * scope, or Global when it has none. An open form stays as it is.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 */
export function openForm(state, ctx) {
  if (ctx.ui.get(FORM, null) === null) {
    ctx.ui.set(FORM, { project: state.params.project ?? "", key: newKey(), phase: null });
  }
}

async function create(ctx, form) {
  if (ctx.ui.get(FORM, null)?.phase === "sending") {
    return;
  }
  ctx.ui.set(FORM, { ...form, phase: "sending" });
  const result = await ctx.api.create({ key: form.key, project: form.project });
  if (result.ok && typeof result.body?.id === "string") {
    ctx.ui.set(FORM, null);
    handFocus("chat-create", "chat-back");
    ctx.navigate({ conversation: result.body.id });
    return;
  }
  const current = ctx.ui.get(FORM, null);
  if (current === null || current.key !== form.key) {
    return;
  }
  const type = result.problem?.type;
  ctx.ui.set(FORM, { ...current, phase: Object.hasOwn(PROBLEMS, type) ? type : "no-answer" });
}

function problemText(phase, ctx) {
  if (phase === "no-answer") {
    return ctx.t("The service did not answer. Try again.");
  }
  return Object.hasOwn(PROBLEMS, phase) ? PROBLEMS[phase](ctx) : null;
}

function scopeField(form, projects, state, ctx) {
  const choices = [{ id: "", name: scopeName("", state, ctx) }, ...projects];
  return el("label", { class: "chat-field" },
    el("span", null, ctx.t("Scope")),
    el("select", {
      class: "chat-scope",
      [ATTR.focusKey]: "chat-new-scope",
      "aria-disabled": form.phase === "sending" ? "true" : "false",
      on: {
        change: (event) => {
          if (form.phase === "sending") {
            event.target.value = form.project;
            return;
          }
          ctx.ui.set(FORM, { project: event.target.value, key: newKey(), phase: null });
        },
      },
    }, choices.map((c) => el("option", { value: c.id, selected: c.id === form.project }, c.name))));
}

function newForm(form, projects, state, ctx) {
  const problem = problemText(form.phase, ctx);
  return el("div", { class: "chat-new" },
    scopeField(form, projects, state, ctx),
    el("p", { class: "chat-scope-note" }, ctx.t("The scope cannot be changed after the conversation is created.")),
    problem === null ? null : el("p", { class: ["chat-new-error", "chat-warn"], role: "alert" }, warnIcon(), problem),
    el("div", { class: "chat-new-actions" },
      el("button", {
        type: "button",
        class: ["more", "chat-create"],
        [ATTR.focusKey]: "chat-create",
        "aria-disabled": form.phase === "sending" ? "true" : "false",
        on: { click: () => create(ctx, form) },
      }, ctx.t("Create")),
      el("button", {
        type: "button",
        class: ["more", "chat-cancel"],
        [ATTR.focusKey]: "chat-cancel",
        on: { click: () => { moveFocus("chat-new-open"); ctx.ui.set(FORM, null); } },
      }, ctx.t("Cancel"))));
}

function marks(row, ctx) {
  return [
    row.state === "replying" || row.state === "retrying" ? el("span", { class: ["pill", "chat-running"] }, ctx.t("Running")) : null,
    row.state === "stopped" ? el("span", { class: ["pill", "pill-warn", "chat-stopped"] }, warnIcon(), ctx.t("Stopped")) : null,
    row.state === "discarding" ? el("span", { class: ["tag", "chat-discarding"] }, ctx.t("Discarding")) : null,
  ];
}

function rowNode(row, unread, state, ctx) {
  return el("li", { class: "chat-list-item", [ATTR.key]: row.id },
    el("button", {
      type: "button",
      class: "chat-row",
      [ATTR.focusKey]: `chat-row:${row.id}`,
      on: { click: () => ctx.navigate({ conversation: row.id }) },
    },
      unread ? el("span", { class: "chat-unread" }, el("span", { class: "chat-vh" }, ctx.t("Unread"))) : null,
      el("span", { class: "chat-row-title" }, row.title === "" ? ctx.t("New conversation") : row.title),
      el("span", { class: "chat-row-meta" },
        el("span", { class: ["tag", "chat-row-scope"] }, scopeName(row.project, state, ctx)),
        ctx.time(el("span", { class: "chat-row-time" }), row.active_at, "ago"),
        marks(row, ctx))));
}

function pendingSeed(ctx) {
  const seed = ctx.ui.get("chat.seed", null);
  return seed !== null && seed.seq !== ctx.ui.get("chat.seed-done", null);
}

/**
 * The panel `chat-body` in list mode. Its signature holds what is pushed, the
 * form, the unread flags and whether words wait for a conversation, never
 * `state.now`: time marks are refreshed by the skeleton.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel}
 */
export function listPanel(state, ctx) {
  const rows = state.blocks.conversations?.conversations ?? [];
  const projects = state.blocks.projects?.projects ?? [];
  const form = ctx.ui.get(FORM, null);
  const waiting = pendingSeed(ctx);
  const unread = rows.map((row) => rowUnseen(row, ctx));
  return {
    key: "chat-body",
    signature: signature([ctx.lang, rows, projects, form, waiting, unread]),
    build: () => el("section", { class: ["chat-panel", "chat-body", "chat-list-body"] },
      waiting ? el("p", { class: "chat-seed-note", role: "status" },
        ctx.t("The text will be placed in the input of the conversation you choose or create.")) : null,
      form === null ? null : newForm(form, projects, state, ctx),
      rows.length === 0 ? el("p", { class: "empty" }, ctx.t("No conversations yet.")) : null,
      rows.length === 0 ? null : el("ul", { class: "chat-list", [ATTR.scrollKey]: "chat-list" },
        rows.map((row, i) => rowNode(row, unread[i], state, ctx)))),
  };
}
