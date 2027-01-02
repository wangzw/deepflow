// Discarding the open conversation: the menu in the bar's header, the
// confirmation and the request.

import { el } from "../../lib/dom.js";
import { ATTR } from "../../lib/contract.js";
import { handFocus, moveFocus, warnIcon } from "./labels.js";
import { draftKey, newKey, storeKey } from "./outbox.js";

export const zh = {
  "Menu": "菜单",
  "Discard this conversation": "丢弃这段对话",
  "Discard this conversation? It cannot be recovered. What the assistant has already done is not undone.":
    "丢弃这段对话？丢弃之后不能恢复。助理已经做成的事不撤销。",
  "The assistant is running and will be stopped at once; what is not done yet will not be done.":
    "助理正在运行，会立即终止，没有做成的不再做",
  "Discard": "丢弃",
  "The conversation was not discarded.": "这段对话没有丢弃。",
};

const RUNNING = new Set(["replying", "retrying"]);

const GONE = new Set(["dashboard.conversation-not-found", "dashboard.conversation-discarded"]);

const stateKey = (id) => `chat.discard:${id}`;
const MENU_KEY = "chat-menu-summary";

async function discard(ctx, id) {
  const key = ctx.ui.get(stateKey(id), null)?.key ?? newKey();
  ctx.ui.set(stateKey(id), { key, phase: "sending" });
  const result = await ctx.api.discard(id, { key });
  if (result.ok || GONE.has(result.problem?.type)) {
    ctx.local.set(draftKey(id), "");
    ctx.local.set(storeKey(id), []);
    ctx.ui.set(stateKey(id), null);
    handFocus(MENU_KEY, "chat-new-open");
    ctx.navigate({ conversation: null });
    return;
  }
  ctx.ui.set(stateKey(id), { key, phase: "failed" });
}

function dialog(ctx, id, running) {
  const node = el("dialog", {
    class: "chat-discard-dialog",
    "aria-labelledby": "chat-discard-text",
    on: { close: () => moveFocus(MENU_KEY) },
  },
    el("p", { class: "chat-discard-text", id: "chat-discard-text" },
      ctx.t("Discard this conversation? It cannot be recovered. What the assistant has already done is not undone.")),
    running
      ? el("p", { class: "chat-discard-extra" },
        ctx.t("The assistant is running and will be stopped at once; what is not done yet will not be done."))
      : null,
    el("div", { class: "chat-discard-actions" },
      el("button", {
        type: "button",
        class: ["more", "chat-discard-cancel"],
        [ATTR.focusKey]: "chat-discard-cancel",
        autofocus: true,
        on: { click: () => node.close() },
      }, ctx.t("Cancel")),
      el("button", {
        type: "button",
        class: ["more", "chat-discard-confirm"],
        [ATTR.focusKey]: "chat-discard-confirm",
        on: { click: () => { node.close(); discard(ctx, id); } },
      }, ctx.t("Discard"))));
  return node;
}

function menu(ctx, id, dialogNode) {
  return el("details", { class: "chat-menu", [ATTR.openKey]: `chat-menu:${id}` },
    el("summary", { class: "more", [ATTR.focusKey]: MENU_KEY }, ctx.t("Menu")),
    el("div", { class: "chat-menu-items" },
      el("button", {
        type: "button",
        class: ["more", "chat-discard-open"],
        [ATTR.focusKey]: "chat-discard-open",
        on: {
          click: (event) => {
            event.target.closest("details").open = false;
            dialogNode.showModal();
          },
        },
      }, ctx.t("Discard this conversation"))));
}

/**
 * The part of the header that discards: the menu, its confirmation dialog
 * and, after a discard that did not happen, the message with its retry. An
 * empty list for a conversation that is gone.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("./timeline.js").Tail}
 */
export function discardMenu(state, ctx) {
  const id = state.params.conversation;
  const row = (state.blocks.conversations?.conversations ?? []).find((r) => r.id === id);
  const running = row !== undefined && RUNNING.has(row.state);
  const phase = ctx.ui.get(stateKey(id), null)?.phase ?? null;
  const gone = state.conversation?.gone === true;
  return {
    signature: [ctx.lang, id, running, phase, gone],
    build() {
      if (gone) {
        return [];
      }
      const dialogNode = dialog(ctx, id, running);
      return [
        menu(ctx, id, dialogNode),
        dialogNode,
        phase === "failed"
          ? el("div", { class: "chat-discard-failure" },
            el("p", { class: ["chat-discard-error", "chat-warn"], role: "alert" },
              warnIcon(), ctx.t("The conversation was not discarded.")),
            el("button", {
              type: "button",
              class: ["more", "chat-discard-retry"],
              [ATTR.focusKey]: "chat-discard-retry",
              on: { click: () => { moveFocus(MENU_KEY); discard(ctx, id); } },
            }, ctx.t("Retry")))
          : null,
      ];
    },
  };
}
