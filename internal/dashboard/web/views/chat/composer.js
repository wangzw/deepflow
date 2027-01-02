// The panel with the input: the draft, the keys that send, and the words a
// view hands over through ctx.talk.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { draftKey, joinDraft, refillKey, send } from "./outbox.js";

export const zh = {
  "Message": "消息",
  "Send": "发送",
};

const MAX_ROWS = 8;

const rowsOf = (text) => Math.min(MAX_ROWS, text.split("\n").length);

/**
 * Applies the words handed over by `ctx.talk` that this view has not used:
 * they join the draft on a new line, and the hand-over is recorded as used.
 *
 * @returns {{draft: string, handedOver: boolean}}
 */
function takeSeed(ctx, id, draft) {
  const seed = ctx.ui.get("chat.seed", null);
  if (seed === null || seed.seq === ctx.ui.get("chat.seed-done", null)) {
    return { draft, handedOver: false };
  }
  const joined = joinDraft(draft, seed.text);
  ctx.local.set(draftKey(id), joined);
  ctx.ui.set("chat.seed-done", seed.seq);
  return { draft: joined, handedOver: true };
}

function composer(ctx, id) {
  const stored = ctx.local.get(draftKey(id));
  const { draft, handedOver } = takeSeed(ctx, id, typeof stored === "string" ? stored : "");
  const input = el("textarea", {
    class: "chat-input",
    rows: rowsOf(draft),
    autofocus: handedOver,
    "aria-label": ctx.t("Message"),
    [ATTR.focusKey]: `chat-input:${id}`,
    on: {
      input: () => {
        ctx.local.set(draftKey(id), input.value);
        input.rows = rowsOf(input.value);
      },
      keydown: (event) => {
        if (event.key === "Enter" && !event.shiftKey && !event.isComposing && event.keyCode !== 229) {
          event.preventDefault();
          submit();
        }
      },
    },
  });
  input.value = draft;
  function submit() {
    const text = input.value.trim();
    if (text === "") {
      return;
    }
    input.value = "";
    input.rows = 1;
    ctx.local.set(draftKey(id), "");
    send(ctx, id, text);
  }
  return el("div", { class: ["chat-panel", "chat-composer"] }, input,
    el("button", { type: "button", class: ["more", "chat-send"], [ATTR.focusKey]: "chat-send", on: { click: submit } }, ctx.t("Send")));
}

/**
 * The panel `chat-composer`, or null when no conversation is open or it is
 * gone. Its signature holds the conversation, the hand-over and the put-back
 * counter, never the typed text, so an update does not rebuild the input.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel|null}
 */
export function composerPanel(state, ctx) {
  const id = state.params.conversation;
  if (id === null || state.conversation?.id !== id || state.conversation.gone) {
    return null;
  }
  const seed = ctx.ui.get("chat.seed", null);
  return {
    key: "chat-composer",
    signature: signature([ctx.lang, id, seed?.seq ?? 0, ctx.ui.get(refillKey(id), 0)]),
    build: () => composer(ctx, id),
  };
}
