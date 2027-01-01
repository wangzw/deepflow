// A small side-slot view for the skeleton's tests: the conversation list
// while no conversation is open, the open conversation's id otherwise, and
// the text of the last talk. Its badge has a dot while a conversation replies.

import { signature } from "../web/lib/contract.js";
import { el } from "../web/lib/dom.js";

export default {
  name: "chat",
  slot: "side",
  label: "Conversation",
  messages: { zh: { "Conversations": "对话列表", "Open conversation": "打开的对话" } },
  styles: [],
  badge(state) {
    const replying = (state.blocks.conversations?.conversations ?? []).some((c) => c.state === "replying");
    return { count: null, tone: null, dot: replying };
  },
  panels(state, ctx) {
    const open = state.params.conversation !== null && state.conversation !== null && !state.conversation.gone;
    const seed = ctx.ui.get("chat.seed", null);
    const list = state.blocks.conversations?.conversations ?? [];
    return [{
      key: "chat",
      signature: signature([ctx.lang, open, open ? state.conversation.id : list, seed]),
      build: () => el("section", { class: "panel" },
        open
          ? el("p", { class: "chat-open" }, ctx.t("Open conversation"), " ", state.conversation.id)
          : el("ul", { class: "chat-list" }, el("li", null, ctx.t("Conversations")), list.map((c) => el("li", null, c.title))),
        el("p", { class: "chat-seed" }, seed === null ? "" : seed.text)),
    }];
  },
};
