// The conversation bar, mounted in the side slot: the descriptor and the
// composition of the areas under views/chat/.

import { composerPanel, zh as composerZh } from "./chat/composer.js";
import { zh as entryZh } from "./chat/entry.js";
import { zh as labelsZh } from "./chat/labels.js";
import { liveTail, zh as liveZh } from "./chat/live.js";
import { outboxTail, zh as outboxZh } from "./chat/outbox.js";
import { unseen } from "./chat/seen.js";
import { timelinePanel, zh as timelineZh } from "./chat/timeline.js";

function tail(state, ctx) {
  const parts = [outboxTail(state, ctx), liveTail(state, ctx)];
  return { signature: parts.map((p) => p.signature), build: () => parts.flatMap((p) => p.build()) };
}

export default {
  name: "chat",
  slot: "side",
  label: "Conversations",
  messages: { zh: { ...labelsZh, ...entryZh, ...timelineZh, ...composerZh, ...outboxZh, ...liveZh } },
  styles: ["views/chat/base.css", "views/chat/timeline.css", "views/chat/composer.css", "views/chat/live.css"],
  badge: (state, ctx) => (unseen(state, ctx) ? { count: null, tone: null, dot: true } : null),
  panels(state, ctx) {
    if (state.params.conversation === null) {
      return [];
    }
    return [timelinePanel(state, ctx, tail), composerPanel(state, ctx)].filter((panel) => panel !== null);
  },
};
