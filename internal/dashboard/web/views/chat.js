// The conversation bar, mounted in the side slot: the descriptor and the
// composition of the areas under views/chat/.

import { zh as entryZh } from "./chat/entry.js";
import { zh as labelsZh } from "./chat/labels.js";
import { unseen } from "./chat/seen.js";
import { timelinePanel, zh as timelineZh } from "./chat/timeline.js";

export default {
  name: "chat",
  slot: "side",
  label: "Conversations",
  messages: { zh: { ...labelsZh, ...entryZh, ...timelineZh } },
  styles: ["views/chat/base.css", "views/chat/timeline.css"],
  badge: (state, ctx) => (unseen(state, ctx) ? { count: null, tone: null, dot: true } : null),
  panels(state, ctx) {
    if (state.params.conversation === null) {
      return [];
    }
    return [timelinePanel(state, ctx)];
  },
};
