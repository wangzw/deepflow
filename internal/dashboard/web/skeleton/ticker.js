// The page's one interval: once a second it refreshes the time texts.

import { refreshTimeTexts } from "./timetext.js";

/**
 * Starts refreshing every element marked by `ctx.time` under `root` each
 * second from the estimated server time. The interval runs only while the
 * document is visible, and nothing but that refresh runs in it.
 *
 * @param {{now: () => number, lang: () => "zh"|"en", root?: ParentNode}} options
 * @returns {{stop: () => void}}
 */
export function startTicker({ now, lang, root = document }) {
  let timer = null;
  const refresh = () => refreshTimeTexts(root, now(), lang());
  const arm = () => {
    if (timer === null) {
      timer = setInterval(refresh, 1000);
    }
  };
  const disarm = () => {
    if (timer !== null) {
      clearInterval(timer);
      timer = null;
    }
  };
  const follow = () => {
    if (document.visibilityState === "hidden") {
      disarm();
    } else {
      refresh();
      arm();
    }
  };
  document.addEventListener("visibilitychange", follow);
  follow();
  return Object.freeze({
    stop() {
      document.removeEventListener("visibilitychange", follow);
      disarm();
    },
  });
}
