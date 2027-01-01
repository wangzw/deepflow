// Numbers, money, durations and dates in the page's language.

const LOCALES = { zh: "zh-CN", en: "en-US" };

const DURATION = {
  en: { s: "{n} s", min: "{n} min", h: "{n} h", d: "{n} d", join: " " },
  zh: { s: "{n} 秒", min: "{n} 分钟", h: "{n} 小时", d: "{n} 天", join: " " },
};

function unit(words, name, n) {
  return words[name].replace("{n}", String(n));
}

/**
 * A duration in words, whole units rounded down: "45 s", "3 min", "2 h 5 min",
 * "3 d 4 h" and their Chinese. Negative and non-finite values read as zero.
 *
 * @param {number} ms
 * @param {"zh"|"en"} lang
 * @returns {string}
 */
export function duration(ms, lang) {
  const words = DURATION[lang];
  const seconds = Number.isFinite(ms) ? Math.floor(Math.max(0, ms) / 1000) : 0;
  const minutes = Math.floor(seconds / 60);
  const hours = Math.floor(minutes / 60);
  const days = Math.floor(hours / 24);
  const parts = (big, bigName, small, smallName) =>
    [unit(words, bigName, big), ...(small === 0 ? [] : [unit(words, smallName, small)])].join(words.join);
  if (days > 0) {
    return parts(days, "d", hours % 24, "h");
  }
  if (hours > 0) {
    return parts(hours, "h", minutes % 60, "min");
  }
  if (minutes > 0) {
    return unit(words, "min", minutes);
  }
  return unit(words, "s", seconds);
}

/**
 * The formats of {@link import("../lib/contract.js").Ctx}.fmt for `lang`.
 *
 * @param {"zh"|"en"} lang
 * @returns {import("../lib/contract.js").Ctx["fmt"]}
 */
export function createFormats(lang) {
  const locale = LOCALES[lang];
  const number = new Intl.NumberFormat(locale);
  const tokens = new Intl.NumberFormat(locale, { notation: "compact", maximumFractionDigits: 1 });
  const cost = new Intl.NumberFormat(locale, { style: "currency", currency: "USD" });
  const dateTime = new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeStyle: "short" });
  const date = new Intl.DateTimeFormat(locale, { dateStyle: "medium", timeZone: "UTC" });
  return Object.freeze({
    number: (n) => number.format(n),
    tokens: (n) => tokens.format(n),
    cost: (microUSD) => cost.format(microUSD / 1e6),
    duration: (ms) => duration(ms, lang),
    dateTime: (rfc3339) => {
      const at = new Date(rfc3339);
      return Number.isNaN(at.getTime()) ? String(rfc3339) : dateTime.format(at);
    },
    date: (day) => {
      const at = new Date(`${day}T00:00:00Z`);
      return Number.isNaN(at.getTime()) ? String(day) : date.format(at);
    },
  });
}
