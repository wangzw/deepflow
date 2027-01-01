// The language of the page and the lookup of its texts.

/** The two languages of the page. */
export const LANGS = Object.freeze(["zh", "en"]);

/**
 * Chooses the language: a saved "zh" or "en" wins, otherwise Chinese when the
 * browser's language starts with "zh", otherwise English.
 *
 * @param {*} saved The saved value, anything when nothing valid was saved.
 * @param {string} browserLanguage `navigator.language`.
 * @returns {"zh"|"en"}
 */
export function chooseLang(saved, browserLanguage) {
  if (LANGS.includes(saved)) {
    return saved;
  }
  return typeof browserLanguage === "string" && browserLanguage.toLowerCase().startsWith("zh") ? "zh" : "en";
}

/**
 * Fills `{name}` placeholders from `params`; a placeholder without a value
 * stays as written.
 *
 * @param {string} template
 * @param {Object<string, *>} [params]
 * @returns {string}
 */
export function fill(template, params) {
  return template.replace(/\{(\w+)\}/g, (whole, name) =>
    params && Object.hasOwn(params, name) ? String(params[name]) : whole);
}

/**
 * Creates the lookup of texts for `lang`. In English a text is its own
 * translation. In Chinese the view's table is searched first, then the
 * skeleton's; a text in neither is shown in English and reported with
 * `console.error` once per text.
 *
 * @param {"zh"|"en"} lang
 * @param {Object<string, string>} skeletonZh
 * @returns {{own: (text: string, params?: object) => string, forView: (viewZh: Object<string, string>) => (text: string, params?: object) => string}}
 */
export function createTranslator(lang, skeletonZh) {
  const reported = new Set();
  const lookup = (tables) => (text, params) => {
    if (lang === "en") {
      return fill(text, params);
    }
    for (const table of tables) {
      if (Object.hasOwn(table, text)) {
        return fill(table[text], params);
      }
    }
    if (!reported.has(text)) {
      reported.add(text);
      console.error(`i18n: no Chinese text for ${JSON.stringify(text)}`);
    }
    return fill(text, params);
  };
  return Object.freeze({
    own: lookup([skeletonZh]),
    forView: (viewZh) => lookup([viewZh, skeletonZh]),
  });
}
