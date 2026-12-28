// Logique de langue du site. Les textes sont dans translations.js ; le visiteur
// ne télécharge que ceux de sa langue (assets/dist/i18n/<langue>.json).

export const LANGUAGES = {
  fr: { label: 'Français', flag: 'fr', locale: 'fr-FR' },
  en: { label: 'English', flag: 'gb', locale: 'en-US' },
  es: { label: 'Español', flag: 'es', locale: 'es-ES' },
  de: { label: 'Deutsch', flag: 'de', locale: 'de-DE' },
  nl: { label: 'Nederlands', flag: 'nl', locale: 'nl-NL' },
  pl: { label: 'Polski', flag: 'pl', locale: 'pl-PL' },
  it: { label: 'Italiano', flag: 'it', locale: 'it-IT' },
  sv: { label: 'Svenska', flag: 'se', locale: 'sv-SE' },
  ar: { label: 'العربية', flag: 'sa', locale: 'ar-u-nu-latn' },
  zh: { label: '中文', flag: 'cn', locale: 'zh-CN' },
  ja: { label: '日本語', flag: 'jp', locale: 'ja-JP' }
};

const DEFAULT_LANGUAGE = 'en';
const STORAGE_KEY = 'siteLanguage';

let current = DEFAULT_LANGUAGE;
let requested = null;
// Textes déjà téléchargés, par langue.
const dictionaries = {};
const listeners = new Set();

function lookup(dict, path) {
  return path.split('.').reduce((acc, key) => (acc && acc[key] !== undefined ? acc[key] : null), dict);
}

function readStoredLanguage() {
  try {
    return localStorage.getItem(STORAGE_KEY);
  } catch {
    return null;
  }
}

function storeLanguage(lang) {
  try {
    localStorage.setItem(STORAGE_KEY, lang);
  } catch {
    // Stockage indisponible (navigation privée) : la langue reste valable pour cette page.
  }
}

export function detectLanguage() {
  const saved = readStoredLanguage();
  if (Object.hasOwn(LANGUAGES, saved ?? '')) {
    return saved;
  }
  const browser = (navigator.language || '').slice(0, 2).toLowerCase();
  return Object.hasOwn(LANGUAGES, browser) ? browser : DEFAULT_LANGUAGE;
}

// Télécharge les textes d'une langue (une seule fois).
export async function loadLanguage(lang) {
  if (!dictionaries[lang]) {
    const response = await fetch(`assets/dist/i18n/${lang}.json?v=${window.i18nVersion}`);
    if (!response.ok) {
      throw new Error(`HTTP ${response.status}`);
    }
    dictionaries[lang] = await response.json();
  }
}

export function currentLanguage() {
  return current;
}

export function t(path) {
  // Un texte non traduit a déjà été remplacé par sa version anglaise à la construction.
  return lookup(dictionaries[current], path) ?? '';
}

export function formatNumber(value) {
  return new Intl.NumberFormat(LANGUAGES[current].locale).format(value);
}

export function formatCompact(value) {
  const n = Number(value) || 0;
  if (n >= 1e6) {
    return `${(n / 1e6).toFixed(1).replace(/\.0$/, '')}M`;
  }
  if (n >= 1e3) {
    return `${(n / 1e3).toFixed(1).replace(/\.0$/, '')}K`;
  }
  return String(n);
}

export function onLanguageChange(callback) {
  listeners.add(callback);
}

// Traduit tous les noeuds marqués dans le DOM :
// data-i18n (texte), data-i18n-html (HTML de confiance venant de translations.js),
// data-i18n-attr="attribut:clé;attribut:clé".
export function translateDom(root = document) {
  // Textes indisponibles (réseau coupé) : on garde ceux écrits dans la page.
  if (!dictionaries[current]) {
    return;
  }
  root.querySelectorAll('[data-i18n]').forEach((node) => {
    node.textContent = t(node.dataset.i18n);
  });
  root.querySelectorAll('[data-i18n-html]').forEach((node) => {
    node.innerHTML = t(node.dataset.i18nHtml);
  });
  root.querySelectorAll('[data-i18n-attr]').forEach((node) => {
    node.dataset.i18nAttr.split(';').forEach((pair) => {
      const [attr, key] = pair.split(':');
      node.setAttribute(attr.trim(), t(key.trim()));
    });
  });
}

export async function setLanguage(lang) {
  const wanted = Object.hasOwn(LANGUAGES, lang) ? lang : DEFAULT_LANGUAGE;
  requested = wanted;
  if (!dictionaries[wanted]) {
    try {
      await loadLanguage(wanted);
    } catch (error) {
      console.error('Langue indisponible :', error);
      return;
    }
    // Une autre langue a été choisie pendant le téléchargement.
    if (requested !== wanted) {
      return;
    }
  }
  applyLanguage(wanted);
}

function applyLanguage(lang) {
  current = lang;
  storeLanguage(current);

  const page = document.body.dataset.page;
  document.documentElement.lang = current;
  document.title = t(`titles.${page}`) || document.title;
  const description = document.querySelector('meta[name="description"]');
  const metaText = lookup(dictionaries[current], `meta.${page}`);
  if (description && metaText) {
    description.setAttribute('content', metaText);
  }

  translateDom();
  listeners.forEach((callback) => callback(current));
}
