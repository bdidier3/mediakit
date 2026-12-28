// Prépare les fichiers envoyés au visiteur (assets/dist) à partir des sources
// (assets/js, assets/css), puis met à jour les liens dans index.html.
// À relancer après chaque modification des sources : npm run build
import { createHash } from 'node:crypto';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { LANGUAGES } from '../assets/js/i18n.js';
import { translations } from '../assets/js/translations.js';
import './build_summary.mjs';

process.chdir(fileURLToPath(new URL('..', import.meta.url)));
const DIST = 'assets/dist';
fs.rmSync(DIST, { recursive: true, force: true });
fs.mkdirSync(`${DIST}/i18n`, { recursive: true });

// Un fichier par langue ; un texte manquant prend sa version anglaise.
const fill = (base, own) => {
  if (own === undefined) {
    return base;
  }
  if (!base || typeof base !== 'object' || Array.isArray(base)) {
    return own;
  }
  const keys = new Set([...Object.keys(base), ...Object.keys(own)]);
  return Object.fromEntries([...keys].map((key) => [key, fill(base[key], own[key])]));
};
const hash = (text) => createHash('sha256').update(text).digest('hex').slice(0, 8);
const texts = Object.keys(LANGUAGES).map((lang) => {
  const text = JSON.stringify(fill(translations.en, translations[lang]));
  fs.writeFileSync(`${DIST}/i18n/${lang}.json`, text);
  return text;
});
const i18nVersion = hash(texts.join(''));

const common = { bundle: true, minify: true, metafile: true, outdir: DIST, entryNames: '[name]-[hash]', chunkNames: '[name]-[hash]', logLevel: 'warning' };
const js = await build({ ...common, entryPoints: ['assets/js/home.js'], format: 'esm', splitting: true, target: 'es2022', legalComments: 'eof' });
const css = await build({ ...common, entryPoints: ['assets/css/site.css'], external: ['../fonts/*'] });

const files = [...Object.keys(js.metafile.outputs), ...Object.keys(css.metafile.outputs)];
const entry = files.find((file) => path.basename(file).startsWith('home-'));
const style = files.find((file) => file.endsWith('.css'));
const chunks = files.filter((file) => file.endsWith('.js') && file !== entry);
const head = [
  `<script>window.i18nVersion = '${i18nVersion}';</script>`,
  ...chunks.map((file) => `<link rel="modulepreload" href="${file}">`),
  `<link rel="stylesheet" href="${style}">`,
  `<script type="module" src="${entry}"></script>`
].map((line) => `  ${line}`);

const page = fs.readFileSync('index.html', 'utf8');
const eol = page.includes('\r\n') ? '\r\n' : '\n';
const block = /( *<!-- build:head [^\n]*\n)[\s\S]*?( *<!-- \/build:head -->)/;
if (!block.test(page)) {
  throw new Error('Repères build:head introuvables dans index.html');
}
fs.writeFileSync('index.html', page.replace(block, (_, start, end) => `${start}${head.join(eol)}${eol}${end}`));
// Mémoire du site : sa version change dès qu'un fichier préparé change.
const worker = fs.readFileSync('assets/js/sw.js', 'utf8').replace('__VERSION__', hash([...files, i18nVersion].join()));
fs.writeFileSync('sw.js', worker);

files.forEach((file) => console.log(file, `${Math.round(fs.statSync(file).size / 1024)} Ko`));
