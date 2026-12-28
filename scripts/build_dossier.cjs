// Génère le dossier partenariats (PDF), une version par langue du site.
//
//   node scripts/build_dossier.cjs          → les 11 langues
//   node scripts/build_dossier.cjs fr nl    → seulement ces langues
//
// Les PDF sont écrits dans dossier/, sous le nom donné par `offer.pdfFile`
// (assets/js/i18n-offer.js) : c'est ce fichier que le site propose dans la
// langue du visiteur. Les chiffres (abonnés, vues, vidéos par parc) viennent
// de stats/stats_compact.json : relancer le script pour un PDF à jour.
// Textes : assets/js/i18n-offer.js (communs avec le site) et scripts/dossier-i18n.cjs.
// Tarifs, contacts et parcs : constantes ci-dessous. Nécessite Playwright (Chromium).

const fs = require('fs');
const path = require('path');
const { pathToFileURL } = require('url');
const DOSSIER_TEXT = require('./dossier-i18n.cjs');

const ROOT = path.resolve(__dirname, '..');
const OUT_DIR = path.join(ROOT, 'dossier');
const HTML_DIR = path.join(OUT_DIR, 'html'); // pages intermédiaires, non versionnées
// Le dépôt est servi au navigateur sous cette adresse fictive (les images d'un
// fichier local ne pourraient pas être recompressées en JPEG).
const LOCAL_ORIGIN = 'http://dossier.local';
const MIME = { '.html': 'text/html', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.avif': 'image/avif', '.JPG': 'image/jpeg' };

const CONTACT = {
  email: 'clip2ep@proton.me',
  phone: '+33 6 02 56 43 63',
  tiktok: '@clip2ep.fan',
  youtube: '@clip2ep-fan',
  instagram: '@baptiste.ddr_',
  site: 'bdidier3.github.io/mediakit'
};

// Parcs partenaires : vidéos rattachées par mot-clé ; `month` = mois du partenariat.
const PARTNERS = [
  { name: 'Efteling', country: 'NL', month: '2025-12', logo: 'img/logos/LOGO_efteling.webp', match: ['efteling'], kind: 'kindPaid',
    highlight: ['7589948040631389462', '7624181185027083542', '7594508669669149974'] },
  { name: 'Energylandia', country: 'PL', month: '2026-08', logo: 'img/logos/LOGO_en.webp', match: ['energylandia'], kind: 'kindInvite',
    highlight: ['7677882806147517729', '7690988025718902048', '7540685726023683350'] },
  { name: 'Toverland', country: 'NL', month: '2025-11', logo: 'img/logos/LOGO_toverland.webp', match: ['toverland'], kind: 'kindOfficial',
    highlight: ['7573244495202995478', '7570270815485185302', '7661176518604819744'] },
  { name: 'Bobbejaanland', country: 'BE', month: '2025-11', logo: 'img/logos/LOGO_bob.webp', match: ['bobbejaanland', 'bobejaanland'], kind: 'kindOfficialShort',
    highlight: ['7570651021328878850', '7568536757445119254'] }
];

const VISITED = [
  ['Europa-Park', 'img/logos/LOGO_ep.webp'], ['Rulantica', 'img/logos/LOGO_rulantica.webp'],
  ['Phantasialand', 'img/logos/LOGO_phanta.webp'], ['Parc Astérix', 'img/logos/LOGO_asterix.webp'],
  ['Nigloland', 'img/logos/LOGO_niglo.webp'], ['Traumatica', 'img/logos/LOGO_traumatica.webp'],
  ['SeaWorld', 'img/logos/LOGO_seaworld.svg'], ['Epic Universe', 'img/logos/LOGO_epic.webp'],
  ['Disney World', 'img/logos/LOGO_disneyworld.webp'], ['Islands of Adventure', 'img/logos/LOGO_islandoadv.avif']
];

// Tarifs indicatifs HT, en euros (à ajuster avant envoi).
const PRICES = { test: [[2, 550], [3, 750]], plans: [[4, 1100], [8, 2000, true], [12, 2800]] };

// Audience (statistiques TikTok et YouTube Studio) : [code pays | tranche, part en %].
const AUDIENCE = {
  tiktok: { countries: [['FR', 56.3], ['DE', 4.6], ['BE', 3.8], ['CH', 3.8]], ages: [['18-24', 37.2], ['25-34', 33.1], ['35-44', 17.8], ['45+', 11.9]], women: 55, men: 43 },
  youtube: { countries: [['FR', 85.7], ['BE', 4.8], ['CA', 2.1], ['CH', 2.0]], ages: [['13-24', 30.2], ['25-34', 20.3], ['35-44', 27.6], ['45+', 21.9]], women: 53.3, men: 46.5 }
};

// Polices : celles du site, plus une police Noto pour l'arabe, le chinois et le japonais.
const EXTRA_FONTS = {
  ar: { family: 'Noto+Kufi+Arabic:wght@400;600;700', name: "'Noto Kufi Arabic'" },
  zh: { family: 'Noto+Sans+SC:wght@400;500;700', name: "'Noto Sans SC'" },
  ja: { family: 'Noto+Sans+JP:wght@400;500;700', name: "'Noto Sans JP'" }
};

const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const fill = (text, values) => String(text).replace(/\{(\w+)\}/g, (_, key) => values[key] ?? '');

function buildHtml(lang, data, translations, LANGUAGES) {
  const locale = LANGUAGES[lang].locale;
  const lookup = (dict, key) => key.split('.').reduce((acc, part) => (acc && acc[part] !== undefined ? acc[part] : undefined), dict);
  const t = (key) => lookup(translations[lang], key) ?? lookup(translations.en, key) ?? key;
  const d = (key) => DOSSIER_TEXT[lang]?.[key] ?? DOSSIER_TEXT.en[key];
  const nf = (options) => new Intl.NumberFormat(locale, options);
  const compact = (n) => nf({ notation: 'compact', maximumFractionDigits: 1 }).format(Number(n) || 0);
  const full = (n) => nf().format(Number(n) || 0);
  const pct = (n) => nf({ style: 'percent', maximumFractionDigits: 1 }).format(n / 100);
  const euro = (n) => nf({ style: 'currency', currency: 'EUR', maximumFractionDigits: 0 }).format(n);
  const regions = new Intl.DisplayNames([locale], { type: 'region' });
  const month = (ym) => new Intl.DateTimeFormat(locale, { month: 'short', year: 'numeric', timeZone: 'UTC' }).format(new Date(`${ym}-01T00:00:00Z`));
  const date = new Intl.DateTimeFormat(locale, { day: 'numeric', month: 'long', year: 'numeric', timeZone: 'UTC' }).format(data.generated);
  const { channels } = data;
  const rtl = lang === 'ar';
  const extra = EXTRA_FONTS[lang];
  const fontUrl = `https://fonts.googleapis.com/css2?family=Archivo:wght@400;500;600;700;800&family=Bungee&family=Fredoka:wght@500;600;700${extra ? `&family=${extra.family}` : ''}&display=swap`;
  const extraName = extra ? `${extra.name}, ` : '';

  const vid = (v, caption = '', cls = '') => `
    <a class="vid ${cls}" href="https://www.tiktok.com/@clip2ep.fan/video/${v.id}">
      <img class="jpg" src="thumbs/tiktok/${v.id}.webp" alt="">
      <span class="vid-views">▶ ${compact(v.views)}</span>
      ${caption ? `<span class="vid-cap">${esc(caption)}</span>` : ''}
    </a>`;
  const footer = (n) => `<footer class="foot"><span>Clip2EP · ${esc(d('docTitle'))}</span><span dir="ltr">${CONTACT.email} · ${CONTACT.phone}</span><span>${n}</span></footer>`;
  const bars = (rows) => `<ul class="bars">${rows.map(([label, value]) => `<li><span>${esc(label)}</span><span class="bar"><i style="width:${value}%"></i></span><b>${pct(value)}</b></li>`).join('')}</ul>`;
  const audienceCard = (key, title) => {
    const a = AUDIENCE[key];
    return `<div class="card">
      <h3>${title}</h3>
      <h4>${esc(d('topCountries'))}</h4>${bars(a.countries.map(([code, v]) => [regions.of(code), v]))}
      <h4>${esc(d('age'))}</h4>${bars(a.ages)}
      <h4>${esc(d('gender'))}</h4>${bars([[d('women'), a.women], [d('men'), a.men]])}
    </div>`;
  };

  return `<!DOCTYPE html>
<html lang="${lang}" dir="${rtl ? 'rtl' : 'ltr'}">
<head>
<meta charset="UTF-8">
<base href="${LOCAL_ORIGIN}/">
<title>Clip2EP · ${esc(d('docTitle'))}</title>
<link rel="stylesheet" href="${fontUrl}">
<style>
  @page { size: A4; margin: 0; }
  :root {
    --night: #13233a; --deep: #0c1828; --panel: #1b2e4b; --line: #2b4466;
    --sky: #9bd3f2; --skydeep: #1f6fa8; --rail: #d7362b; --ticket: #ffc93c; --paper: #f5f8fa; --ink: #2a3b52; --steel: #5a6a7c;
    --f-body: Archivo, ${extraName}system-ui, sans-serif;
    --f-sign: Bungee, ${extraName}sans-serif;
    --f-fun: Fredoka, ${extraName}sans-serif;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
  body { font-family: var(--f-body); color: var(--ink); font-size: 10.5pt; line-height: 1.45; background: #888; }
  a { color: inherit; text-decoration: none; }
  .page { position: relative; width: 210mm; height: 297mm; overflow: hidden; background: var(--paper); padding: 16mm 16mm 20mm; page-break-after: always; }
  @media screen { .page { margin: 10mm auto; box-shadow: 0 4px 20px rgba(0,0,0,.3); } }
  .page--night { background: var(--night); color: #fff; }
  h1, h2, .sign { font-family: var(--f-sign); font-weight: 400; letter-spacing: .01em; }
  h2 { font-size: 21pt; line-height: 1.1; color: var(--night); margin-bottom: 3mm; }
  .page--night h2 { color: #fff; }
  h2.small { font-size: 15pt; margin-top: 8mm; }
  h3 { font-family: var(--f-fun); font-weight: 700; font-size: 12.5pt; color: var(--night); margin-bottom: 1.5mm; }
  .page--night h3 { color: #fff; }
  .kicker { display: inline-block; font-family: var(--f-fun); font-weight: 600; font-size: 9.5pt; color: #fff; background: var(--rail); border-radius: 99px; padding: 1mm 4mm; margin-bottom: 4mm; }
  .lead { font-family: var(--f-fun); font-weight: 500; font-size: 12pt; color: var(--steel); margin-bottom: 6mm; max-width: 165mm; }
  .page--night .lead { color: var(--sky); }
  strong { color: var(--night); }
  .page--night strong { color: var(--ticket); }
  .rail { position: absolute; left: 0; right: 0; top: 0; height: 4mm; background: repeating-linear-gradient(-45deg, var(--ticket) 0 6mm, var(--night) 6mm 12mm); }
  .foot { position: absolute; left: 16mm; right: 16mm; bottom: 8mm; display: flex; justify-content: space-between; font-size: 8pt; color: var(--steel); border-top: 1px solid #d5dde5; padding-top: 2.5mm; }
  .page--night .foot { color: var(--sky); border-color: var(--line); }

  .cover { padding: 0; display: grid; grid-template-rows: 1fr auto; }
  .cover-top { position: relative; padding: 20mm 18mm 0; background: radial-gradient(circle at ${rtl ? '15%' : '85%'} 12%, #f4ecc4 0 13mm, rgba(244,236,196,.25) 13.5mm, transparent 22mm), linear-gradient(#0c1828, #13233a 70%); }
  .cover-top::after { content: ""; position: absolute; left: 0; right: 0; bottom: 0; height: 4mm; background: repeating-linear-gradient(-45deg, var(--ticket) 0 6mm, var(--night) 6mm 12mm); }
  .cover h1 { font-family: Bungee, sans-serif; font-size: 50pt; color: var(--ticket); line-height: .95; text-shadow: 0 2mm 0 var(--rail); }
  .cover .sub { font-family: var(--f-sign); font-size: 15pt; line-height: 1.3; color: #fff; margin-top: 7mm; }
  .cover .pitch { font-family: var(--f-fun); font-weight: 500; font-size: 13pt; color: var(--sky); margin-top: 4mm; max-width: 120mm; }
  .cover-grid { display: grid; grid-template-columns: 1fr 66mm; gap: 8mm; align-items: end; margin-top: 10mm; }
  .cover-photo { width: 66mm; height: 82mm; object-fit: cover; border-radius: 6mm 6mm 0 0; border: 1.5mm solid #fff; border-bottom: 0; display: block; }
  .cover-bottom { padding: 9mm 18mm 12mm; }
  .kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 3mm; }
  .kpi { background: var(--night); border-radius: 4mm; padding: 4mm 3mm; text-align: center; color: #fff; }
  .kpi b { display: block; font-family: var(--f-sign); font-weight: 400; font-size: 16pt; color: var(--ticket); line-height: 1.15; }
  .kpi span { font-family: var(--f-fun); font-size: 8.5pt; color: var(--sky); }
  .cover-who { margin-top: 6mm; display: grid; grid-template-columns: 1fr 1fr; gap: 6mm; font-size: 10pt; }
  .cover-who p + p { margin-top: 2mm; }
  .chan { display: flex; flex-wrap: wrap; gap: 2mm; margin-top: 3mm; }
  .chan span { font-family: var(--f-fun); font-weight: 600; font-size: 9pt; padding: 1mm 3mm; border-radius: 99px; background: #e4f3fc; color: var(--night); }
  .cover-site { margin-top: 5mm; text-align: center; font-family: var(--f-fun); font-weight: 500; color: var(--steel); }

  .grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 5mm; }
  .grid3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 4mm; }
  .card { background: #fff; border-radius: 4mm; padding: 5mm; box-shadow: 0 0 0 .5mm #dde4ea, 0 1.2mm 0 #dde4ea; }
  .page--night .card { background: var(--panel); box-shadow: 0 0 0 .5mm var(--line), 0 1.2mm 0 var(--deep); color: rgba(255,255,255,.86); }
  .card--accent { border-top: 1.5mm solid var(--ticket); }
  .card p { font-size: 9.6pt; }

  .bars { list-style: none; margin-top: 1.5mm; }
  .bars li { display: grid; grid-template-columns: 26mm 1fr 13mm; align-items: center; gap: 2mm; font-size: 9pt; margin-bottom: 1.3mm; }
  .bar { height: 2.6mm; border-radius: 2mm; background: #e4eaf0; overflow: hidden; }
  .bar i { display: block; height: 100%; background: var(--skydeep); border-radius: 2mm; }
  .bars li b { text-align: end; font-weight: 700; color: var(--night); }
  .card h4 { font-family: var(--f-fun); font-size: 9.5pt; color: var(--steel); margin: 3mm 0 1mm; text-transform: uppercase; letter-spacing: .04em; }

  .partner { display: grid; grid-template-columns: 1fr auto; gap: 4mm; padding: 4.5mm; margin-bottom: 4mm; }
  .p-head { display: flex; align-items: center; gap: 3mm; margin-bottom: 2mm; }
  .p-head img { height: 11mm; max-width: 30mm; object-fit: contain; background: #f4efe2; border-radius: 2mm; padding: 1mm 2mm; }
  .p-head h3 { margin: 0; }
  .p-head small { display: block; font-size: 8.5pt; color: var(--steel); }
  .p-kind { font-size: 9pt; color: var(--rail); font-weight: 700; margin-bottom: 2mm; }
  .p-stats { display: flex; gap: 5mm; margin-top: 1mm; }
  .p-stats div b { display: block; font-family: var(--f-sign); font-weight: 400; font-size: 13pt; color: var(--night); line-height: 1.15; }
  .p-stats div span { font-size: 8pt; color: var(--steel); }
  .p-vids { display: flex; gap: 2mm; }
  .vid { position: relative; display: block; width: 23mm; height: 38mm; border-radius: 2.5mm; overflow: hidden; background: var(--night); }
  .vid img { width: 100%; height: 100%; object-fit: cover; display: block; }
  .vid-views { position: absolute; inset-inline-start: 1.2mm; bottom: 1.2mm; font-family: var(--f-fun); font-weight: 700; font-size: 8pt; color: #fff; background: rgba(12,24,40,.85); padding: .4mm 1.6mm; border-radius: 1.5mm; direction: ltr; }
  .vid-cap { position: absolute; left: 0; right: 0; top: 0; font-size: 7pt; font-weight: 700; color: var(--night); background: var(--ticket); padding: .6mm 1.4mm; }
  .logos { display: grid; grid-template-columns: repeat(5, 1fr); gap: 2.5mm; margin-top: 2mm; }
  .logos div { background: #fff; border-radius: 2.5mm; height: 15mm; display: grid; place-items: center; padding: 2mm; box-shadow: 0 0 0 .4mm #dde4ea; }
  .logos img { max-width: 100%; max-height: 10mm; object-fit: contain; }
  .logos--partners { grid-template-columns: repeat(4, 1fr); margin-top: 7mm; }
  .logos--partners div { height: 19mm; background: #f4efe2; }
  .logos--partners img { max-height: 13mm; }
  .total-band { display: flex; justify-content: space-between; align-items: center; background: var(--night); color: #fff; border-radius: 4mm; padding: 4mm 6mm; margin: 2mm 0 5mm; }
  .total-band b { font-family: var(--f-sign); font-weight: 400; color: var(--ticket); font-size: 16pt; }

  .tops { display: grid; grid-template-columns: repeat(6, 1fr); gap: 2.5mm; }
  .tops .vid { width: 100%; height: 47mm; }
  .gear { grid-template-columns: repeat(5, 1fr); }
  .gear .card { text-align: center; padding: 3mm; }
  .gear img { height: 19mm; max-width: 100%; object-fit: contain; }
  .gear p { font-weight: 700; margin-top: 1mm; }

  .steps { counter-reset: s; display: grid; grid-template-columns: 1fr 1fr; gap: 3mm; }
  .steps .card { position: relative; padding: 4mm; padding-inline-start: 13mm; }
  .steps .card::before { counter-increment: s; content: counter(s); position: absolute; inset-inline-start: 3.5mm; top: 4mm; width: 6.5mm; height: 6.5mm; border-radius: 50%; background: var(--rail); color: #fff; font-family: Fredoka, sans-serif; font-weight: 700; display: grid; place-items: center; font-size: 9.5pt; }
  .steps .card p { font-size: 9pt; }
  .formats { display: grid; grid-template-columns: repeat(6, 1fr); gap: 3mm 2.5mm; }
  .format .vid { width: 100%; height: 36mm; margin-bottom: 1.5mm; }
  .format b { display: block; font-family: var(--f-fun); font-weight: 700; font-size: 9pt; line-height: 1.2; color: var(--ticket); }
  .format span.desc { display: block; font-size: 7.6pt; line-height: 1.3; color: rgba(255,255,255,.8); margin-top: .6mm; }

  .price-test { display: grid; grid-template-columns: 1.3fr 1fr; gap: 6mm; align-items: center; background: var(--night); color: #fff; border-radius: 5mm; padding: 6mm; box-shadow: 0 0 0 .8mm var(--ticket); margin-bottom: 6mm; }
  .price-test h3 { color: var(--ticket); font-size: 14pt; }
  .price-test p { color: rgba(255,255,255,.86); font-size: 9.6pt; }
  .price-rows div { display: flex; justify-content: space-between; align-items: baseline; border-bottom: 1px dashed var(--line); padding: 2mm 0; font-family: var(--f-fun); font-weight: 600; }
  .price-rows b { font-family: var(--f-sign); font-weight: 400; font-size: 16pt; color: var(--ticket); }
  .plans { display: grid; grid-template-columns: repeat(3, 1fr); gap: 4mm; }
  .plan { text-align: center; padding: 6mm 4mm; }
  .plan--featured { box-shadow: 0 0 0 .8mm var(--rail), 0 1.2mm 0 var(--rail); }
  .plan h3 { font-family: var(--f-sign); font-weight: 400; font-size: 12pt; }
  .plan .amount { font-family: var(--f-sign); font-size: 19pt; color: var(--rail); margin: 2mm 0 0; }
  .plan .per { font-size: 8.5pt; color: var(--steel); }
  .plan .vids { font-family: var(--f-fun); font-weight: 700; color: var(--night); margin-top: 2mm; }
  .plan p { font-size: 9pt; margin-top: 1.5mm; }
  .tag { display: inline-block; font-size: 7.5pt; font-weight: 700; color: #fff; background: var(--rail); border-radius: 99px; padding: .5mm 2.5mm; margin-bottom: 2mm; }
  .deliver { list-style: none; columns: 2; column-gap: 8mm; font-size: 9.6pt; }
  .deliver li { break-inside: avoid; padding-inline-start: 5mm; position: relative; margin-bottom: 1.6mm; }
  .deliver li::before { content: "✓"; position: absolute; inset-inline-start: 0; color: var(--rail); font-weight: 800; }
  .fineprint { font-size: 8.5pt; color: var(--steel); margin-top: 4mm; }
  ul.fineprint li { margin-inline-start: 4mm; margin-bottom: 1mm; }
  .contact-box { display: grid; grid-template-columns: 1fr 1fr; gap: 2mm 8mm; background: var(--night); color: #fff; border-radius: 5mm; padding: 6mm; margin-top: 5mm; font-size: 10pt; }
  .contact-box h3 { grid-column: 1 / -1; color: var(--ticket); }
  .contact-box span { color: var(--sky); font-family: var(--f-fun); font-size: 8.5pt; display: block; }
  .ltr { direction: ltr; unicode-bidi: isolate; }
</style>
</head>
<body>

<section class="page cover">
  <div class="cover-top">
    <p class="kicker">${esc(d('docTitle'))} · ${data.generated.getUTCFullYear() + 1}</p>
    <div class="cover-grid">
      <div>
        <h1 dir="ltr">CLIP2EP</h1>
        <p class="sub">${d('coverSub')}</p>
        <p class="pitch">${esc(t('offer.subtitle'))}</p>
        <div style="height:12mm"></div>
      </div>
      <img class="cover-photo jpg" src="img/about/IMG_Baptiste.webp" alt="">
    </div>
  </div>
  <div class="cover-bottom">
    <div class="kpis">
      <div class="kpi"><b>${compact(channels.tiktok?.followers)}</b><span>${esc(t('offer.kpiFollowers'))}</span></div>
      <div class="kpi"><b>${compact(channels.youtube?.subscribers)}</b><span>${esc(d('kYT'))}</span></div>
      <div class="kpi"><b>${compact(data.totalViews)}</b><span>${esc(t('offer.kpiViews'))}</span></div>
      <div class="kpi"><b>${full(data.millionClub)}</b><span>${esc(d('kMillion'))}</span></div>
    </div>
    <div class="cover-who">
      <div>
        <h3>Baptiste Didier · Clip2EP</h3>
        <p>${esc(d('whoText'))}</p>
        <div class="chan" dir="ltr"><span>TikTok ${CONTACT.tiktok}</span><span>YouTube ${CONTACT.youtube}</span><span>Facebook Clip2EP</span><span>Instagram ${CONTACT.instagram}</span></div>
      </div>
      <div>
        <h3>${esc(d('partnerOf'))}</h3>
        <p><strong>Efteling · Toverland · Energylandia · Bobbejaanland</strong></p>
        <p>${fill(d('partnerOfText'), { views: compact(data.partnerViews) })}</p>
      </div>
    </div>
    <div class="logos logos--partners">${PARTNERS.map((p) => `<div><img src="${p.logo}" alt="${esc(p.name)}"></div>`).join('')}</div>
    <p class="cover-site">${esc(d('site'))} : <strong class="ltr">${CONTACT.site}</strong> · <span class="ltr">${CONTACT.email} · ${CONTACT.phone}</span></p>
  </div>
</section>

<section class="page">
  <div class="rail"></div>
  <p class="kicker">${esc(d('profileKicker'))}</p>
  <h2>${esc(d('profileTitle'))}</h2>
  <p class="lead">${esc(d('profileLead'))}</p>
  <div class="grid3">
    ${[1, 2, 3].map((n) => `<div class="card card--accent"><h3>${esc(t(`offer.why${n}Title`))}</h3><p>${esc(t(`offer.why${n}Text`))}</p></div>`).join('')}
  </div>
  <h2 class="small">${esc(d('audience'))}</h2>
  <div class="grid2">
    ${audienceCard('tiktok', `TikTok · ${compact(channels.tiktok?.followers)} ${esc(t('offer.kpiFollowers'))}`)}
    ${audienceCard('youtube', `YouTube · ${compact(channels.youtube?.subscribers)} ${esc(d('subscribers'))} · ${compact(channels.youtube?.views)} ${esc(d('views'))}`)}
  </div>
  <p class="fineprint">${esc(fill(d('audienceNote'), { date }))}</p>
  ${footer(2)}
</section>

<section class="page">
  <div class="rail"></div>
  <p class="kicker">${esc(d('refsKicker'))}</p>
  <h2>${esc(d('refsTitle'))}</h2>
  <div class="total-band"><span>${esc(fill(d('refsBand'), { parks: full(data.partners.length), videos: full(data.partners.reduce((s, p) => s + p.count, 0)) }))}</span><span><b>${compact(data.partnerViews)}</b> ${esc(d('views'))}</span></div>
  ${data.partners.map((p) => `
  <div class="card partner">
    <div>
      <div class="p-head"><img src="${p.logo}" alt=""><div><h3>${esc(p.name)}</h3><small>${esc(regions.of(p.country))} · ${esc(d('partnership'))} ${esc(month(p.month))}</small></div></div>
      <p class="p-kind">${esc(d(p.kind))}</p>
      <div class="p-stats">
        <div><b>${full(p.count)}</b><span>${esc(d('videos'))}</span></div>
        <div><b>${compact(p.views)}</b><span>${esc(d('views'))}</span></div>
        <div><b>${compact(p.likes)}</b><span>${esc(d('likes'))}</span></div>
        <div><b>${compact(p.comments)}</b><span>${esc(d('comments'))}</span></div>
      </div>
    </div>
    <div class="p-vids">${p.top.map((v) => vid(v)).join('')}</div>
  </div>`).join('')}
  ${footer(3)}
</section>

<section class="page">
  <div class="rail"></div>
  <p class="kicker">${esc(d('portfolioKicker'))}</p>
  <h2>${esc(d('bestTitle'))}</h2>
  <p class="lead">${esc(d('bestLead'))}</p>
  <div class="tops">${data.topTiktok.map((v) => vid(v)).join('')}</div>
  <h2 class="small">${esc(d('parksTitle'))}</h2>
  <p class="lead" style="margin-bottom:3mm">${esc(d('parksLead'))}</p>
  <div class="logos">${VISITED.map(([name, logo]) => `<div><img src="${logo}" alt="${esc(name)}"></div>`).join('')}</div>
  <h2 class="small">${esc(d('gearTitle'))}</h2>
  <div class="grid3 gear">
    ${[['harnaistorse', t('gear.harness')], ['insta360-x4', 'Insta360 X4'], ['iphone16pro', 'iPhone 16 Pro'], ['perche', t('gear.pole')], ['raybanmeta', 'Ray-Ban Meta']].map(([img, name]) => `
    <div class="card"><img src="img/cam/${img}.webp" alt=""><p>${esc(name)}</p></div>`).join('')}
  </div>
  <p class="fineprint">${esc(d('safety'))}</p>
  ${footer(4)}
</section>

<section class="page page--night">
  <div class="rail"></div>
  <p class="kicker">${esc(d('offerKicker'))}</p>
  <h2>${esc(d('offerTitle'))}</h2>
  <p class="lead">${esc(t('offer.subtitle'))}</p>
  <div class="steps">
    ${[1, 2, 3, 4].map((n) => `<div class="card"><h3>${esc(t(`offer.step${n}Title`))}</h3><p>${esc(t(`offer.step${n}Text`))}</p></div>`).join('')}
  </div>
  <h2 class="small">${esc(t('offer.formatsTitle'))}</h2>
  <p class="lead" style="margin-bottom:3mm">${esc(t('offer.formatsSub'))}</p>
  <div class="formats">
    ${data.formats.map(({ key, video }) => `<div class="format">${video ? vid(video) : ''}<b>${esc(t(`offer.f.${key}.t`))}</b><span class="desc">${esc(t(`offer.f.${key}.d`))}</span></div>`).join('')}
  </div>
  ${footer(5)}
</section>

<section class="page">
  <div class="rail"></div>
  <p class="kicker">${esc(d('pricingKicker'))}</p>
  <h2>${esc(d('pricingTitle'))}</h2>
  <p class="lead">${esc(d('pricingLead'))}</p>
  <div class="price-test">
    <div>
      <h3>${esc(t('offer.testTitle'))} · ${esc(t('offer.testAmount'))}</h3>
      <p>${esc(d('testDetail'))}</p>
    </div>
    <div class="price-rows">${PRICES.test.map(([n, price]) => `<div><span>${esc(fill(d('videosN'), { n: full(n) }))}</span><b>${euro(price)}</b></div>`).join('')}</div>
  </div>
  <div class="plans">
    ${PRICES.plans.map(([n, price, featured], i) => `
    <div class="card plan${featured ? ' plan--featured' : ''}">
      ${featured ? `<span class="tag">${esc(d('recommended'))}</span>` : ''}
      <h3>${esc(d(`plan${i + 1}`))}</h3>
      <p class="amount">${euro(price)}</p><p class="per">${esc(d('perMonth'))}</p>
      <p class="vids">${esc(fill(d('videosN'), { n: full(n) }))}</p>
      <p>${esc(d(`plan${i + 1}Note`))}</p>
    </div>`).join('')}
  </div>
  <h3 style="margin-top:6mm">${esc(d('includedTitle'))}</h3>
  <ul class="deliver">${d('inc').map((item) => `<li>${esc(item)}</li>`).join('')}</ul>
  <ul class="fineprint">${d('fine').map((item) => `<li>${esc(fill(item, { handle: CONTACT.tiktok, followers: compact(channels.tiktok?.followers) }))}</li>`).join('')}</ul>
  <div class="contact-box">
    <h3>${esc(d('contactTitle'))}</h3>
    <div><span>${esc(d('email'))}</span><span class="ltr" style="color:#fff;font-size:10pt">${CONTACT.email}</span></div>
    <div><span>${esc(d('phone'))}</span><span class="ltr" style="color:#fff;font-size:10pt">${CONTACT.phone}</span></div>
    <div><span>TikTok · YouTube</span><span class="ltr" style="color:#fff;font-size:10pt">${CONTACT.tiktok} · ${CONTACT.youtube}</span></div>
    <div><span>Facebook · Instagram</span><span class="ltr" style="color:#fff;font-size:10pt">Clip2EP · ${CONTACT.instagram}</span></div>
  </div>
  ${footer(6)}
</section>

</body>
</html>`;
}

function loadData(VIDEO_FORMATS) {
  const stats = JSON.parse(fs.readFileSync(path.join(ROOT, 'stats/stats_compact.json'), 'utf8'));
  const videos = stats.videos || [];
  const byId = new Map(videos.map((v) => [`${v.platform}:${v.id}`, v]));
  const textOf = (v) => `${v.title || ''} ${v.description || ''}`.toLowerCase();
  const partners = PARTNERS.map((p) => {
    const list = videos.filter((v) => p.match.some((k) => textOf(v).includes(k)));
    return {
      ...p,
      count: list.length,
      views: list.reduce((s, v) => s + v.views, 0),
      likes: list.reduce((s, v) => s + v.likes, 0),
      comments: list.reduce((s, v) => s + v.comments, 0),
      top: p.highlight.map((id) => byId.get(`tiktok:${id}`)).filter(Boolean)
    };
  });
  return {
    generated: new Date(stats.generated_at || Date.now()),
    channels: stats.channels || {},
    totalViews: videos.reduce((s, v) => s + (v.views || 0), 0),
    millionClub: videos.filter((v) => v.views >= 1e6).length,
    partners,
    partnerViews: partners.reduce((s, p) => s + p.views, 0),
    topTiktok: videos.filter((v) => v.platform === 'tiktok' && v.thumb).sort((a, b) => b.views - a.views).slice(0, 6),
    formats: VIDEO_FORMATS.map(({ key, id }) => ({ key, video: byId.get(`tiktok:${id}`) }))
  };
}

(async () => {
  const { LANGUAGES } = await import(pathToFileURL(path.join(ROOT, 'assets/js/i18n.js')).href);
  const { translations } = await import(pathToFileURL(path.join(ROOT, 'assets/js/translations.js')).href);
  const { VIDEO_FORMATS } = await import(pathToFileURL(path.join(ROOT, 'assets/js/i18n-offer.js')).href);
  const wanted = process.argv.slice(2);
  const langs = Object.keys(LANGUAGES).filter((lang) => !wanted.length || wanted.includes(lang));
  const data = loadData(VIDEO_FORMATS);

  fs.mkdirSync(HTML_DIR, { recursive: true });
  let chromium;
  try {
    ({ chromium } = require('playwright'));
  } catch {
    chromium = null;
  }
  const browser = chromium ? await chromium.launch() : null;

  for (const lang of langs) {
    const htmlFile = path.join(HTML_DIR, `dossier-${lang}.html`);
    fs.writeFileSync(htmlFile, buildHtml(lang, data, translations, LANGUAGES));
    if (!browser) {
      console.log(`${lang} : ${path.relative(ROOT, htmlFile)} (Playwright absent : imprimez la page en PDF, A4 sans marges)`);
      continue;
    }
    const page = await browser.newPage();
    await page.route(`${LOCAL_ORIGIN}/**`, (route) => {
      const file = path.join(ROOT, decodeURIComponent(new URL(route.request().url()).pathname));
      if (!file.startsWith(ROOT) || !fs.existsSync(file)) {
        return route.fulfill({ status: 404, body: '' });
      }
      return route.fulfill({ body: fs.readFileSync(file), contentType: MIME[path.extname(file)] || 'application/octet-stream' });
    });
    await page.goto(`${LOCAL_ORIGIN}/${path.relative(ROOT, htmlFile)}`, { waitUntil: 'networkidle' });
    await page.evaluate(() => document.fonts.ready);
    // Avant impression, chaque image est ramenée à sa taille d'affichage (×3, soit ~290 dpi),
    // les photos en JPEG : sans cela Chromium stocke les images non compressées et le PDF pèse lourd.
    await page.evaluate(async () => {
      const images = [...document.querySelectorAll('img')];
      await Promise.all(images.map((img) => (img.complete ? null : new Promise((r) => { img.onload = r; img.onerror = r; }))));
      images.forEach((img) => {
        const box = img.getBoundingClientRect();
        if (!img.naturalWidth || !box.width) {
          return;
        }
        const scale = Math.min(1, (box.width * 3) / img.naturalWidth, (box.height * 3) / img.naturalHeight);
        const canvas = document.createElement('canvas');
        canvas.width = Math.round(img.naturalWidth * scale);
        canvas.height = Math.round(img.naturalHeight * scale);
        canvas.getContext('2d').drawImage(img, 0, 0, canvas.width, canvas.height);
        img.src = img.classList.contains('jpg') ? canvas.toDataURL('image/jpeg', 0.82) : canvas.toDataURL('image/png');
      });
    });
    // Contrôle : aucun contenu ne doit passer sous le pied de page.
    const overflow = await page.evaluate(() => [...document.querySelectorAll('.page')].map((pageEl, i) => {
      const foot = pageEl.querySelector('.foot');
      const limit = foot ? foot.getBoundingClientRect().top : pageEl.getBoundingClientRect().bottom;
      const bottom = Math.max(...[...pageEl.children].filter((el) => !el.matches('.foot, .rail')).map((el) => el.getBoundingClientRect().bottom));
      return bottom > limit + 1 ? `page ${i + 1} (+${Math.round(bottom - limit)} px)` : null;
    }).filter(Boolean));
    const file = translations[lang].offer.pdfFile;
    await page.pdf({ path: path.join(OUT_DIR, file), format: 'A4', printBackground: true, preferCSSPageSize: true });
    await page.close();
    console.log(`${lang} : dossier/${file}${overflow.length ? `  ⚠ débordement : ${overflow.join(', ')}` : ''}`);
  }
  await browser?.close();
})();
