// Génère le dossier partenariats (PDF) à partir des stats du site.
//
//   node scripts/build_dossier.cjs
//
// Écrit dossier/dossier.html (consultable dans un navigateur) puis l'imprime en
// dossier/Clip2EP-Dossier-Partenariats.pdf avec Playwright (Chromium).
// Les chiffres (abonnés, vues, vidéos par parc) viennent de stats/stats_compact.json :
// relancer le script après la mise à jour quotidienne pour un PDF à jour.
// Tarifs, contacts et textes : tout est dans les constantes ci-dessous.

const fs = require('fs');
const path = require('path');

const ROOT = path.resolve(__dirname, '..');
const OUT_DIR = path.join(ROOT, 'dossier');
const HTML_FILE = path.join(OUT_DIR, 'dossier.html');
const PDF_FILE = path.join(OUT_DIR, 'Clip2EP-Dossier-Partenariats.pdf');

const CONTACT = {
  email: 'clip2ep@proton.me',
  phone: '+33 6 02 56 43 63',
  tiktok: '@clip2ep.fan',
  youtube: '@clip2ep-fan',
  instagram: '@baptiste.ddr_',
  facebook: 'facebook.com/profile.php?id=61596689145351',
  site: 'bdidier3.github.io/mediakit'
};

// Parcs partenaires : vidéos rattachées par hashtag / mot-clé (comme sur le site).
const PARTNERS = [
  {
    key: 'efteling', date: 'déc. 2025', name: 'Efteling', country: 'Pays-Bas', logo: 'img/logos/LOGO_efteling.webp',
    match: ['efteling'],
    kind: 'Collaboration rémunérée (publicité) · 2 jours sur place',
    highlight: ['7589948040631389462', '7624181185027083542', '7594508669669149974']
  },
  {
    key: 'energylandia', date: 'août 2026', name: 'Energylandia', country: 'Pologne', logo: 'img/logos/LOGO_en.webp',
    match: ['energylandia'],
    kind: 'Invitation officielle · 2 jours au parc + 2 nuits au Western Camp Resort',
    highlight: ['7677882806147517729', '7690988025718902048', '7540685726023683350']
  },
  {
    key: 'toverland', date: 'nov. 2025', name: 'Toverland', country: 'Pays-Bas', logo: 'img/logos/LOGO_toverland.webp',
    match: ['toverland'],
    kind: 'Partenariat officiel · découverte du parc et de ses attractions phares',
    highlight: ['7573244495202995478', '7570270815485185302', '7661176518604819744']
  },
  {
    key: 'bobbejaanland', date: 'nov. 2025', name: 'Bobbejaanland', country: 'Belgique', logo: 'img/logos/LOGO_bob.webp',
    match: ['bobbejaanland', 'bobejaanland'],
    kind: 'Partenariat officiel · découverte du parc',
    highlight: ['7570651021328878850', '7568536757445119254']
  }
];

const VISITED = [
  ['Europa-Park', 'img/logos/LOGO_ep.webp'], ['Rulantica', 'img/logos/LOGO_rulantica.webp'],
  ['Phantasialand', 'img/logos/LOGO_phanta.webp'], ['Parc Astérix', 'img/logos/LOGO_asterix.webp'],
  ['Nigloland', 'img/logos/LOGO_niglo.webp'], ['Traumatica', 'img/logos/LOGO_traumatica.webp'],
  ['SeaWorld', 'img/logos/LOGO_seaworld.svg'], ['Epic Universe', 'img/logos/LOGO_epic.webp'],
  ['Disney World', 'img/logos/LOGO_disneyworld.webp'], ['Islands of Adventure', 'img/logos/LOGO_islandoadv.avif']
];

// Trois vidéos de démonstration : un format par parc visé.
const DEMOS = [
  {
    id: '7624181185027083542', park: 'Efteling', format: 'Humour & décor',
    why: "Une observation drôle du quotidien du parc (les poubelles cachées dans le décor) qui met en valeur la thématisation. Format idéal pour l'image de marque.",
    plan: '0–2 s : accroche texte « POV » + plan intrigant · 2–10 s : la recherche, rythme rapide · fin : la révélation + question en légende pour faire commenter.'
  },
  {
    id: '7690988025718902048', park: 'Energylandia', format: 'Sensation & record',
    why: "Une attraction record filmée en POV embarqué : le format qui déclenche le « je dois le faire » et les identifications d'amis.",
    plan: "0–1 s : la chute ou l'éclaboussure d'abord · puis le contexte (« la plus haute du monde ») · fin : réaction à chaud + appel à identifier un ami."
  },
  {
    id: '7573244495202995478', park: 'Toverland', format: 'POV attraction phare',
    why: "Un POV de l'attraction signature (Fēnix, Booster Bike) qui donne envie de venir l'essayer : parfait pour pousser une nouveauté ou un événement.",
    plan: '0–2 s : lancement du train en POV · milieu : meilleurs moments, son tendance · fin : nom du parc et de l’attraction à l’écran, sans voix off obligatoire.'
  }
];

// Tarifs indicatifs HT (à ajuster avant envoi).
const PRICING = {
  test: { title: 'Collaboration test', detail: '2 à 3 vidéos', prices: [['2 vidéos', '550 €'], ['3 vidéos', '750 €']] },
  monthly: [
    { title: 'Essentiel', videos: '4 vidéos / mois', price: '1 100 €', note: '1 journée de tournage par mois' },
    { title: 'Croissance', videos: '8 vidéos / mois', price: '2 000 €', note: '2 journées de tournage, planning éditorial', featured: true },
    { title: 'Premium', videos: '12 vidéos / mois', price: '2 800 €', note: '3 journées, planning + veille tendances FR et bilan détaillé' }
  ]
};

/* ---------- Données ---------- */

const stats = JSON.parse(fs.readFileSync(path.join(ROOT, 'stats/stats_compact.json'), 'utf8'));
const videos = stats.videos || [];
const channels = stats.channels || {};
const byId = new Map(videos.map((v) => [`${v.platform}:${v.id}`, v]));
const textOf = (v) => `${v.title || ''} ${v.description || ''}`.toLowerCase();

function compact(n) {
  n = Number(n) || 0;
  if (n >= 1e6) return `${(n / 1e6).toFixed(1).replace(/\.0$/, '').replace('.', ',')} M`;
  if (n >= 1e3) return `${(n / 1e3).toFixed(1).replace(/\.0$/, '').replace('.', ',')} k`;
  return String(n);
}
const full = (n) => new Intl.NumberFormat('fr-FR').format(Number(n) || 0).replace(/ /g, ' ');
const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const MONTHS = ['janv.', 'févr.', 'mars', 'avr.', 'mai', 'juin', 'juil.', 'août', 'sept.', 'oct.', 'nov.', 'déc.'];

const totalViews = videos.reduce((s, v) => s + (v.views || 0), 0);
const totalLikes = videos.reduce((s, v) => s + (v.likes || 0), 0);
const millionClub = videos.filter((v) => v.views >= 1e6).length;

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
const partnerViews = partners.reduce((s, p) => s + p.views, 0);
const topTiktok = videos.filter((v) => v.platform === 'tiktok' && v.thumb).sort((a, b) => b.views - a.views).slice(0, 6);

const thumb = (v) => `../thumbs/tiktok/${v.id}.webp`;
const tiktokUrl = (v) => `https://www.tiktok.com/@clip2ep.fan/video/${v.id}`;
const generated = new Date(stats.generated_at || Date.now());
const generatedLabel = `${generated.getUTCDate()} ${MONTHS[generated.getUTCMonth()]} ${generated.getUTCFullYear()}`;

/* ---------- Gabarit ---------- */

const videoCard = (v, caption = '') => `
  <a class="vid" href="${tiktokUrl(v)}">
    <img src="${thumb(v)}" alt="">
    <span class="vid-views">▶ ${compact(v.views)}</span>
    ${caption ? `<span class="vid-cap">${esc(caption)}</span>` : ''}
  </a>`;

const footer = (n) => `<footer class="foot"><span>Clip2EP · Dossier partenariats</span><span>${CONTACT.email} · ${CONTACT.phone}</span><span>${n}</span></footer>`;

const html = `<!DOCTYPE html>
<html lang="fr">
<head>
<meta charset="UTF-8">
<title>Clip2EP · Dossier partenariats</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Archivo:wght@400;500;600;700;800&family=Bungee&family=Fredoka:wght@500;600;700&display=swap">
<style>
  @page { size: A4; margin: 0; }
  :root {
    --night: #13233a; --deep: #0c1828; --panel: #1b2e4b; --line: #2b4466;
    --sky: #9bd3f2; --skydeep: #1f6fa8; --rail: #d7362b; --ticket: #ffc93c; --paper: #f5f8fa; --ink: #2a3b52; --steel: #5a6a7c;
  }
  * { box-sizing: border-box; margin: 0; padding: 0; }
  html { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
  body { font-family: Archivo, system-ui, sans-serif; color: var(--ink); font-size: 10.5pt; line-height: 1.45; background: #888; }
  a { color: inherit; text-decoration: none; }
  .page { position: relative; width: 210mm; height: 297mm; overflow: hidden; background: var(--paper); padding: 16mm 16mm 20mm; page-break-after: always; }
  @media screen { .page { margin: 10mm auto; box-shadow: 0 4px 20px rgba(0,0,0,.3); } }
  .page--night { background: var(--night); color: #fff; }
  h1, h2, .sign { font-family: Bungee, sans-serif; font-weight: 400; letter-spacing: .01em; }
  h2 { font-size: 21pt; line-height: 1.05; color: var(--night); margin-bottom: 3mm; }
  .page--night h2 { color: #fff; }
  h3 { font-family: Fredoka, sans-serif; font-weight: 700; font-size: 12.5pt; color: var(--night); margin-bottom: 1.5mm; }
  .page--night h3 { color: #fff; }
  .kicker { display: inline-block; font-family: Fredoka, sans-serif; font-weight: 600; font-size: 9.5pt; color: #fff; background: var(--rail); border-radius: 99px; padding: 1mm 4mm; margin-bottom: 4mm; }
  .lead { font-family: Fredoka, sans-serif; font-weight: 500; font-size: 12pt; color: var(--steel); margin-bottom: 7mm; max-width: 160mm; }
  .page--night .lead { color: var(--sky); }
  strong { color: var(--night); }
  .page--night strong { color: var(--ticket); }
  .rail { position: absolute; left: 0; right: 0; top: 0; height: 4mm; background: repeating-linear-gradient(-45deg, var(--ticket) 0 6mm, var(--night) 6mm 12mm); }
  .foot { position: absolute; left: 16mm; right: 16mm; bottom: 8mm; display: flex; justify-content: space-between; font-size: 8pt; color: var(--steel); border-top: 1px solid #d5dde5; padding-top: 2.5mm; }
  .page--night .foot { color: var(--sky); border-color: var(--line); }

  /* Couverture */
  .cover { padding: 0; display: grid; grid-template-rows: 1fr auto; }
  .cover-top { position: relative; padding: 22mm 18mm 0; background: radial-gradient(circle at 85% 12%, #f4ecc4 0 13mm, rgba(244,236,196,.25) 13.5mm, transparent 22mm), linear-gradient(#0c1828, #13233a 70%); }
  .cover-top::after { content: ""; position: absolute; left: 0; right: 0; bottom: 0; height: 4mm; background: repeating-linear-gradient(-45deg, var(--ticket) 0 6mm, var(--night) 6mm 12mm); }
  .cover h1 { font-size: 50pt; color: var(--ticket); line-height: .95; text-shadow: 0 2mm 0 var(--rail); }
  .cover .sub { font-family: Bungee, sans-serif; font-size: 15pt; color: #fff; margin-top: 7mm; }
  .cover .pitch { font-family: Fredoka, sans-serif; font-weight: 500; font-size: 13.5pt; color: var(--sky); margin-top: 4mm; max-width: 120mm; }
  .cover-grid { display: grid; grid-template-columns: 1fr 66mm; gap: 8mm; align-items: end; margin-top: 10mm; }
  .cover-photo { width: 66mm; height: 82mm; object-fit: cover; border-radius: 6mm 6mm 0 0; border: 1.5mm solid #fff; border-bottom: 0; display: block; }
  .cover-bottom { padding: 10mm 18mm 14mm; }
  .kpis { display: grid; grid-template-columns: repeat(4, 1fr); gap: 3mm; }
  .kpi { background: var(--night); border-radius: 4mm; padding: 4mm 3mm; text-align: center; color: #fff; }
  .kpi b { display: block; font-family: Bungee, sans-serif; font-weight: 400; font-size: 17pt; color: var(--ticket); line-height: 1.1; }
  .kpi span { font-family: Fredoka, sans-serif; font-size: 8.5pt; color: var(--sky); }
  .cover-who { margin-top: 7mm; display: grid; grid-template-columns: 1fr 1fr; gap: 6mm; font-size: 10pt; }
  .cover-who p + p { margin-top: 2mm; }
  .chan { display: flex; flex-wrap: wrap; gap: 2mm; margin-top: 3mm; }
  .chan span { font-family: Fredoka, sans-serif; font-weight: 600; font-size: 9pt; padding: 1mm 3mm; border-radius: 99px; background: #e4f3fc; color: var(--night); }

  /* Cartes */
  .grid2 { display: grid; grid-template-columns: 1fr 1fr; gap: 5mm; }
  .grid3 { display: grid; grid-template-columns: repeat(3, 1fr); gap: 4mm; }
  .card { background: #fff; border-radius: 4mm; padding: 5mm; box-shadow: 0 0 0 .5mm #dde4ea, 0 1.2mm 0 #dde4ea; }
  .page--night .card { background: var(--panel); box-shadow: 0 0 0 .5mm var(--line), 0 1.2mm 0 var(--deep); color: rgba(255,255,255,.86); }
  .card--accent { border-top: 1.5mm solid var(--ticket); }
  .card p { font-size: 9.6pt; }

  /* Audience */
  .bars { list-style: none; margin-top: 2mm; }
  .bars li { display: grid; grid-template-columns: 24mm 1fr 12mm; align-items: center; gap: 2mm; font-size: 9pt; margin-bottom: 1.4mm; }
  .bar { height: 2.6mm; border-radius: 2mm; background: #e4eaf0; overflow: hidden; }
  .bar i { display: block; height: 100%; background: var(--skydeep); border-radius: 2mm; }
  .bars li b { text-align: right; font-weight: 700; color: var(--night); }
  .aud h4 { font-family: Fredoka, sans-serif; font-size: 9.5pt; color: var(--steel); margin: 3mm 0 1mm; text-transform: uppercase; letter-spacing: .04em; }

  /* Partenaires */
  .partner { display: grid; grid-template-columns: 1fr auto; gap: 4mm; padding: 4.5mm; margin-bottom: 4mm; }
  .p-head { display: flex; align-items: center; gap: 3mm; margin-bottom: 2mm; }
  .p-head img { height: 11mm; max-width: 30mm; object-fit: contain; background: #f4efe2; border-radius: 2mm; padding: 1mm 2mm; }
  .p-head h3 { margin: 0; }
  .p-head small { display: block; font-size: 8.5pt; color: var(--steel); }
  .p-kind { font-size: 9pt; color: var(--rail); font-weight: 700; margin-bottom: 2mm; }
  .p-stats { display: flex; gap: 5mm; margin-top: 1mm; }
  .p-stats div b { display: block; font-family: Bungee, sans-serif; font-weight: 400; font-size: 13pt; color: var(--night); line-height: 1.1; }
  .p-stats div span { font-size: 8pt; color: var(--steel); }
  .p-vids { display: flex; gap: 2mm; }
  .vid { position: relative; display: block; width: 23mm; height: 38mm; border-radius: 2.5mm; overflow: hidden; background: var(--night); }
  .vid img { width: 100%; height: 100%; object-fit: cover; display: block; }
  .vid-views { position: absolute; left: 1.2mm; bottom: 1.2mm; font-family: Fredoka, sans-serif; font-weight: 700; font-size: 8pt; color: #fff; background: rgba(12,24,40,.85); padding: .4mm 1.6mm; border-radius: 1.5mm; }
  .vid-cap { position: absolute; left: 0; right: 0; top: 0; font-size: 7pt; font-weight: 700; color: var(--night); background: var(--ticket); padding: .6mm 1.4mm; }
  .logos { display: grid; grid-template-columns: repeat(5, 1fr); gap: 2.5mm; margin-top: 2mm; }
  .logos div { background: #fff; border-radius: 2.5mm; height: 15mm; display: grid; place-items: center; padding: 2mm; box-shadow: 0 0 0 .4mm #dde4ea; }
  .logos img { max-width: 100%; max-height: 10mm; object-fit: contain; }
  .logos--partners { grid-template-columns: repeat(4, 1fr); margin-top: 8mm; }
  .logos--partners div { height: 20mm; background: #f4efe2; }
  .logos--partners img { max-height: 14mm; }
  .cover-site { margin-top: 6mm; text-align: center; font-family: Fredoka, sans-serif; font-weight: 500; color: var(--steel); }
  .total-band { display: flex; justify-content: space-between; align-items: center; background: var(--night); color: #fff; border-radius: 4mm; padding: 4mm 6mm; margin: 2mm 0 5mm; }
  .total-band b { font-family: Bungee, sans-serif; font-weight: 400; color: var(--ticket); font-size: 16pt; }

  /* Top vidéos */
  .tops { display: grid; grid-template-columns: repeat(6, 1fr); gap: 2.5mm; }
  .tops .vid { width: 100%; height: 47mm; }

  /* Offre */
  .steps { counter-reset: s; display: grid; grid-template-columns: 1fr 1fr; gap: 3.5mm; }
  .steps .card { position: relative; padding-left: 14mm; }
  .steps .card::before { counter-increment: s; content: counter(s); position: absolute; left: 4mm; top: 4.5mm; width: 7mm; height: 7mm; border-radius: 50%; background: var(--rail); color: #fff; font-family: Fredoka, sans-serif; font-weight: 700; display: grid; place-items: center; font-size: 10pt; }
  .demo { display: grid; grid-template-columns: 30mm 1fr; gap: 4mm; align-items: start; align-content: start; }
  .demo .vid { width: 30mm; height: 50mm; }
  .demo .fmt { font-family: Bungee, sans-serif; font-size: 10pt; color: var(--ticket); }
  .demo p { font-size: 9.2pt; margin-top: 1.5mm; }
  .demo p em { font-style: normal; color: var(--sky); font-weight: 700; }
  .deliver { list-style: none; columns: 2; column-gap: 8mm; font-size: 9.6pt; }
  .deliver li { break-inside: avoid; padding-left: 5mm; position: relative; margin-bottom: 1.6mm; }
  .deliver li::before { content: "✓"; position: absolute; left: 0; color: var(--rail); font-weight: 800; }

  /* Formules */
  .price-test { display: grid; grid-template-columns: 1.3fr 1fr; gap: 6mm; align-items: center; background: var(--night); color: #fff; border-radius: 5mm; padding: 6mm; box-shadow: 0 0 0 .8mm var(--ticket); margin-bottom: 6mm; }
  .price-test h3 { color: var(--ticket); font-size: 15pt; }
  .price-test p { color: rgba(255,255,255,.86); font-size: 9.6pt; }
  .price-rows div { display: flex; justify-content: space-between; align-items: baseline; border-bottom: 1px dashed var(--line); padding: 2mm 0; font-family: Fredoka, sans-serif; font-weight: 600; }
  .price-rows b { font-family: Bungee, sans-serif; font-weight: 400; font-size: 16pt; color: var(--ticket); }
  .plans { display: grid; grid-template-columns: repeat(3, 1fr); gap: 4mm; }
  .plan { text-align: center; padding: 6mm 4mm; }
  .plan--featured { box-shadow: 0 0 0 .8mm var(--rail), 0 1.2mm 0 var(--rail); }
  .plan h3 { font-family: Bungee, sans-serif; font-weight: 400; font-size: 12pt; }
  .plan .amount { font-family: Bungee, sans-serif; font-size: 20pt; color: var(--rail); margin: 2mm 0 0; }
  .plan .per { font-size: 8.5pt; color: var(--steel); }
  .plan .vids { font-family: Fredoka, sans-serif; font-weight: 700; color: var(--night); margin-top: 2mm; }
  .plan p { font-size: 9pt; margin-top: 1.5mm; }
  .tag { display: inline-block; font-size: 7.5pt; font-weight: 700; color: #fff; background: var(--rail); border-radius: 99px; padding: .5mm 2.5mm; margin-bottom: 2mm; }
  .fineprint { font-size: 8.5pt; color: var(--steel); margin-top: 4mm; }
  .fineprint li { margin-left: 4mm; margin-bottom: 1mm; }
  .contact-box { display: grid; grid-template-columns: 1fr 1fr; gap: 2mm 8mm; background: var(--night); color: #fff; border-radius: 5mm; padding: 6mm; margin-top: 6mm; font-size: 10pt; }
  .contact-box h3 { grid-column: 1 / -1; color: var(--ticket); }
  .contact-box span { color: var(--sky); font-family: Fredoka, sans-serif; font-size: 8.5pt; display: block; }
</style>
</head>
<body>

<!-- 1. Couverture -->
<section class="page cover">
  <div class="cover-top">
    <p class="kicker">Dossier partenariats · ${generated.getUTCFullYear() + 1}</p>
    <div class="cover-grid">
      <div>
        <h1>CLIP2EP</h1>
        <p class="sub">Vidéos TikTok en français<br>pour les parcs d'attractions</p>
        <p class="pitch">Création, tournage et montage de contenus TikTok pour les comptes officiels des parcs, pensés pour le public français.</p>
        <div style="height:12mm"></div>
      </div>
      <img class="cover-photo" src="../img/about/IMG_Baptiste.webp" alt="">
    </div>
  </div>
  <div class="cover-bottom">
    <div class="kpis">
      <div class="kpi"><b>${compact(channels.tiktok?.followers)}</b><span>abonnés TikTok</span></div>
      <div class="kpi"><b>${compact(channels.youtube?.subscribers)}</b><span>abonnés YouTube</span></div>
      <div class="kpi"><b>${compact(totalViews)}</b><span>vues cumulées</span></div>
      <div class="kpi"><b>${millionClub}</b><span>vidéos à +1 M de vues</span></div>
    </div>
    <div class="cover-who">
      <div>
        <h3>Baptiste Didier · Clip2EP</h3>
        <p>Créateur de contenu spécialisé dans les parcs d'attractions depuis 2023. Une vidéo par jour, 14 parcs filmés en Europe et aux États-Unis.</p>
        <div class="chan"><span>TikTok ${CONTACT.tiktok}</span><span>YouTube ${CONTACT.youtube}</span><span>Facebook Clip2EP</span><span>Instagram ${CONTACT.instagram}</span></div>
      </div>
      <div>
        <h3>Déjà partenaire de</h3>
        <p><strong>Efteling · Toverland · Energylandia · Bobbejaanland</strong></p>
        <p>${compact(partnerViews)} de vues générées pour ces quatre parcs, avec une audience <strong>française à 56 % sur TikTok et 86 % sur YouTube</strong>.</p>
      </div>
    </div>
    <div class="logos logos--partners">${PARTNERS.map((p) => `<div><img src="../${p.logo}" alt="${esc(p.name)}"></div>`).join('')}</div>
    <p class="cover-site">Portfolio interactif : <strong>${CONTACT.site}</strong> · ${CONTACT.email} · ${CONTACT.phone}</p>
  </div>
</section>

<!-- 2. Profil & audience -->
<section class="page">
  <div class="rail"></div>
  <p class="kicker">Profil</p>
  <h2>Pourquoi Clip2EP ?</h2>
  <p class="lead">Je connais les parcs d'attractions, je maîtrise TikTok et j'ai déjà construit une importante communauté francophone.</p>
  <div class="grid3">
    <div class="card card--accent"><h3>Je connais les parcs</h3><p>14 parcs filmés, 4 partenariats officiels. Je sais quelles attractions mettre en avant, où placer la caméra en toute sécurité et comment travailler avec les équipes marketing et opérations.</p></div>
    <div class="card card--accent"><h3>Je maîtrise TikTok</h3><p>Une vidéo publiée chaque jour, <strong>${full(channels.tiktok?.likes)}</strong> likes et ${millionClub} vidéos au-delà du million de vues. Je connais les tendances, sons et accroches qui fonctionnent en France.</p></div>
    <div class="card card--accent"><h3>Une communauté francophone</h3><p>Un public jeune et français, exactement celui que les parcs européens veulent attirer : 70 % des abonnés TikTok ont entre 18 et 34 ans.</p></div>
  </div>

  <h2 style="font-size:15pt;margin-top:9mm">Audience</h2>
  <div class="grid2 aud">
    <div class="card">
      <h3>TikTok · ${compact(channels.tiktok?.followers)} abonnés</h3>
      <h4>Top pays</h4>
      <ul class="bars">
        <li>France<span class="bar"><i style="width:56.3%"></i></span><b>56,3 %</b></li>
        <li>Allemagne<span class="bar"><i style="width:4.6%"></i></span><b>4,6 %</b></li>
        <li>Belgique<span class="bar"><i style="width:3.8%"></i></span><b>3,8 %</b></li>
        <li>Suisse<span class="bar"><i style="width:3.8%"></i></span><b>3,8 %</b></li>
      </ul>
      <h4>Âge</h4>
      <ul class="bars">
        <li>18-24 ans<span class="bar"><i style="width:37.2%"></i></span><b>37,2 %</b></li>
        <li>25-34 ans<span class="bar"><i style="width:33.1%"></i></span><b>33,1 %</b></li>
        <li>35-44 ans<span class="bar"><i style="width:17.8%"></i></span><b>17,8 %</b></li>
        <li>45 ans et +<span class="bar"><i style="width:11.9%"></i></span><b>11,9 %</b></li>
      </ul>
      <h4>Genre</h4>
      <ul class="bars">
        <li>Femmes<span class="bar"><i style="width:55%"></i></span><b>55 %</b></li>
        <li>Hommes<span class="bar"><i style="width:43%"></i></span><b>43 %</b></li>
      </ul>
    </div>
    <div class="card">
      <h3>YouTube · ${compact(channels.youtube?.subscribers)} abonnés · ${compact(channels.youtube?.views)} vues</h3>
      <h4>Top pays</h4>
      <ul class="bars">
        <li>France<span class="bar"><i style="width:85.7%"></i></span><b>85,7 %</b></li>
        <li>Belgique<span class="bar"><i style="width:4.8%"></i></span><b>4,8 %</b></li>
        <li>Canada<span class="bar"><i style="width:2.1%"></i></span><b>2,1 %</b></li>
        <li>Suisse<span class="bar"><i style="width:2%"></i></span><b>2,0 %</b></li>
      </ul>
      <h4>Âge</h4>
      <ul class="bars">
        <li>13-24 ans<span class="bar"><i style="width:30.2%"></i></span><b>30,2 %</b></li>
        <li>25-34 ans<span class="bar"><i style="width:20.3%"></i></span><b>20,3 %</b></li>
        <li>35-44 ans<span class="bar"><i style="width:27.6%"></i></span><b>27,6 %</b></li>
        <li>45 ans et +<span class="bar"><i style="width:21.9%"></i></span><b>21,9 %</b></li>
      </ul>
      <h4>Genre</h4>
      <ul class="bars">
        <li>Femmes<span class="bar"><i style="width:53.3%"></i></span><b>53,3 %</b></li>
        <li>Hommes<span class="bar"><i style="width:46.5%"></i></span><b>46,5 %</b></li>
      </ul>
    </div>
  </div>
  <p class="fineprint">Données d'audience issues des statistiques TikTok et YouTube Studio. Abonnés et vues mis à jour le ${generatedLabel}.</p>
  ${footer(2)}
</section>

<!-- 3. Partenariats réalisés -->
<section class="page">
  <div class="rail"></div>
  <p class="kicker">Références</p>
  <h2>Partenariats réalisés</h2>
  <div class="total-band"><span><strong style="color:#fff">4 parcs partenaires</strong> · ${partners.reduce((s, p) => s + p.count, 0)} vidéos publiées</span><span><b>${compact(partnerViews)}</b> vues</span></div>
  ${partners.map((p) => `
  <div class="card partner">
    <div>
      <div class="p-head"><img src="../${p.logo}" alt=""><div><h3>${esc(p.name)}</h3><small>${esc(p.country)}${p.date ? ` · partenariat ${p.date}` : ''}</small></div></div>
      <p class="p-kind">${esc(p.kind)}</p>
      <div class="p-stats">
        <div><b>${p.count}</b><span>vidéos</span></div>
        <div><b>${compact(p.views)}</b><span>vues</span></div>
        <div><b>${compact(p.likes)}</b><span>likes</span></div>
        <div><b>${compact(p.comments)}</b><span>commentaires</span></div>
      </div>
    </div>
    <div class="p-vids">${p.top.map((v) => videoCard(v)).join('')}</div>
  </div>`).join('')}
  ${footer(3)}
</section>

<!-- 4. Autres parcs + meilleures vidéos -->
<section class="page">
  <div class="rail"></div>
  <p class="kicker">Portfolio</p>
  <h2>Mes meilleures vidéos TikTok</h2>
  <p class="lead">Des formats courts pensés pour capter l'attention dès la première seconde.</p>
  <div class="tops">${topTiktok.map((v) => videoCard(v)).join('')}</div>

  <h2 style="font-size:15pt;margin-top:10mm">Parcs filmés</h2>
  <p class="lead" style="margin-bottom:3mm">Au-delà de mes partenaires, j'ai mis en avant ces parcs dans mes vidéos, en Europe et aux États-Unis.</p>
  <div class="logos">${VISITED.map(([name, logo]) => `<div><img src="../${logo}" alt="${esc(name)}"></div>`).join('')}</div>

  <h2 style="font-size:15pt;margin-top:10mm">Mon matériel</h2>
  <div class="grid3" style="grid-template-columns:repeat(5,1fr)">
    ${[['harnaistorse', 'Harnais torse'], ['insta360-x4', 'Insta360 X4'], ['iphone16pro', 'iPhone 16 Pro'], ['perche', 'Perche'], ['raybanmeta', 'Ray-Ban Meta']].map(([img, name]) => `
    <div class="card" style="text-align:center;padding:3mm"><img src="../img/cam/${img}.webp" alt="" style="height:20mm;max-width:100%;object-fit:contain"><p style="font-weight:700;margin-top:1mm">${name}</p></div>`).join('')}
  </div>
  <p class="fineprint">Tournages embarqués (POV) uniquement avec du matériel fixé et dans le respect des règles de sécurité de chaque attraction.</p>
  ${footer(4)}
</section>

<!-- 5. L'offre -->
<section class="page page--night">
  <div class="rail"></div>
  <p class="kicker">Mon offre</p>
  <h2>Votre TikTok français, clé en main</h2>
  <p class="lead">Création, tournage et montage de vidéos TikTok en français, livrées prêtes à publier sur le compte officiel de votre parc.</p>
  <div class="steps">
    <div class="card"><h3>Idées & brief</h3><p>Concepts adaptés à votre calendrier (nouveautés, saisons, Halloween, hiver) et aux tendances françaises du moment. Validation avant tournage.</p></div>
    <div class="card"><h3>Tournage sur place</h3><p>POV embarqués, plans immersifs, réactions et coulisses, en coordination avec vos équipes et dans le respect des consignes de sécurité.</p></div>
    <div class="card"><h3>Montage prêt à publier</h3><p>Format vertical 9:16, accroche dans les 2 premières secondes, sous-titres et légendes en français, sons tendance.</p></div>
    <div class="card"><h3>Livraison & bilan</h3><p>Fichiers HD, légendes et hashtags fournis. Bilan des performances (vues, rétention, partages) après publication.</p></div>
  </div>

  <h2 style="font-size:15pt;margin-top:8mm">3 vidéos de démonstration</h2>
  <div class="grid3">
    ${DEMOS.map((d) => {
      const v = byId.get(`tiktok:${d.id}`);
      return `<div class="card demo" style="grid-template-columns:1fr">
        ${v ? videoCard(v, d.park) : ''}
        <div><p class="fmt">${esc(d.format)}</p><p>${esc(d.why)}</p><p><em>Structure :</em> ${esc(d.plan)}</p></div>
      </div>`;
    }).join('')}
  </div>
  ${footer(5)}
</section>

<!-- 6. Formules -->
<section class="page">
  <div class="rail"></div>
  <p class="kicker">Formules</p>
  <h2>Commencer par un test</h2>
  <p class="lead">Une collaboration test de 2 à 3 vidéos pour mesurer les résultats sur votre compte, puis un forfait mensuel si l'essai vous convient.</p>
  <div class="price-test">
    <div>
      <h3>${PRICING.test.title} · ${PRICING.test.detail}</h3>
      <p>1 journée de tournage dans votre parc, montage complet, 1 aller-retour de modifications par vidéo, légendes et hashtags en français, bilan à 30 jours.</p>
    </div>
    <div class="price-rows">${PRICING.test.prices.map(([k, v]) => `<div><span>${k}</span><b>${v}</b></div>`).join('')}</div>
  </div>
  <div class="plans">
    ${PRICING.monthly.map((p) => `
    <div class="card plan${p.featured ? ' plan--featured' : ''}">
      ${p.featured ? '<span class="tag">Recommandé</span>' : ''}
      <h3>${p.title}</h3>
      <p class="amount">${p.price}</p><p class="per">HT / mois</p>
      <p class="vids">${p.videos}</p>
      <p>${p.note}</p>
    </div>`).join('')}
  </div>
  <h3 style="margin-top:6mm">Inclus dans chaque formule</h3>
  <ul class="deliver">
    <li>Vidéos verticales HD prêtes à publier</li>
    <li>Sous-titres et légendes en français</li>
    <li>Droits d'utilisation sur vos réseaux officiels</li>
    <li>Planning éditorial partagé</li>
    <li>Veille des tendances TikTok France</li>
    <li>Bilan de performance</li>
  </ul>
  <ul class="fineprint">
    <li>Tarifs indicatifs hors taxes, hors frais de déplacement et d'hébergement (pris en charge par le parc ou refacturés au réel).</li>
    <li>Option relais : publication en collaboration sur ${CONTACT.tiktok} (${compact(channels.tiktok?.followers)} abonnés) pour toucher directement ma communauté. Sur devis.</li>
    <li>Engagement mensuel de 3 mois minimum, renouvelable ; tournages regroupés pour limiter les déplacements.</li>
  </ul>
  <div class="contact-box">
    <h3>Parlons de votre prochaine saison</h3>
    <div><span>Email</span>${CONTACT.email}</div>
    <div><span>Téléphone</span>${CONTACT.phone}</div>
    <div><span>TikTok · YouTube</span>${CONTACT.tiktok} · ${CONTACT.youtube}</div>
    <div><span>Facebook · Instagram</span>Clip2EP · ${CONTACT.instagram}</div>
  </div>
  ${footer(6)}
</section>

</body>
</html>`;

fs.mkdirSync(OUT_DIR, { recursive: true });
fs.writeFileSync(HTML_FILE, html);
console.log(`HTML : ${path.relative(ROOT, HTML_FILE)}`);

(async () => {
  let chromium;
  try {
    ({ chromium } = require('playwright'));
  } catch {
    console.log('Playwright absent : ouvrez dossier/dossier.html et imprimez-le en PDF (A4, sans marges).');
    return;
  }
  const browser = await chromium.launch();
  const page = await browser.newPage();
  await page.goto(`file://${HTML_FILE}`, { waitUntil: 'networkidle' });
  await page.evaluate(() => document.fonts.ready);
  await page.pdf({ path: PDF_FILE, format: 'A4', printBackground: true, preferCSSPageSize: true });
  await browser.close();
  console.log(`PDF : ${path.relative(ROOT, PDF_FILE)}`);
})();
