// Résumé des stats pour l'accueil (stats/stats_summary.json), tiré du fichier
// complet. Lancé chaque nuit par la GitHub Action et par « npm run build ».
import fs from 'node:fs';
import { VIDEO_FORMATS } from '../assets/js/i18n-offer.js';
import { PARKS } from '../assets/js/parks.js';
import { parseStats, summarize } from '../assets/js/stats.js';

const file = (name) => new URL(`../stats/${name}`, import.meta.url);
const stats = parseStats(JSON.parse(fs.readFileSync(file('stats_compact.json'), 'utf8')));
fs.writeFileSync(file('stats_summary.json'), `${JSON.stringify(summarize(stats, PARKS, VIDEO_FORMATS))}\n`);
