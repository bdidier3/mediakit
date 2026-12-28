// Mémoire du site chez le visiteur : dès la deuxième visite, presque plus rien
// n'est retéléchargé, et le parc s'ouvre même sans réseau.
// Source : assets/js/sw.js, copiée à la racine par « npm run build ».
//
// - page et stats : toujours le réseau d'abord, la copie ne sert que hors connexion ;
// - fichiers dont le nom ou l'adresse change à chaque version : la copie suffit ;
// - polices et images : la copie tout de suite, rafraîchie en arrière-plan ;
// - vidéos, PDF, vignettes et autres sites : on n'y touche pas.

const VERSION = '__VERSION__';
const BUILD_CACHE = `mediakit-build-${VERSION}`;
const PAGES_CACHE = 'mediakit-pages';
const MEDIA_CACHE = 'mediakit-media';
const ROOT = new URL('./', self.location).pathname;

// Renvoie [stratégie, cache] pour une adresse du site, ou null si on la laisse passer.
function ruleFor(url, isPage) {
  if (url.origin !== self.location.origin || !url.pathname.startsWith(ROOT)) {
    return null;
  }
  const path = url.pathname.slice(ROOT.length);
  if (isPage) {
    return path === '' || path.endsWith('.html') ? ['network', PAGES_CACHE] : null;
  }
  if (path.startsWith('stats/')) {
    return ['network', PAGES_CACHE];
  }
  if (path.startsWith('assets/dist/')) {
    return ['cache', BUILD_CACHE];
  }
  if (path.startsWith('assets/fonts/') || (path.startsWith('img/') && !path.startsWith('img/video/'))) {
    return ['refresh', MEDIA_CACHE];
  }
  return null;
}

async function store(cacheName, key, response) {
  if (response.status === 200 && response.type === 'basic') {
    try {
      await (await caches.open(cacheName)).put(key, response);
    } catch {
      // Espace plein : le site fonctionne sans copie.
    }
  }
}

self.addEventListener('install', () => self.skipWaiting());

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    const names = await caches.keys();
    await Promise.all(names
      .filter((name) => name.startsWith('mediakit-build-') && name !== BUILD_CACHE)
      .map((name) => caches.delete(name)));
    await self.clients.claim();
  })());
});

self.addEventListener('fetch', (event) => {
  const { request } = event;
  if (request.method !== 'GET' || request.headers.has('range')) {
    return;
  }
  const url = new URL(request.url);
  const rule = ruleFor(url, request.mode === 'navigate');
  if (!rule) {
    return;
  }
  const [strategy, cacheName] = rule;
  // Une page garde la même copie quels que soient ses paramètres.
  const key = request.mode === 'navigate' ? url.origin + url.pathname : request.url;
  const fromNetwork = async () => {
    const response = await fetch(request);
    event.waitUntil(store(cacheName, key, response.clone()));
    return response;
  };
  const fromCache = async () => (await caches.open(cacheName)).match(key);

  event.respondWith((async () => {
    if (strategy === 'network') {
      try {
        return await fromNetwork();
      } catch (error) {
        const copy = await fromCache();
        if (copy) {
          return copy;
        }
        throw error;
      }
    }
    const copy = await fromCache();
    if (!copy) {
      return fromNetwork();
    }
    if (strategy === 'refresh') {
      event.waitUntil(fromNetwork().catch(() => {}));
    }
    return copy;
  })());
});

// Première visite : la page signale ce qu'elle a déjà chargé, pour le garder aussi.
self.addEventListener('message', (event) => {
  if (event.data?.type !== 'keep') {
    return;
  }
  event.waitUntil(Promise.all(event.data.urls.map(async (address) => {
    const url = new URL(address);
    const rule = ruleFor(url, url.pathname === ROOT || url.pathname.endsWith('.html'));
    if (!rule || await (await caches.open(rule[1])).match(address)) {
      return;
    }
    try {
      await store(rule[1], address, await fetch(address));
    } catch {
      // Tant pis : ce fichier sera gardé à la prochaine visite.
    }
  })));
});
