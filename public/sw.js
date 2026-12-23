// The build replaces these two values (see precacheServiceWorker in vite.config.ts). The version
// changes with any built file, so each build has one cache that holds exactly its own files.
const CACHE_NAME = 'lattice-shell-__BUILD_VERSION__';
const PRECACHE_URLS = ['__PRECACHE_URLS__'];

self.addEventListener('install', (event) => {
  // If a file is missing the install fails, and the previous worker keeps its complete cache.
  event.waitUntil(
    caches
      .open(CACHE_NAME)
      .then((cache) => cache.addAll(PRECACHE_URLS.map((url) => new Request(url, { cache: 'reload' }))))
      .then(() => self.skipWaiting())
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches
      .keys()
      .then((keys) => Promise.all(keys.filter((key) => key !== CACHE_NAME).map((key) => caches.delete(key))))
      .then(() => self.clients.claim())
  );
});

function fromCache(key) {
  return caches.open(CACHE_NAME).then((cache) => cache.match(key));
}

self.addEventListener('fetch', (event) => {
  const { request } = event;
  if (request.method !== 'GET') return;

  const url = new URL(request.url);
  if (url.origin !== self.location.origin) return;
  if (url.pathname.startsWith('/api') || url.pathname.startsWith('/ws')) return;

  if (request.mode === 'navigate') {
    // Every page is the same document, cached as '/' together with the assets it refers to.
    event.respondWith(fetch(request).catch(() => fromCache('/').then((cached) => cached || Response.error())));
    return;
  }

  event.respondWith(fromCache(request).then((cached) => cached || fetch(request)));
});
