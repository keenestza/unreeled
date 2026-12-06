const CACHE_NAME = 'unreeled-v17';
const STATIC_ASSETS = [
  '/',
  '/index.html',
  '/manifest.json',
  '/vendor/supabase.min.js',
  '/assets/merchshake-mark-square.png?v=2',
  '/og-image.png',
];

// Install: cache core shell assets
self.addEventListener('install', event => {
  event.waitUntil(
    caches.open(CACHE_NAME).then(cache => cache.addAll(STATIC_ASSETS))
  );
  self.skipWaiting();
});

// Activate: purge older caches
self.addEventListener('activate', event => {
  event.waitUntil(
    caches.keys().then(keys =>
      Promise.all(keys.filter(k => k !== CACHE_NAME).map(k => caches.delete(k)))
    )
  );
  self.clients.claim();
});

// Fetch: network-first for same-origin shell & API; skip third-party & huge archive JSON caching
self.addEventListener('fetch', event => {
  if (event.request.method !== 'GET') return;
  const url = new URL(event.request.url);

  // Skip cross-origin requests (posters, Supabase, fonts, analytics) so cache doesn't grow unbounded
  if (url.origin !== self.location.origin) return;
  // Don't cache large historical archive JSONs or dynamic API search responses
  if (url.pathname.startsWith('/data/releases_') || url.pathname.startsWith('/api/')) return;

  event.respondWith(
    fetch(event.request)
      .then(response => {
        if (response.ok && response.type === 'basic') {
          const clone = response.clone();
          caches.open(CACHE_NAME).then(cache => cache.put(event.request, clone));
        }
        return response;
      })
      .catch(() => caches.match(event.request))
  );
});

// Push notifications
self.addEventListener('push', event => {
  const data = event.data ? event.data.json() : {};
  const title = data.title || 'UNREELED';
  const options = {
    body: data.body || 'New releases available!',
    icon: data.icon || '/og-image.png',
    badge: '/og-image.png',
    tag: 'unreeled-notify',
    data: { url: data.url || '/' },
  };
  event.waitUntil(self.registration.showNotification(title, options));
});

self.addEventListener('notificationclick', event => {
  event.notification.close();
  event.waitUntil(clients.openWindow(event.notification.data.url || '/'));
});
