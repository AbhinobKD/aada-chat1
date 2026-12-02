/* AADAmeet stream helper (v2).
   Answers the <video> element's range requests from the page that owns the stream. Keep it next to index.html.
   - /__aadastream/__ping      -> instant "ok", lets the page prove interception works before it starts a stream
   - /__aadastream/<id>.<ext>  -> asks the requesting tab for the byte range and replies 206 (HEAD gets headers only)
   - asks the tab that made the request first, then any other tab; aborted requests release their channel at once */
const ASK_MS = 45000;
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(clients.claim()));

function ask(list, msg, signal) {
  return new Promise(done => {
    if (!list.length) return done(null);
    let left = list.length, over = false;
    const ports = [];
    const finish = r => {
      if (over) return;
      over = true;
      clearTimeout(timer);
      ports.forEach(p => { try { p.onmessage = null; p.close(); } catch (_) {} });
      done(r);
    };
    const timer = setTimeout(() => finish(null), ASK_MS);
    if (signal) signal.addEventListener('abort', () => finish(null), { once: true });
    list.forEach(c => {
      const ch = new MessageChannel();
      ports.push(ch.port1);
      ch.port1.onmessage = ev => {
        if (ev.data) finish(ev.data);
        else if (--left === 0) finish(null);
      };
      try { c.postMessage(msg, [ch.port2]); } catch (_) { if (--left === 0) finish(null); }
    });
  });
}

self.addEventListener('fetch', e => {
  const u = new URL(e.request.url);
  if (u.origin !== self.location.origin) return;
  const i = u.pathname.indexOf('/__aadastream/');
  if (i < 0) return;
  const tail = u.pathname.slice(i + 14);

  if (tail === '__ping') {
    e.respondWith(new Response('ok', { status: 200, headers: { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' } }));
    return;
  }

  const sid = tail.split('.')[0], head = e.request.method === 'HEAD';
  e.respondWith((async () => {
    const m = /bytes=(\d*)-(\d*)/.exec(e.request.headers.get('range') || '');
    const a = m ? m[1] : '', z = m ? m[2] : '';
    let s = a ? +a : 0, t = a && z ? +z : -1;
    const suf = !a && z ? +z : 0;
    if (head) { s = 0; t = 0; }

    const msg = { aadaStream: sid, s, t, suf };
    const first = e.clientId ? await clients.get(e.clientId).catch(() => null) : null;
    let r = first ? await ask([first], msg, e.request.signal) : null;
    if (!r && !(e.request.signal && e.request.signal.aborted)) {
      const all = (await clients.matchAll({ type: 'window', includeUncontrolled: true })).filter(c => !first || c.id !== first.id);
      r = await ask(all, msg, e.request.signal);
    }

    if (!r) return new Response('Stream unavailable', { status: 503, headers: { 'Cache-Control': 'no-store', 'Retry-After': '2' } });
    if (r.bad) return new Response('Range not satisfiable', { status: 416, headers: { 'Content-Range': 'bytes */' + r.total, 'Cache-Control': 'no-store' } });
    if (head) {
      return new Response(null, { status: 200, headers: { 'Content-Type': r.type, 'Accept-Ranges': 'bytes', 'Content-Length': String(r.total), 'Cache-Control': 'no-store' } });
    }
    return new Response(r.buf, {
      status: 206,
      headers: {
        'Content-Type': r.type,
        'Content-Range': 'bytes ' + r.s + '-' + r.e + '/' + r.total,
        'Accept-Ranges': 'bytes',
        'Content-Length': String(r.buf.byteLength),
        'Cache-Control': 'no-store'
      }
    });
  })());
});
