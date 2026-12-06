/* AADAmeet stream helper (v3).
   Answers the <video> element's range requests from the page that owns the stream. Keep it next to index.html.
   - /__aadastream/__ping      -> instant "ok", lets the page prove interception works before it starts a stream
   - /__aadastream/<id>.<ext>  -> asks the requesting tab for the byte range. ?m=s (default for Chromium/Firefox): the answer is a STREAM, one chunk at a time,
                                  paced by the player (flow control), so playback starts on the first block and never waits between ranges.
                                  ?m=b (Safari/iOS): one buffered 206 per request, as in v2.
   - asks the tab that made the request first, then any other tab; cancelled requests release their channel at once */
const ASK_MS = 45000;
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', e => e.waitUntil(clients.claim()));

/* ask every candidate tab; the first real answer wins and keeps its port open (a stream needs it), the other ports are closed */
function ask(list, msg, signal) {
  return new Promise(done => {
    if (!list.length) return done(null);
    let left = list.length, over = false;
    const ports = [];
    const finish = (r, winner) => {
      if (over) return;
      over = true;
      clearTimeout(timer);
      ports.forEach(p => { if (p !== winner) { try { p.onmessage = null; p.close(); } catch (_) {} } });
      done(r ? { r, port: winner } : null);
    };
    const timer = setTimeout(() => finish(null), ASK_MS);
    if (signal) signal.addEventListener('abort', () => finish(null), { once: true });
    list.forEach(c => {
      const ch = new MessageChannel();
      ports.push(ch.port1);
      ch.port1.onmessage = ev => {
        if (ev.data) finish(ev.data, ch.port1);
        else if (--left === 0) finish(null);
      };
      try { c.postMessage(msg, [ch.port2]); } catch (_) { if (--left === 0) finish(null); }
    });
  });
}

/* the body of a streamed answer. Each pull() asks the page for exactly one more chunk, so the page only ever sends what the player will actually read. */
function streamBody(port, fin) {
  let pend = null, closed = false;
  const wake = () => { if (pend) { const p = pend; pend = null; p(); } };
  const shut = () => { if (!closed) { closed = true; try { port.onmessage = null; port.close(); } catch (_) {} fin(); wake(); } };
  return new ReadableStream({
    start(c) {
      port.onmessage = ev => {
        const m = ev.data || {};
        if (m.buf) { try { c.enqueue(new Uint8Array(m.buf)); } catch (_) {} wake(); }
        else if (m.end) { try { c.close(); } catch (_) {} shut(); }
        else if (m.err) { try { c.error(new Error('stream')); } catch (_) {} shut(); }
      };
    },
    pull() {
      if (closed) return;
      return new Promise(res => { pend = res; try { port.postMessage({ credit: 1 }); } catch (_) { shut(); } });
    },
    cancel() { try { port.postMessage({ cancel: 1 }); } catch (_) {} shut(); }
  }, { highWaterMark: 2 });
}

self.addEventListener('fetch', e => {
  const u = new URL(e.request.url);
  if (u.origin !== self.location.origin) return;
  const i = u.pathname.indexOf('/__aadastream/');
  if (i < 0) return;
  const tail = u.pathname.slice(i + 14);

  if (tail === '__ping') {
    e.respondWith(new Response('ok v3', { status: 200, headers: { 'Content-Type': 'text/plain', 'Cache-Control': 'no-store' } }));
    return;
  }

  const sid = tail.split('.')[0], head = e.request.method === 'HEAD', streaming = u.searchParams.get('m') !== 'b' && !head;
  let fin; const alive = new Promise(r => fin = r);
  e.waitUntil(alive);                                   /* keeps the worker alive for as long as a streamed body is being read */
  e.respondWith((async () => {
    let streamed = false;
    try {
      const m = /bytes=(\d*)-(\d*)/.exec(e.request.headers.get('range') || '');
      const a = m ? m[1] : '', z = m ? m[2] : '';
      let s = a ? +a : 0, t = a && z ? +z : -1;
      const suf = !a && z ? +z : 0;
      if (head) { s = 0; t = 0; }

      const msg = { aadaStream: sid, s, t, suf, m: streaming ? 's' : 'b' };
      const first = e.clientId ? await clients.get(e.clientId).catch(() => null) : null;
      let got = first ? await ask([first], msg, e.request.signal) : null;
      if (!got && !(e.request.signal && e.request.signal.aborted)) {
        const all = (await clients.matchAll({ type: 'window', includeUncontrolled: true })).filter(c => !first || c.id !== first.id);
        got = await ask(all, msg, e.request.signal);
      }

      if (!got) return new Response('Stream unavailable', { status: 503, headers: { 'Cache-Control': 'no-store', 'Retry-After': '2' } });
      const r = got.r;
      if (r.bad) { try { got.port.close(); } catch (_) {} return new Response('Range not satisfiable', { status: 416, headers: { 'Content-Range': 'bytes */' + r.total, 'Cache-Control': 'no-store' } }); }
      if (head) {
        try { got.port.close(); } catch (_) {}
        return new Response(null, { status: 200, headers: { 'Content-Type': r.type, 'Accept-Ranges': 'bytes', 'Content-Length': String(r.total), 'Cache-Control': 'no-store' } });
      }
      if (r.stream) {                                   /* streamed answer: headers now, bytes as the page produces them */
        streamed = true;
        return new Response(streamBody(got.port, fin), {
          status: 206,
          headers: {
            'Content-Type': r.type,
            'Content-Range': 'bytes ' + r.s + '-' + r.e + '/' + r.total,
            'Accept-Ranges': 'bytes',
            'Content-Length': String(r.e - r.s + 1),
            'Cache-Control': 'no-store'
          }
        });
      }
      try { got.port.close(); } catch (_) {}
      return new Response(r.buf, {                      /* buffered answer (older page, or ?m=b) */
        status: 206,
        headers: {
          'Content-Type': r.type,
          'Content-Range': 'bytes ' + r.s + '-' + r.e + '/' + r.total,
          'Accept-Ranges': 'bytes',
          'Content-Length': String(r.buf.byteLength),
          'Cache-Control': 'no-store'
        }
      });
    } finally { if (!streamed) fin(); }
  })());
});
