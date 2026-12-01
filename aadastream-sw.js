/* AADAmeet stream helper: answers the video element's range requests from the page that owns the stream. Keep it next to the HTML file. */
self.addEventListener('install',()=>self.skipWaiting());
self.addEventListener('activate',e=>e.waitUntil(clients.claim()));
self.addEventListener('fetch',e=>{
 const u=new URL(e.request.url),i=u.pathname.indexOf('/__aadastream/');
 if(i<0)return;
 const sid=u.pathname.slice(i+14).split('.')[0];
 e.respondWith((async()=>{
  const m=/bytes=(\d*)-(\d*)/.exec(e.request.headers.get('range')||''),a=m?m[1]:'',z=m?m[2]:'',s=a?+a:0,t=a&&z?+z:-1,suf=!a&&z?+z:0;
  const cs=await clients.matchAll({type:'window'});
  const r=await new Promise(res=>{
   let n=cs.length;if(!n)return res(null);
   const to=setTimeout(()=>res(null),45000);
   cs.forEach(c=>{const ch=new MessageChannel();
    ch.port1.onmessage=ev=>{if(ev.data){clearTimeout(to);res(ev.data)}else if(!--n){clearTimeout(to);res(null)}};
    c.postMessage({aadaStream:sid,s,t,suf},[ch.port2])})});
  if(!r)return new Response('Stream unavailable',{status:503});
  if(r.bad)return new Response('Range not satisfiable',{status:416,headers:{'Content-Range':'bytes */'+r.total}});
  return new Response(r.buf,{status:206,headers:{'Content-Type':r.type,'Content-Range':'bytes '+r.s+'-'+r.e+'/'+r.total,'Accept-Ranges':'bytes','Content-Length':String(r.buf.byteLength),'Cache-Control':'no-store'}})})())});
