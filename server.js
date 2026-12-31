// ピッタリ寿司 オンライン対戦サーバー
// 役割: ゲーム画面を配ることと、同じ部屋にいる人どうしの状態を中継することだけ。何も保存しない。
'use strict';
const http = require('http'), fs = require('fs'), os = require('os'), path = require('path'), crypto = require('crypto');
const { WebSocketServer } = require('ws');
const PORT = Number(process.env.PORT) || 3000;
const PAGE = path.join(__dirname, 'public', 'index.html');
const MAX_CLIENTS = 400, MAX_PEERS = 60, MAX_ROOMS = 4;

const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/healthz') return res.writeHead(200).end('ok');
  if (url !== '/' || req.method !== 'GET') return res.writeHead(404).end('Not found');
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache', 'X-Content-Type-Options': 'nosniff', 'X-Frame-Options': 'DENY' });
  fs.createReadStream(PAGE).pipe(res);
});

const rooms = new Map(); // 部屋名 -> { peers: Map(id -> {ws, p}), timer }
const NAME = /^[a-z0-9][a-z0-9_.-]{0,47}$/;
function push(name) { // 変化をまとめて、部屋の全員に最新の状態を送る
  const r = rooms.get(name);
  if (!r || r.timer) return;
  r.timer = setTimeout(() => {
    r.timer = null;
    const msg = JSON.stringify({ r: name, peers: [...r.peers].map(([id, x]) => ({ id, p: x.p })) });
    for (const x of r.peers.values()) if (x.ws.readyState === 1) x.ws.send(msg);
  }, 40);
}
function leave(c, name) {
  const r = rooms.get(name);
  c.rooms.delete(name);
  if (!r || !r.peers.delete(c.id)) return;
  if (r.peers.size) push(name); else { clearTimeout(r.timer); rooms.delete(name); }
}

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 8192 });
wss.on('connection', (ws, req) => {
  let host = '';
  try { host = new URL(req.headers.origin).host; } catch {}
  if (host !== req.headers.host || wss.clients.size > MAX_CLIENTS) return ws.close();
  const c = { id: crypto.randomBytes(8).toString('hex'), rooms: new Set() };
  let count = 0;
  const tick = setInterval(() => { count = 0; }, 1000);
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', (raw) => {
    if (++count > 60) return ws.close();
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;
    if (typeof m.j === 'string' && NAME.test(m.j) && !c.rooms.has(m.j)) {
      const r = rooms.get(m.j) || { peers: new Map(), timer: null };
      const limit = m.j.startsWith('m-') ? 2 : MAX_PEERS;
      const allowed = !m.j.startsWith('m-') || m.j.split('-').includes(c.id); // 対戦部屋に入れるのは当人だけ
      if (c.rooms.size >= MAX_ROOMS || r.peers.size >= limit || !allowed) return ws.send(JSON.stringify({ r: m.j, full: true }));
      r.peers.set(c.id, { ws, p: {} });
      rooms.set(m.j, r); c.rooms.add(m.j); push(m.j);
    } else if (typeof m.l === 'string') leave(c, m.l);
    else if (typeof m.p === 'string' && c.rooms.has(m.p) && m.d && typeof m.d === 'object' && !Array.isArray(m.d)) {
      const x = rooms.get(m.p).peers.get(c.id), next = { ...x.p, ...m.d };
      if (JSON.stringify(next).length > 4096) return;
      x.p = next; push(m.p);
    }
  });
  ws.on('close', () => { clearInterval(tick); for (const n of [...c.rooms]) leave(c, n); });
  ws.send(JSON.stringify({ id: c.id }));
});
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 10000).unref();

server.listen(PORT, () => {
  console.log(`起動しました\n  このパソコン:        http://localhost:${PORT}`);
  for (const list of Object.values(os.networkInterfaces())) for (const a of list || []) {
    if (a.family === 'IPv4' && !a.internal) console.log(`  同じWi-Fiのスマホ:   http://${a.address}:${PORT}`);
  }
});
