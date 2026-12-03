// WINTER RUSSIA: простой сервер обмена данными между игроками (WebSocket)
const http = require('http');
const { WebSocketServer } = require('ws');

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('WINTER RUSSIA server OK, players: ' + wss.clients.size);
});
const wss = new WebSocketServer({ server, maxPayload: 4096 });
const last = new Map(); // id -> {d, t}: последняя позиция каждого игрока

wss.on('connection', (ws) => {
  ws.alive = true; ws.msgs = 0; ws.win = Date.now();
  ws.on('pong', () => { ws.alive = true; });
  // новому игроку сразу отдаём, где все остальные
  const now = Date.now();
  for (const [id, v] of last) {
    if (now - v.t < 20000 && ws.readyState === 1) ws.send(JSON.stringify({ k: 'pos', d: v.d }));
  }
  ws.on('message', (raw) => {
    const t = Date.now();
    if (t - ws.win > 1000) { ws.win = t; ws.msgs = 0; }
    if (++ws.msgs > 120) return; // защита от спама
    let m; try { m = JSON.parse(raw.toString()); } catch (e) { return; }
    if (!m || typeof m.k !== 'string' || !m.d || typeof m.d !== 'object') return;
    if (!['pos', 'chat', 'shot', 'hit', 'kill', 'jump'].includes(m.k)) return;
    if (m.k === 'pos' && typeof m.d.id === 'string' && m.d.id.length <= 16) {
      ws.pid = m.d.id; last.set(m.d.id, { d: m.d, t });
    }
    const out = JSON.stringify({ k: m.k, d: m.d });
    for (const c of wss.clients) if (c !== ws && c.readyState === 1) c.send(out);
  });
});

// держим соединения живыми и чистим мёртвые
setInterval(() => {
  for (const c of wss.clients) {
    if (!c.alive) { c.terminate(); continue; }
    c.alive = false; c.ping();
  }
  const now = Date.now();
  for (const [id, v] of last) if (now - v.t > 60000) last.delete(id);
}, 20000);

server.listen(process.env.PORT || 3000, () => console.log('listening'));
