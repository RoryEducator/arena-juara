// Arena Juara online server: random matchmaking + message relay for 2-player games.
// Run: node server.js   (PORT env var, default 8080)
const http = require('http');
const { WebSocketServer } = require('ws');
const fs = require('fs');
const path = require('path');
const zlib = require('zlib');

const PORT = process.env.PORT || 8080;
const GAMES = ['badminton', 'tenis', 'pickleball', 'bola', 'boling', 'catur', 'gasing', 'kata'];
const queues = Object.fromEntries(GAMES.map(g => [g, []]));
const rooms = new Map();
let nextId = 1;

// Serves the web game from ./public (index.wasm is stored gzipped as index.wasm.gz)
const PUB = path.join(__dirname, 'public');
// Large files are stored in parts (GitHub web upload limit); join them at startup.
for (const f of fs.readdirSync(PUB)) {
  const m = f.match(/^(.+)\.part1$/);
  if (!m) continue;
  const parts = [];
  for (let i = 1; fs.existsSync(path.join(PUB, `${m[1]}.part${i}`)); i++) parts.push(fs.readFileSync(path.join(PUB, `${m[1]}.part${i}`)));
  fs.writeFileSync(path.join(PUB, m[1]), Buffer.concat(parts));
  console.log(`joined ${m[1]} from ${parts.length} parts`);
}
const TYPES = { '.html': 'text/html; charset=utf-8', '.js': 'application/javascript', '.wasm': 'application/wasm',
  '.pck': 'application/octet-stream', '.png': 'image/png', '.json': 'application/json', '.txt': 'text/plain; charset=utf-8' };
const server = http.createServer((req, res) => {
  let u = decodeURIComponent((req.url || '/').split('?')[0]);
  if (u === '/status') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8', 'Access-Control-Allow-Origin': '*' });
    return res.end(`Arena Juara server OK · ${wss.clients.size} online\n`);
  }
  if (u === '/' || u === '') u = '/index.html';
  if (u.endsWith('/')) u += 'index.html';
  if (u === '/kbtown') { res.writeHead(301, { Location: '/kbtown/' }); return res.end(); }
  let f = path.normalize(path.join(PUB, u));
  if (!f.startsWith(PUB)) { res.writeHead(403); return res.end(); }
  const type = TYPES[path.extname(f)] || 'application/octet-stream';
  const headers = { 'Content-Type': type, 'Cache-Control': u.endsWith('.html') ? 'no-cache' : 'public, max-age=3600' };
  fs.stat(f, (err, st) => {
    if (!err && st.isFile()) {
      res.writeHead(200, { ...headers, 'Content-Length': st.size });
      return fs.createReadStream(f).pipe(res);
    }
    fs.stat(f + '.gz', (err2, st2) => {
      if (err2) {
        // Every Godot 4.4.1 web game shares the same engine file: serve the root copy.
        if (path.basename(f) === 'index.wasm' && path.dirname(f) !== PUB) {
          f = path.join(PUB, 'index.wasm');
          return fs.stat(f + '.gz', (e3, st3) => {
            if (e3) { res.writeHead(404); return res.end('Not found'); }
            res.writeHead(200, { ...headers, 'Content-Encoding': 'gzip', 'Content-Length': st3.size, 'Vary': 'Accept-Encoding' });
            fs.createReadStream(f + '.gz').pipe(res);
          });
        }
        res.writeHead(404, { 'Content-Type': 'text/plain' }); return res.end('Not found');
      }
      if (/\bgzip\b/.test(req.headers['accept-encoding'] || '')) {
        res.writeHead(200, { ...headers, 'Content-Encoding': 'gzip', 'Content-Length': st2.size, 'Vary': 'Accept-Encoding' });
        fs.createReadStream(f + '.gz').pipe(res);
      } else {
        res.writeHead(200, headers);
        fs.createReadStream(f + '.gz').pipe(zlib.createGunzip()).pipe(res);
      }
    });
  });
});
const wss = new WebSocketServer({ server, maxPayload: 256 * 1024 });

function send(ws, obj) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function cleanName(n) {
  n = String(n || '').replace(/[^\p{L}\p{N} _.-]/gu, '').trim().slice(0, 16);
  return n || 'Pemain';
}

function leaveQueue(ws) {
  for (const g of GAMES) {
    const q = queues[g];
    const i = q.indexOf(ws);
    if (i >= 0) q.splice(i, 1);
  }
}

function leaveRoom(ws, notify = true) {
  const room = rooms.get(ws.room);
  ws.room = null;
  if (!room) return;
  const other = room.players.find(p => p !== ws);
  rooms.delete(room.id);
  if (other) {
    other.room = null;
    if (notify) send(other, { t: 'left' });
  }
}

function startRoom(a, b, game) {
  const room = { id: nextId++, game, players: [a, b], rematch: new Set() };
  rooms.set(room.id, room);
  a.room = b.room = room.id;
  const seed = Math.floor(Math.random() * 1e9);
  send(a, { t: 'match', room: room.id, side: 0, opp: b.name, game, seed });
  send(b, { t: 'match', room: room.id, side: 1, opp: a.name, game, seed });
}

function stats() {
  const waiting = Object.fromEntries(GAMES.map(g => [g, queues[g].length]));
  const playing = {};
  for (const r of rooms.values()) playing[r.game] = (playing[r.game] || 0) + 2;
  return { t: 'stats', online: wss.clients.size, waiting, playing };
}

wss.on('connection', (ws) => {
  ws.name = 'Pemain';
  ws.room = null;
  ws.alive = true;
  ws.budget = 120;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', (raw) => {
    if (--ws.budget < 0) return; // flood guard (refilled every second)
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m.t !== 'string') return;
    switch (m.t) {
      case 'hello':
        ws.name = cleanName(m.name);
        send(ws, stats());
        break;
      case 'queue': {
        if (!GAMES.includes(m.game)) return;
        leaveQueue(ws);
        if (ws.room) leaveRoom(ws);
        const q = queues[m.game];
        const opp = q.find(o => o !== ws && o.readyState === 1);
        if (opp) {
          q.splice(q.indexOf(opp), 1);
          startRoom(opp, ws, m.game);
        } else {
          q.push(ws);
          send(ws, { t: 'waiting', game: m.game, ahead: q.length - 1 });
        }
        break;
      }
      case 'cancel':
        leaveQueue(ws);
        break;
      case 'm': {
        const room = rooms.get(ws.room);
        if (!room) return;
        const other = room.players.find(p => p !== ws);
        send(other, { t: 'm', d: m.d });
        break;
      }
      case 'rematch': {
        const room = rooms.get(ws.room);
        if (!room) return;
        room.rematch.add(ws);
        const other = room.players.find(p => p !== ws);
        send(other, { t: 'rematch_ask' });
        if (room.rematch.size === 2) {
          room.rematch.clear();
          const seed = Math.floor(Math.random() * 1e9);
          // swap sides so both get to start
          room.players.reverse();
          room.players.forEach((p, i) => send(p, { t: 'match', room: room.id, side: i, opp: room.players[1 - i].name, game: room.game, seed, again: true }));
        }
        break;
      }
      case 'leave':
        leaveRoom(ws);
        break;
      case 'stats':
        send(ws, stats());
        break;
    }
  });
  ws.on('close', () => {
    leaveQueue(ws);
    leaveRoom(ws);
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    ws.budget = 120;
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 1000 * 15);
setInterval(() => { for (const ws of wss.clients) ws.budget = 120; }, 1000);
setInterval(() => { const s = stats(); for (const ws of wss.clients) if (!ws.room) send(ws, s); }, 5000);

server.listen(PORT, () => console.log(`Arena Juara server on :${PORT}`));
