const http = require('http');
const fs   = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT     = process.env.PORT || 8080;
const MAX_ROOM = 2000;
const MIN_FREQ = 1;
const MAX_FREQ = 20000;
const PUBLIC   = path.join(__dirname, 'public');

const MIME = {
  '.html':'text/html; charset=utf-8', '.js':'text/javascript',
  '.css':'text/css', '.json':'application/json',
  '.png':'image/png', '.svg':'image/svg+xml', '.ico':'image/x-icon'
};

const server = http.createServer((req, res) => {
  let p = decodeURIComponent(req.url.split('?')[0].split('#')[0]);
  if (p === '/health') { res.writeHead(200); return res.end('ok'); }
  if (p === '/' || /^\/f=?\/?\d{1,5}$/.test(p)) p = '/index.html';

  const full = path.join(PUBLIC, p);
  if (!full.startsWith(PUBLIC)) { res.writeHead(403); return res.end('Forbidden'); }

  fs.readFile(full, (err, data) => {
    if (err) { res.writeHead(404); return res.end('Not found'); }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(full)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss   = new WebSocketServer({ server });
const rooms = new Map();

const count = f => rooms.get(f)?.size || 0;

function broadcast(freq, msg, except) {
  const room = rooms.get(freq);
  if (!room) return;
  const data = JSON.stringify(msg);
  for (const c of room) {
    if (c !== except && c.readyState === 1) { try { c.send(data); } catch(e) {} }
  }
}

const presence = freq => broadcast(freq, { t:'presence', count: count(freq) });

wss.on('connection', ws => {
  ws._freq = null;
  ws._name = null;
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', raw => {
    let d; try { d = JSON.parse(raw); } catch(e) { return; }

    if (d.t === 'join') {
      if (ws._freq !== null) {
        rooms.get(ws._freq)?.delete(ws);
        presence(ws._freq);
      }
      const freq = Math.max(MIN_FREQ, Math.min(MAX_FREQ, Math.round(+d.f || 0)));
      if (!freq) return ws.send(JSON.stringify({ t:'error', msg:'Invalid frequency' }));
      if (count(freq) >= MAX_ROOM) {
        return ws.send(JSON.stringify({ t:'error', msg:'Room full (2000 members)' }));
      }
      ws._freq = freq;
      ws._name = String(d.n || 'anon').slice(0, 16);
      if (!rooms.has(freq)) rooms.set(freq, new Set());
      rooms.get(freq).add(ws);

      ws.send(JSON.stringify({ t:'joined', count: count(freq) }));
      presence(freq);
    }

    else if (d.t === 'msg') {
      if (ws._freq === null) return;
      const text = String(d.text || '').slice(0, 500);
      const code = String(d.m    || '').slice(0, 4000);
      broadcast(ws._freq, { t:'msg', n: ws._name, text, m: code });
    }
  });

  ws.on('close', () => {
    if (ws._freq !== null) {
      rooms.get(ws._freq)?.delete(ws);
      presence(ws._freq);
    }
  });
});

setInterval(() => {
  wss.clients.forEach(ws => {
    if (ws.isAlive === false) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

server.listen(PORT, '0.0.0.0', () => console.log('TONAL on 0.0.0.0:' + PORT));