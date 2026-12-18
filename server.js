// Two Strangers in CCR: zero-dependency server.  Run:  node server.js
// Chats live only in memory. A reported chat's last messages go to reports.jsonl.
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto');
const PORT = process.env.PORT || 3000;
const clients = new Map();            // id -> {res, partner, log, last}
let waiting = [];

const emit = (c, ev, d = {}) => c && c.res.write(`event: ${ev}\ndata: ${JSON.stringify(d)}\n\n`);

function unpair(id, notify) {
  const c = clients.get(id);
  if (!c || !c.partner) return;
  const p = clients.get(c.partner);
  c.partner = null; c.log = null;
  if (p) { p.partner = null; p.log = null; if (notify) emit(p, 'left'); }
}

function join(id) {
  const c = clients.get(id);
  if (!c) return;
  unpair(id, true);
  waiting = waiting.filter(w => w !== id && clients.has(w));
  const oid = waiting.shift();
  if (oid) {
    const o = clients.get(oid), log = [];
    c.partner = oid; o.partner = id; c.log = o.log = log;
    emit(c, 'matched'); emit(o, 'matched');
  } else {
    waiting.push(id); emit(c, 'waiting');
  }
}

function report(id) {
  const c = clients.get(id);
  if (!c || !c.partner || !c.log) return;
  fs.appendFileSync(path.join(__dirname, 'reports.jsonl'),
    JSON.stringify({ time: new Date().toISOString(), reporter: id.slice(0, 6), messages: c.log }) + '\n');
}

const server = http.createServer((req, res) => {
  if (req.method === 'GET' && req.url === '/events') {
    const id = crypto.randomUUID();
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache, no-transform',
      connection: 'keep-alive', 'x-accel-buffering': 'no' });
    const c = { res, partner: null, log: null, last: 0 };
    clients.set(id, c);
    emit(c, 'id', { id }); emit(c, 'online', { n: clients.size });
    req.on('close', () => {
      unpair(id, true);
      waiting = waiting.filter(w => w !== id);
      clients.delete(id);
    });
    return;
  }

  if (req.method === 'POST') {
    let body = '';
    req.on('data', d => { body += d; if (body.length > 4000) req.destroy(); });
    req.on('end', () => {
      let j = {}; try { j = JSON.parse(body); } catch {}
      const id = j.id, c = clients.get(id);
      let ok = false;
      if (c) {
        if (req.url === '/join') { join(id); ok = true; }
        else if (req.url === '/leave') { unpair(id, true); waiting = waiting.filter(w => w !== id); ok = true; }
        else if (req.url === '/report') { report(id); unpair(id, true); ok = true; }
        else if (req.url === '/msg') {
          const t = String(j.text || '').trim().slice(0, 500), now = Date.now();
          if (t && c.partner && now - c.last > 400) {
            c.last = now;
            if (c.log) { c.log.push({ from: id.slice(0, 6), text: t, t: now }); if (c.log.length > 40) c.log.shift(); }
            emit(clients.get(c.partner), 'msg', { text: t });
            ok = true;
          }
        }
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok }));
    });
    return;
  }

  if (req.url === '/' || req.url.startsWith('/?')) {
    res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
    return res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
  }
  res.writeHead(404); res.end('Not found');
});

setInterval(() => {
  for (const c of clients.values()) { c.res.write(':\n\n'); emit(c, 'online', { n: clients.size }); }
}, 15000);

server.listen(PORT, () => console.log('Two Strangers in CCR running on http://localhost:' + PORT));
