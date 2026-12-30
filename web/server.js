// Signaling only: the video goes directly between browsers (WebRTC) and never passes through this server.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const MAX_PEOPLE = 16;
const page = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
  res.end(page);
});

const rooms = new Map(); // room -> Map<id, ws>
let nextId = 1;
const send = (ws, msg) => ws && ws.readyState === 1 && ws.send(JSON.stringify(msg));

const web = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 });
web.on('connection', (ws) => {
  let room;
  const id = String(nextId++);
  ws.on('message', (raw) => {
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (m.type === 'join' && !room) {
      if (typeof m.room !== 'string' || !/^[a-z0-9]{8,32}$/.test(m.room)) return;
      const people = rooms.get(m.room) || new Map();
      if (people.size >= MAX_PEOPLE) return send(ws, { type: 'error', text: 'ห้องเต็ม' });
      send(ws, { type: 'joined', peers: [...people.keys()] });
      for (const other of people.values()) send(other, { type: 'peer', id });
      people.set(id, ws);
      room = m.room;
      rooms.set(room, people);
      return;
    }

    const people = rooms.get(room);
    if (people && m.type === 'signal') send(people.get(m.to), { type: 'signal', from: id, data: m.data });
  });

  ws.on('close', () => {
    const people = rooms.get(room);
    if (!people) return;
    people.delete(id);
    for (const other of people.values()) send(other, { type: 'left', id });
    if (!people.size) rooms.delete(room);
  });
});


// โปรแกรม LiteTalk: คนแชร์ (pub) ส่งภาพมา 1 แพ็กเก็ตต่อ 1 ข้อความ แล้วกระจายให้คนดู (sub)
const apps = new Map(); // room -> { pub, subs: Map<ws, needKey> }
const app = new WebSocketServer({ noServer: true, maxPayload: 8 * 1024 * 1024 });
const count = (r) => r.pub && r.pub.readyState === 1 && r.pub.send(Buffer.from([Math.min(r.subs.size, 100)]));
setInterval(() => apps.forEach(count), 10000);

function relay(ws, room, role) {
  const r = apps.get(room) || { pub: null, subs: new Map() };
  apps.set(room, r);
  ws.on('error', () => {});
  if (role === 'pub') {
    if (r.pub) r.pub.terminate();
    r.pub = ws;
    ws.on('message', (data) => {
      const key = data.length > 4 && (data[4] & 1) === 1;
      for (const [sub, needKey] of r.subs) {
        if (sub.bufferedAmount > 3e6) { r.subs.set(sub, true); continue; } // คนดูเน็ตช้า: ข้ามจนถึงภาพเต็ม
        if (needKey && !key) continue;
        r.subs.set(sub, false);
        sub.send(data);
      }
    });
  } else {
    if (r.subs.size >= 8) return ws.close();
    r.subs.set(ws, true);
  }
  count(r);
  ws.on('close', () => {
    if (r.pub === ws) { r.pub = null; for (const sub of r.subs.keys()) sub.close(); }
    else r.subs.delete(ws);
    count(r);
    if (!r.pub && !r.subs.size && apps.get(room) === r) apps.delete(room);
  });
}

// สมุดเลขห้องของโปรแกรม LiteTalk: จับคู่อย่างเดียว เสียง/แชท/จอไม่ผ่านที่นี่
const books = new Map(); // เลขห้อง -> { ws, key, waiting: Map<id, ws> }
const book = new WebSocketServer({ noServer: true, maxPayload: 1024 });
const tries = new Map(); // IP -> จำนวนครั้งที่ค้นในนาทีนี้ (กันไล่เดาเลขห้อง)
setInterval(() => tries.clear(), 60000);
setInterval(() => book.clients.forEach((ws) => { if (Date.now() - ws.seen > 90000) ws.terminate(); }), 30000);

function bookRoom(ws, code, role, key, ip) {
  ws.seen = Date.now();
  ws.on('error', () => {});
  if (role === 'host') {
    const old = books.get(code);
    if (old && old.key !== key) return ws.close(); // เลขนี้มีเจ้าของอยู่
    if (old) old.ws.terminate();
    const entry = { ws, key, waiting: new Map() };
    books.set(code, entry);
    ws.on('message', (data) => {
      ws.seen = Date.now();
      const text = String(data);
      if (text === 'p') return ws.send('p');
      const [type, id, list] = text.split('|');
      const guest = type === 'A' && entry.waiting.get(id);
      if (guest) { entry.waiting.delete(id); guest.send('A|' + list); guest.close(); }
    });
    ws.on('close', () => { if (books.get(code) === entry) books.delete(code); });
    return;
  }
  const count = (tries.get(ip) || 0) + 1;
  tries.set(ip, count);
  if (count > 20) return ws.close();
  const id = String(nextId++);
  let entry;
  ws.on('message', (data) => {
    ws.seen = Date.now();
    const text = String(data);
    if (entry || !/^[0-9]+;[0-9.:,]+$/.test(text)) return;
    entry = books.get(code);
    if (!entry || entry.waiting.size >= 20) { ws.send('N'); return ws.close(); }
    entry.waiting.set(id, ws);
    entry.ws.send('J|' + id + '|' + text);
    setTimeout(() => ws.close(), 15000);
  });
  ws.on('close', () => { if (entry) entry.waiting.delete(id); });
}

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/room') {
    const code = url.searchParams.get('c') || '';
    const role = url.searchParams.get('role');
    if (!/^[0-9]{3,15}$/.test(code) || (role !== 'host' && role !== 'guest')) return socket.destroy();
    const ip = String(req.headers['x-forwarded-for'] || socket.remoteAddress).split(',')[0].trim();
    return book.handleUpgrade(req, socket, head, (ws) => bookRoom(ws, code, role, url.searchParams.get('k') || '', ip));
  }
  if (url.pathname !== '/app') return web.handleUpgrade(req, socket, head, (ws) => web.emit('connection', ws, req));
  const room = url.searchParams.get('r') || '';
  const role = url.searchParams.get('role');
  if (!/^[0-9x]{3,40}$/.test(room) || (role !== 'pub' && role !== 'sub')) return socket.destroy();
  app.handleUpgrade(req, socket, head, (ws) => relay(ws, room, role));
});

server.listen(process.env.PORT || 3000, () => console.log('ready'));
