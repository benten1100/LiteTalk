// Video is relayed through this server, so it works on any network (and counts as Render outbound bandwidth).
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const page = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8' });
  res.end(page);
});

const rooms = new Map(); // room -> Set<ws>
let nextId = 1;
const send = (ws, msg) => ws.readyState === 1 && ws.send(JSON.stringify(msg));

function update(people) {
  const list = [...people].map((p) => ({ id: p.id, name: p.name, live: p.live, viewers: p.watchers.size }));
  for (const p of people) send(p, { type: 'people', you: p.id, list });
}
function askKey(ws) {
  if (Date.now() - ws.asked < 700) return;
  ws.asked = Date.now();
  send(ws, { type: 'key' });
}

new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 }).on('connection', (ws) => {
  Object.assign(ws, { id: nextId++, live: false, watchers: new Map(), asked: 0 }); // watcher -> needs keyframe
  let people;
  ws.on('message', (raw, binary) => {
    if (binary) {
      if (!ws.live || raw.length < 2) return;
      const head = Buffer.alloc(4);
      head.writeUInt32BE(ws.id);
      const out = Buffer.concat([head, raw]);
      const key = raw[0] === 1;
      for (const [viewer, waiting] of ws.watchers) {
        if (waiting && !key) { askKey(ws); continue; }
        // slow viewer: skip frames instead of building up delay
        if (viewer.bufferedAmount > 1.5e6) { ws.watchers.set(viewer, true); continue; }
        viewer.send(out);
        ws.watchers.set(viewer, false);
      }
      return;
    }
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m) return;
    if (m.type === 'join' && !people) {
      if (typeof m.room !== 'string' || !/^[a-z0-9]{8,32}$/.test(m.room)) return;
      const found = rooms.get(m.room) || new Set();
      if (found.size >= 30) return send(ws, { type: 'error', text: 'ห้องเต็ม' });
      people = found;
      rooms.set((ws.room = m.room), people);
      ws.name = String(m.name || 'เพื่อน').slice(0, 24);
      people.add(ws);
    } else if (!people) return;
    else if (m.type === 'live') {
      ws.live = !!m.on;
      if (!ws.live) ws.watchers.clear();
    } else if (m.type === 'watch') {
      const target = [...people].find((p) => p.id === m.id && p !== ws);
      if (!target) return;
      if (m.on && target.live) { target.watchers.set(ws, true); askKey(target); }
      else target.watchers.delete(ws);
    } else return;
    update(people);
  });
  ws.on('close', () => {
    if (!people) return;
    people.delete(ws);
    for (const p of people) p.watchers.delete(ws);
    if (people.size) update(people);
    else rooms.delete(ws.room);
  });
});

server.listen(process.env.PORT || 3000, () => console.log('ready'));
