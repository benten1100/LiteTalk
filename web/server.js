// The screen video is relayed through this server, so viewers never need a direct connection.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const MAX_PEOPLE = 16;
const MAX_BACKLOG = 1024 * 1024;
const page = fs.readFileSync(path.join(__dirname, 'public', 'index.html'));
const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
  res.end(page);
});

const rooms = new Map(); // room -> Map<id, ws>
let nextId = 1;
const send = (ws, msg) => ws && ws.readyState === 1 && ws.send(JSON.stringify(msg));

function needKey(ws) {
  const now = Date.now();
  if (now - ws.askedKey < 500) return;
  ws.askedKey = now;
  send(ws, { type: 'key' });
}

new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 }).on('connection', (ws) => {
  let room;
  const id = nextId++;
  ws.askedKey = 0;
  ws.synced = new Set(); // sharers whose stream this viewer can decode right now
  ws.on('error', () => {});
  ws.on('message', (raw, isBinary) => {
    const people = rooms.get(room);

    if (isBinary) { // one video frame: [1 byte: is keyframe][data]
      if (!people || raw.length < 2) return;
      const key = raw[0] === 1;
      const head = Buffer.alloc(4);
      head.writeUInt32BE(id);
      const packet = Buffer.concat([head, raw]);
      for (const other of people.values()) {
        if (other === ws || other.readyState !== 1) continue;
        if (other.bufferedAmount > MAX_BACKLOG) { other.synced.delete(id); continue; }
        if (key) other.synced.add(id);
        if (other.synced.has(id)) other.send(packet);
        else needKey(ws);
      }
      return;
    }

    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (m.type === 'join' && !room) {
      if (typeof m.room !== 'string' || !/^[a-z0-9]{8,32}$/.test(m.room)) return;
      const members = rooms.get(m.room) || new Map();
      if (members.size >= MAX_PEOPLE) return send(ws, { type: 'error', text: 'ห้องเต็ม' });
      members.set(id, ws);
      room = m.room;
      rooms.set(room, members);
      for (const other of members.values()) send(other, { type: 'count', n: members.size });
      for (const other of members.values()) if (other !== ws) send(other, { type: 'key' });
      return;
    }

    if (people && m.type === 'stop') {
      for (const other of people.values()) {
        other.synced.delete(id);
        if (other !== ws) send(other, { type: 'stop', from: id });
      }
    }
  });

  ws.on('close', () => {
    const people = rooms.get(room);
    if (!people) return;
    people.delete(id);
    for (const other of people.values()) {
      send(other, { type: 'stop', from: id });
      send(other, { type: 'count', n: people.size });
    }
    if (!people.size) rooms.delete(room);
  });
});

server.listen(process.env.PORT || 3000, () => console.log('ready'));
