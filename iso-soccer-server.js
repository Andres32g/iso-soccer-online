// ISO Soccer game server: serves the game and passes messages between the two players in a room.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const WebSocket = require('ws');

const PORT = process.env.PORT || 3000;
const GRACE_MS = Number(process.env.GRACE_MS) || 180000; // how long a dropped player's place is held
const MAX_ROOMS = 500;
const MAX_MESSAGE = 32 * 1024;
const MAX_PER_SECOND = 250;

const gamePath = path.join(__dirname, 'iso-soccer-multiplayer.html');
const server = http.createServer((req, res) => {
  const url = String(req.url).split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (url === '/' || url === '/index.html') {
    return fs.readFile(gamePath, (err, data) => {
      if (err) { res.writeHead(500, { 'Content-Type': 'text/plain' }); return res.end('Game file missing.'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' }); res.end('Not found');
});

const wss = new WebSocket.Server({ server, maxPayload: MAX_MESSAGE });
const rooms = new Map(); // code -> { host: seat, guest: seat | null }
const other = role => (role === 'host' ? 'guest' : 'host');

function send(ws, obj) { if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function roomCode() {
  const letters = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O or 1/I mix-ups
  let code;
  do { code = Array.from({ length: 4 }, () => letters[crypto.randomInt(letters.length)]).join(''); } while (rooms.has(code));
  return code;
}
function sit(ws, code, role) {
  const seat = { ws, key: crypto.randomBytes(12).toString('hex'), timer: null };
  rooms.get(code)[role] = seat;
  ws.room = code; ws.role = role;
  return seat;
}
// A player is gone for good: the host leaving closes the room, the guest leaving frees the place.
function free(code, role) {
  const room = rooms.get(code);
  if (!room || !room[role]) return;
  for (const r of role === 'host' ? ['host', 'guest'] : ['guest']) {
    const seat = room[r];
    if (!seat) continue;
    clearTimeout(seat.timer);
    if (seat.ws) { seat.ws.room = ''; seat.ws.role = ''; }
  }
  if (role === 'host') {
    if (room.guest) send(room.guest.ws, { type: 'closed', message: 'Your friend left the game.' });
    rooms.delete(code);
  } else {
    room.guest = null;
    if (room.host) send(room.host.ws, { type: 'peer', gone: true });
  }
}
function leave(ws) { if (ws.room) free(ws.room, ws.role); }

function handle(ws, d) {
  if (d.type === 'ping') return send(ws, { type: 'pong' });
  if (d.type === 'leave') return leave(ws);

  if (d.type === 'create') {
    leave(ws);
    if (rooms.size >= MAX_ROOMS) return send(ws, { type: 'error', message: 'The server is full. Try again later.' });
    const code = roomCode();
    rooms.set(code, { host: null, guest: null });
    const seat = sit(ws, code, 'host');
    return send(ws, { type: 'created', room: code, key: seat.key });
  }
  if (d.type === 'join') {
    const code = String(d.room || '').trim().toUpperCase().slice(0, 8);
    if (ws.room === code) return;
    const room = rooms.get(code);
    if (!room) return send(ws, { type: 'error', message: 'Room not found. Check the code.' });
    if (room.guest && room.guest.ws) return send(ws, { type: 'error', message: 'Room is full.' });
    leave(ws);
    if (room.guest) clearTimeout(room.guest.timer);
    const seat = sit(ws, code, 'guest');
    send(ws, { type: 'joined', room: code, key: seat.key });
    send(room.host.ws, { type: 'peer', on: true, fresh: true });
    return send(ws, { type: 'peer', on: !!room.host.ws });
  }
  if (d.type === 'rejoin') {
    const code = String(d.room || '').toUpperCase().slice(0, 8);
    const room = rooms.get(code);
    const role = room && ['host', 'guest'].find(r => room[r] && room[r].key === d.key);
    if (!role) return send(ws, { type: 'error', message: 'That game has ended.' });
    const seat = room[role];
    clearTimeout(seat.timer);
    if (seat.ws && seat.ws !== ws) { seat.ws.room = ''; seat.ws.terminate(); }
    seat.ws = ws; ws.room = code; ws.role = role;
    const peer = room[other(role)];
    send(ws, { type: 'rejoined', peer: !!(peer && peer.ws) });
    if (peer) send(peer.ws, { type: 'peer', on: true, fresh: false });
    return;
  }
  if (d.type === 'relay') {
    const room = rooms.get(ws.room);
    const peer = room && room[other(ws.role)];
    if (!peer || !peer.ws) return;
    if (d.drop && peer.ws.bufferedAmount > 256 * 1024) return; // slow connection: skip an old frame
    send(peer.ws, { type: 'relay', data: d.data });
  }
}

wss.on('connection', ws => {
  ws.room = ''; ws.role = ''; ws.alive = true; ws.count = 0; ws.since = Date.now();
  ws.on('error', () => {}); // a broken or oversized message only closes that one connection
  ws.on('pong', () => { ws.alive = true; });
  ws.on('message', raw => {
    const now = Date.now();
    if (now - ws.since >= 1000) { ws.since = now; ws.count = 0; }
    if (++ws.count > MAX_PER_SECOND) return;
    try {
      const d = JSON.parse(raw);
      if (d && typeof d === 'object') handle(ws, d);
    } catch (_) { /* ignore anything that isn't a valid message */ }
  });
  ws.on('close', () => {
    const room = rooms.get(ws.room);
    const seat = room && room[ws.role];
    if (!seat || seat.ws !== ws) return;
    const code = ws.room, role = ws.role;
    seat.ws = null;
    const peer = room[other(role)];
    if (peer) send(peer.ws, { type: 'peer', on: false });
    seat.timer = setTimeout(() => free(code, role), GRACE_MS);
  });
});

// Keeps idle connections open and drops dead ones.
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; ws.ping();
  }
}, 20000);
wss.on('close', () => clearInterval(heartbeat));

server.listen(PORT, '0.0.0.0', () => console.log('ISO Soccer server listening on ' + PORT));
