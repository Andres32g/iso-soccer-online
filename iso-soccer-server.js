const http = require('http');
const fs = require('fs');
const path = require('path');
const WebSocket = require('ws');
const gamePath = path.join(__dirname, 'iso-soccer-multiplayer.html');
const server = http.createServer((req, res) => {
  if (req.url === '/health') { res.writeHead(200, {'Content-Type':'text/plain'}); return res.end('ok'); }
  if (req.url === '/' || req.url === '/index.html') {
    fs.readFile(gamePath, (err, data) => {
      if (err) { res.writeHead(500); return res.end('Game file missing.'); }
      res.writeHead(200, {'Content-Type':'text/html; charset=utf-8'}); res.end(data);
    });
    return;
  }
  res.writeHead(404, {'Content-Type':'text/plain'}); res.end('Not found');
});
const wss = new WebSocket.Server({ server });
const rooms = new Map();
function send(ws, obj) { if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(obj)); }
function roomCode() { let c; do { c = Math.random().toString(36).slice(2,6).toUpperCase(); } while (rooms.has(c)); return c; }
wss.on('connection', ws => {
  ws.room = ''; ws.role = '';
  ws.on('message', raw => {
    let d; try { d = JSON.parse(raw); } catch { return; }
    if (d.type === 'create') { const code = roomCode(); rooms.set(code, {host:ws, guest:null}); ws.room=code; ws.role='host'; send(ws,{type:'created',room:code}); return; }
    if (d.type === 'join') { const code=String(d.room||'').toUpperCase(), r=rooms.get(code); if(!r){send(ws,{type:'error',message:'Room not found.'});return;} if(r.guest){send(ws,{type:'error',message:'Room is full.'});return;} r.guest=ws; ws.room=code; ws.role='guest'; send(ws,{type:'joined',room:code}); send(r.host,{type:'ready'}); return; }
    const r=rooms.get(ws.room); if(!r)return;
    if(d.type==='start'&&ws.role==='host') send(r.guest,{type:'start'});
    if(d.type==='input'&&ws.role==='guest') send(r.host,{type:'input',input:d.input});
    if(d.type==='snapshot'&&ws.role==='host') send(r.guest,{type:'snapshot',data:d.data});
  });
  ws.on('close',()=>{const r=rooms.get(ws.room);if(!r)return;if(r.host===ws){if(r.guest)send(r.guest,{type:'error',message:'Host disconnected.'});rooms.delete(ws.room);}else if(r.guest===ws){r.guest=null;send(r.host,{type:'error',message:'Opponent disconnected.'});}});
});
const port = process.env.PORT || 3000;
server.listen(port, '0.0.0.0', () => console.log('ISO Soccer server listening on '+port));
