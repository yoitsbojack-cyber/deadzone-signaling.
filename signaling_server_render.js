const http = require('http');
const WebSocket = require('ws');

const PORT = parseInt(process.env.PORT || '8915', 10);
const rooms = new Map();

function makeCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 6; i++) code += chars[Math.floor(Math.random() * chars.length)];
  return code;
}

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function findRoomBySocket(ws) {
  for (const [code, room] of rooms.entries()) {
    if (room.host === ws || room.guest === ws) return [code, room];
  }
  return [null, null];
}

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('DEADZONE signaling server running');
});

const wss = new WebSocket.Server({ server });

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg = null;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      send(ws, { type: 'error', message: 'Bad JSON.' });
      return;
    }

    if (msg.type === 'host') {
      let code = makeCode();
      while (rooms.has(code)) code = makeCode();
      rooms.set(code, { host: ws, guest: null });
      send(ws, { type: 'room_created', code });
      return;
    }

    if (msg.type === 'join') {
      const code = String(msg.code || '').toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: 'Room not found.' });
        return;
      }
      if (room.guest) {
        send(ws, { type: 'error', message: 'Room already full.' });
        return;
      }
      room.guest = ws;
      send(ws, { type: 'joined', code });
      send(room.host, { type: 'guest_joined', code });
      return;
    }

    if (msg.type === 'session' || msg.type === 'candidate') {
      const code = String(msg.code || '').toUpperCase();
      const room = rooms.get(code);
      if (!room) {
        send(ws, { type: 'error', message: 'Room not found.' });
        return;
      }
      const target = room.host === ws ? room.guest : room.host;
      if (!target) {
        send(ws, { type: 'error', message: 'Other peer is not connected yet.' });
        return;
      }
      send(target, msg);
      return;
    }
  });

  ws.on('close', () => {
    const [code, room] = findRoomBySocket(ws);
    if (!room) return;
    const other = room.host === ws ? room.guest : room.host;
    send(other, { type: 'peer_left', code });
    rooms.delete(code);
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`Signaling server listening on port ${PORT}`);
});
