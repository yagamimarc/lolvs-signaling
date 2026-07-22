const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8765;

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain' });
  res.end('Signaling server OK');
});

const wss = new WebSocketServer({ server });

// roomId -> { host: ws, clients: Map<playerId, ws> }
const rooms = new Map();
// ws -> { roomId, playerId, isHost }
const info = new Map();

function genId() { return Math.random().toString(36).slice(2, 8); }
function genRoomId() { return Math.random().toString(36).slice(2, 6).toUpperCase(); }

function send(ws, obj) {
  if (ws.readyState === 1) ws.send(JSON.stringify(obj));
}

function broadcastRoom(room, obj, except) {
  const all = [room.host, ...room.clients.values()];
  for (const ws of all) {
    if (ws !== except) send(ws, obj);
  }
}

function cleanup(ws) {
  const i = info.get(ws);
  if (!i) return;
  const room = rooms.get(i.roomId);
  if (room) {
    if (i.isHost) {
      broadcastRoom(room, { type: 'room-closed' }, null);
      for (const c of room.clients.values()) { info.delete(c); c.close(); }
      rooms.delete(i.roomId);
      console.log(`Room ${i.roomId} closed`);
    } else {
      room.clients.delete(i.playerId);
      send(room.host, { type: 'peer-left', playerId: i.playerId });
    }
  }
  info.delete(ws);
}

wss.on('connection', (ws) => {
  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    switch (msg.type) {
      case 'create-room': {
        const roomId = genRoomId();
        const playerId = genId();
        rooms.set(roomId, { host: ws, clients: new Map() });
        info.set(ws, { roomId, playerId, isHost: true });
        send(ws, { type: 'room-created', roomId, playerId, playerIndex: 0 });
        console.log(`Room ${roomId} created by ${playerId}`);
        break;
      }
      case 'join-room': {
        const room = rooms.get(msg.roomId);
        if (!room) { send(ws, { type: 'error', message: '房间不存在' }); return; }
        const playerId = genId();
        room.clients.set(playerId, ws);
        info.set(ws, { roomId: msg.roomId, playerId, isHost: false });
        const clientIdx = room.clients.size;
        send(ws, { type: 'room-joined', roomId: msg.roomId, playerId, playerIndex: clientIdx });
        send(room.host, { type: 'peer-joined', playerId, playerIndex: clientIdx });
        console.log(`Room ${msg.roomId}: ${playerId} joined`);
        break;
      }
      case 'game-msg': {
        const i = info.get(ws);
        if (!i) return;
        const room = rooms.get(i.roomId);
        if (!room) return;
        if (i.isHost) {
          for (const [pid, cws] of room.clients) {
            send(cws, { type: 'game-msg', from: i.playerId, data: msg.data });
          }
        } else {
          send(room.host, { type: 'game-msg', from: i.playerId, data: msg.data });
        }
        break;
      }
    }
  });

  ws.on('close', () => cleanup(ws));
  ws.on('error', () => cleanup(ws));
});

server.listen(PORT, () => {
  console.log(`Signaling/Relay server running on port ${PORT}`);
});
