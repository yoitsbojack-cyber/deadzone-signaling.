const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 8787);
const RECONNECT_GRACE_MS = Number(process.env.RECONNECT_GRACE_MS || 1000 * 60 * 15);
const MAX_CLIENTS = Number(process.env.MAX_CLIENTS || 5);
const PRIVATE_SESSION_ID = process.env.PRIVATE_SESSION_ID || "FRIENDS_PRIVATE_TABLE";
const SERVER_VERSION = "private_friends_private_session_v132";

let privateRoom = null;

function isOpenSocket(socket) {
  return Boolean(socket && socket.readyState === WebSocket.OPEN);
}

function cleanName(value, fallback) {
  const name = String(value || "").trim().slice(0, 18);
  return name || fallback;
}

function normalizePrivateSession(value) {
  const session = String(value || "").trim();
  return session || PRIVATE_SESSION_ID;
}

function send(ws, payload) {
  if (!isOpenSocket(ws)) return;
  ws.send(JSON.stringify(payload));
}

function openPeers(room) {
  if (!room) return [];
  return Array.from(room.clients.values()).filter((client) => client && isOpenSocket(client));
}

function clientList(room) {
  return openPeers(room).map((client) => ({
    client_id: client.clientId,
    name: client.playerName || `Player ${client.clientId}`,
    role: client.role || "guest",
  }));
}

function roomSummary() {
  const room = privateRoom;
  if (!room) return { active: false, session: PRIVATE_SESSION_ID, host_open: false, clients: [], open_seat: 0 };
  return {
    active: true,
    session: PRIVATE_SESSION_ID,
    host_open: Boolean(room.host && isOpenSocket(room.host)),
    host_grace_seconds: Math.max(0, Math.ceil((Number(room.hostReconnectUntil || 0) - Date.now()) / 1000)),
    clients: clientList(room),
    open_seat: nextClientId(room),
    age_seconds: Math.max(0, Math.floor((Date.now() - room.createdAt) / 1000)),
  };
}

function broadcast(room, sender, payload) {
  for (const client of openPeers(room)) {
    if (client === sender) continue;
    send(client, payload);
  }
}

function ensureReconnectState(room) {
  if (!room.reconnectTimers) room.reconnectTimers = new Map();
  if (!room.reconnectSlots) room.reconnectSlots = new Map();
}

function clearReconnectTimer(room, clientId) {
  ensureReconnectState(room);
  const timer = room.reconnectTimers.get(clientId);
  if (timer) clearTimeout(timer);
  room.reconnectTimers.delete(clientId);
  room.reconnectSlots.delete(clientId);
  if (clientId === 1) room.hostReconnectUntil = 0;
}

function scheduleReconnectCleanup(room, ws) {
  ensureReconnectState(room);
  const clientId = Number(ws.clientId || 0);
  if (clientId <= 0) return;

  clearReconnectTimer(room, clientId);
  const expiresAt = Date.now() + RECONNECT_GRACE_MS;
  room.reconnectSlots.set(clientId, {
    client_id: clientId,
    name: ws.playerName || `Player ${clientId}`,
    role: ws.role || (clientId === 1 ? "host" : "guest"),
    expiresAt,
  });
  if (clientId === 1) room.hostReconnectUntil = expiresAt;

  const timer = setTimeout(() => {
    if (privateRoom !== room) return;
    const current = room.clients.get(clientId);
    if (isOpenSocket(current)) return;

    room.clients.delete(clientId);
    if (clientId === 1) {
      broadcast(room, null, { type: "peer_left", private_session: PRIVATE_SESSION_ID, client_id: 1, clients: clientList(room) });
      privateRoom = null;
      return;
    }

    room.reconnectSlots.delete(clientId);
    room.reconnectTimers.delete(clientId);
    broadcast(room, null, { type: "player_left", private_session: PRIVATE_SESSION_ID, client_id: clientId, clients: clientList(room) });
  }, RECONNECT_GRACE_MS);

  if (timer.unref) timer.unref();
  room.reconnectTimers.set(clientId, timer);
}

function nextClientId(room) {
  ensureReconnectState(room);
  const now = Date.now();
  for (let id = 2; id <= MAX_CLIENTS; id += 1) {
    const existing = room.clients.get(id);
    const reserved = room.reconnectSlots.get(id);
    const reservedActive = reserved && Number(reserved.expiresAt || 0) > now;
    if (!existing) return id;
    if (!isOpenSocket(existing) && !reservedActive) return id;
  }
  return 0;
}

function reconnectClientId(room, requestedId, playerName, allowReplaceOpen = false) {
  const cleanPlayerName = cleanName(playerName, "");
  if (requestedId >= 2 && requestedId <= MAX_CLIENTS) {
    const existing = room.clients.get(requestedId);
    if (existing && (allowReplaceOpen || !isOpenSocket(existing))) return requestedId;
  }
  for (let id = 2; id <= MAX_CLIENTS; id += 1) {
    const existing = room.clients.get(id);
    if (!existing || isOpenSocket(existing)) continue;
    if (cleanName(existing.playerName, "") === cleanPlayerName) return id;
  }
  return 0;
}

function makeRoom(hostSocket) {
  return {
    session: PRIVATE_SESSION_ID,
    host: hostSocket,
    clients: new Map([[1, hostSocket]]),
    createdAt: Date.now(),
    reconnectTimers: new Map(),
    reconnectSlots: new Map(),
    hostReconnectUntil: 0,
  };
}

function cleanupRoom() {
  if (!privateRoom) return;
  const hostOpen = privateRoom.host && isOpenSocket(privateRoom.host);
  const hostInGrace = Number(privateRoom.hostReconnectUntil || 0) > Date.now();
  if (!hostOpen && !hostInGrace) {
    broadcast(privateRoom, null, { type: "peer_left", private_session: PRIVATE_SESSION_ID, client_id: 1 });
    privateRoom = null;
  }
}
setInterval(cleanupRoom, 30_000).unref();

const server = http.createServer((req, res) => {
  const parsedUrl = new URL(req.url, `http://${req.headers.host || "localhost"}`);
  if (parsedUrl.pathname === "/" || parsedUrl.pathname === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, mode: SERVER_VERSION, private_session: PRIVATE_SESSION_ID, has_room: Boolean(privateRoom), max_clients: MAX_CLIENTS, reconnect_grace_ms: RECONNECT_GRACE_MS }));
    return;
  }
  if (parsedUrl.pathname === "/debug/rooms" || parsedUrl.pathname === "/friends-holdem/debug") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({
      ok: true,
      mode: SERVER_VERSION,
      private_session: PRIVATE_SESSION_ID,
      reconnect_grace_ms: RECONNECT_GRACE_MS,
      max_clients: MAX_CLIENTS,
      room: roomSummary(),
    }, null, 2));
    return;
  }
  res.writeHead(404);
  res.end("not found");
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  ws.role = "";
  ws.clientId = 0;
  ws.playerName = "";
  ws.privateSession = "";

  ws.on("message", (raw) => {
    let data;
    try {
      data = JSON.parse(raw.toString());
    } catch (_err) {
      send(ws, { type: "error", message: "Bad JSON" });
      return;
    }

    const type = String(data.type || "");

    if (type === "host_private") {
      ws.privateSession = PRIVATE_SESSION_ID;
      ws.role = "host";
      ws.clientId = 1;
      ws.playerName = cleanName(data.name, "Host");
      ws.privateSession = normalizePrivateSession(data.private_session);

      const existing = privateRoom;
      if (existing && existing.host === ws && ws.clientId === 1) {
        send(ws, { type: "private_hosted", private_session: PRIVATE_SESSION_ID, server_version: SERVER_VERSION, client_id: 1, max_clients: MAX_CLIENTS, clients: clientList(existing), duplicate_hello: true });
        return;
      }
      const wantsReconnect = Boolean(data.reconnect || Number(data.reconnect_client_id || 0) === 1);
      const allowReplaceHost = Boolean(data.allow_replace_host);
      if (existing && isOpenSocket(existing.host) && existing.host !== ws && !wantsReconnect && !allowReplaceHost) {
        send(ws, { type: "error", message: "A friends game is already being hosted." });
        return;
      }

      if (existing) {
        ensureReconnectState(existing);
        if (isOpenSocket(existing.host) && existing.host !== ws) {
          try { existing.host.close(4000, "host replaced by Host Friends Game"); } catch (_err) {}
        }
        existing.host = ws;
        existing.clients.set(1, ws);
        clearReconnectTimer(existing, 1);
        send(ws, { type: "private_hosted", private_session: PRIVATE_SESSION_ID, server_version: SERVER_VERSION, client_id: 1, max_clients: MAX_CLIENTS, clients: clientList(existing), reconnected: true });
        broadcast(existing, ws, { type: "host_reconnected", private_session: PRIVATE_SESSION_ID, client_id: 1, name: ws.playerName, clients: clientList(existing) });
        return;
      }

      const room = makeRoom(ws);
      privateRoom = room;
      send(ws, { type: "private_hosted", private_session: PRIVATE_SESSION_ID, server_version: SERVER_VERSION, client_id: 1, max_clients: MAX_CLIENTS, clients: clientList(room) });
      return;
    }

    if (type === "join_private") {
      const room = privateRoom;
      if (!room || !room.host || !isOpenSocket(room.host)) {
        send(ws, { type: "error", message: "No friends game is active. Have the host tap Host Friends Game.", debug: { server_version: SERVER_VERSION, private_session: PRIVATE_SESSION_ID, room: roomSummary() } });
        return;
      }
      ensureReconnectState(room);
      const playerName = cleanName(data.name, "Player");
      if (ws.clientId >= 2 && room.clients.get(ws.clientId) === ws) {
        send(ws, { type: "private_joined", private_session: PRIVATE_SESSION_ID, server_version: SERVER_VERSION, client_id: ws.clientId, host_client_id: 1, max_clients: MAX_CLIENTS, clients: clientList(room), duplicate_hello: true });
        return;
      }
      const requestedId = Number(data.reconnect_client_id || data.client_id || 0);
      const wantsReconnect = Boolean(data.reconnect || requestedId > 0);
      const restoredId = reconnectClientId(room, requestedId, playerName, wantsReconnect);
      const id = restoredId > 0 ? restoredId : nextClientId(room);
      if (id <= 0) {
        send(ws, { type: "error", message: "Friends game is full. Maximum 5 human players." });
        return;
      }
      const previousClient = room.clients.get(id);
      if (isOpenSocket(previousClient) && previousClient !== ws) {
        try { previousClient.close(4000, "player reconnected from another app instance"); } catch (_err) {}
      }
      ws.privateSession = PRIVATE_SESSION_ID;
      ws.role = "guest";
      ws.clientId = id;
      ws.playerName = playerName || `Player ${id}`;
      room.clients.set(id, ws);
      clearReconnectTimer(room, id);
      send(ws, { type: "private_joined", private_session: PRIVATE_SESSION_ID, server_version: SERVER_VERSION, client_id: id, host_client_id: 1, max_clients: MAX_CLIENTS, clients: clientList(room), reconnected: restoredId > 0 });
      broadcast(room, ws, { type: restoredId > 0 ? "player_reconnected" : "player_joined", private_session: PRIVATE_SESSION_ID, client_id: id, name: ws.playerName, clients: clientList(room) });
      return;
    }

    if (type === "game" || type === "session" || type === "candidate") {
      const room = privateRoom;
      if (!room) {
        send(ws, { type: "error", message: "No friends game is active for relay message." });
        return;
      }
      const targetId = Number(data.target_client_id || data.to_id || 0);
      data.private_session = PRIVATE_SESSION_ID;
      data.from_id = ws.clientId;
      data.from_name = ws.playerName || `Player ${ws.clientId}`;
      if (targetId > 0) {
        const target = room.clients.get(targetId);
        if (!target || !isOpenSocket(target)) {
          send(ws, { type: "error", message: `Target Player ${targetId} is not connected.` });
          return;
        }
        send(target, data);
      } else {
        broadcast(room, ws, data);
      }
      return;
    }

    if (type === "leave") {
      ws.close();
      return;
    }

    send(ws, { type: "error", message: `Unknown message type: ${type}` });
  });

  ws.on("close", () => {
    const room = privateRoom;
    if (!room) return;
    const leftId = Number(ws.clientId || 0);
    if (leftId <= 0) return;
    if (room.clients.get(leftId) !== ws) return;

    if (leftId === 1) {
      scheduleReconnectCleanup(room, ws);
      broadcast(room, ws, { type: "host_paused", private_session: PRIVATE_SESSION_ID, client_id: 1, clients: clientList(room) });
      return;
    }

    scheduleReconnectCleanup(room, ws);
    broadcast(room, ws, { type: "player_paused", private_session: PRIVATE_SESSION_ID, client_id: leftId, clients: clientList(room) });
  });
});

server.listen(PORT, () => {
  console.log(`Mushroom Hold'em private-session relay ${SERVER_VERSION} listening on ${PORT}`);
});
