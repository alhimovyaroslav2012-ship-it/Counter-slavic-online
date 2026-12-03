"use strict";

const http = require("node:http");
const crypto = require("node:crypto");
const WebSocket = require("ws");

const PORT = Number(process.env.PORT || 8080);
const MAX_PLAYERS = 16;
const MAX_MESSAGE_BYTES = 16 * 1024;
const rooms = new Map();

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json" });
    return res.end(JSON.stringify({ ok: true, service: "counter-slavic-online" }));
  }
  res.writeHead(200, { "content-type": "text/plain; charset=utf-8" });
  res.end("Counter Slavic Online multiplayer server");
});

const wss = new WebSocket.Server({
  server,
  maxPayload: MAX_MESSAGE_BYTES,
  perMessageDeflate: false
});

function send(ws, type, data = {}) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify({ type, ...data }));
  }
}

function publicRoom(room) {
  return {
    id: room.id,
    name: room.name,
    players: room.players.size,
    maxPlayers: MAX_PLAYERS
  };
}

function sendRoomList(ws) {
  send(ws, "rooms", { rooms: [...rooms.values()].map(publicRoom) });
}

function broadcast(room, type, data = {}, except = null) {
  const payload = JSON.stringify({ type, ...data });
  for (const player of room.players.values()) {
    if (player !== except && player.readyState === WebSocket.OPEN) {
      player.send(payload);
    }
  }
}

function leaveRoom(ws) {
  const roomId = ws.roomId;
  if (!roomId) return;

  const room = rooms.get(roomId);
  ws.roomId = null;
  if (!room) return;

  room.players.delete(ws.playerId);
  broadcast(room, "player_left", { playerId: ws.playerId });

  if (room.players.size === 0) {
    rooms.delete(roomId);
  } else {
    if (room.hostId === ws.playerId) {
      room.hostId = room.players.keys().next().value;
      broadcast(room, "host_changed", { hostId: room.hostId });
    }
    broadcast(room, "room_updated", { room: publicRoom(room) });
  }
}

function cleanText(value, maxLength, fallback) {
  if (typeof value !== "string") return fallback;
  const cleaned = value.trim().replace(/[<>]/g, "").slice(0, maxLength);
  return cleaned || fallback;
}

function createRoom(ws, message) {
  leaveRoom(ws);

  const id = crypto.randomBytes(4).toString("hex").toUpperCase();
  const room = {
    id,
    name: cleanText(message.name, 32, "Лобби"),
    hostId: ws.playerId,
    players: new Map()
  };

  rooms.set(id, room);
  room.players.set(ws.playerId, ws);
  ws.roomId = id;

  send(ws, "room_created", {
    room: publicRoom(room),
    playerId: ws.playerId,
    hostId: room.hostId
  });
}

function joinRoom(ws, message) {
  const id = cleanText(message.roomId, 8, "").toUpperCase();
  const room = rooms.get(id);

  if (!room) return send(ws, "error", { code: "ROOM_NOT_FOUND" });
  if (room.players.size >= MAX_PLAYERS) {
    return send(ws, "error", { code: "ROOM_FULL" });
  }

  leaveRoom(ws);
  room.players.set(ws.playerId, ws);
  ws.roomId = id;

  send(ws, "room_joined", {
    room: publicRoom(room),
    playerId: ws.playerId,
    hostId: room.hostId,
    players: [...room.players.keys()]
  });
  broadcast(room, "player_joined", { playerId: ws.playerId }, ws);
  broadcast(room, "room_updated", { room: publicRoom(room) });
}

function handleMessage(ws, raw) {
  let message;
  try {
    message = JSON.parse(raw.toString());
  } catch {
    return send(ws, "error", { code: "INVALID_JSON" });
  }

  if (!message || typeof message.type !== "string") {
    return send(ws, "error", { code: "INVALID_MESSAGE" });
  }

  switch (message.type) {
    case "list_rooms":
      return sendRoomList(ws);

    case "create_room":
      return createRoom(ws, message);

    case "join_room":
      return joinRoom(ws, message);

    case "leave_room":
      leaveRoom(ws);
      return send(ws, "left_room");

    case "game":
    case "chat": {
      const room = rooms.get(ws.roomId);
      if (!room) return send(ws, "error", { code: "NOT_IN_ROOM" });

      // The server relays game packets; game rules/state validation belong in the game.
      const packet = {
        type: message.type,
        from: ws.playerId,
        data: message.data
      };
      const encoded = JSON.stringify(packet);
      for (const player of room.players.values()) {
        if (player !== ws && player.readyState === WebSocket.OPEN) {
          player.send(encoded);
        }
      }
      return;
    }

    default:
      return send(ws, "error", { code: "UNKNOWN_MESSAGE_TYPE" });
  }
}

wss.on("connection", (ws) => {
  ws.playerId = crypto.randomUUID();
  ws.roomId = null;
  ws.isAlive = true;

  send(ws, "connected", { playerId: ws.playerId, maxPlayers: MAX_PLAYERS });

  ws.on("pong", () => { ws.isAlive = true; });
  ws.on("message", (raw) => handleMessage(ws, raw));
  ws.on("close", () => leaveRoom(ws));
  ws.on("error", () => leaveRoom(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, "0.0.0.0", () => {
  console.log(`Counter Slavic Online server listening on port ${PORT}`);
});

function shutdown() {
  clearInterval(heartbeat);
  for (const ws of wss.clients) ws.close(1001, "Server shutting down");
  server.close(() => process.exit(0));
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
