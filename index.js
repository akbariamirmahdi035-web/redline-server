const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 3000);
const SERVER_NAME = process.env.SERVER_NAME || "Redline-IR-1";
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 50);
const MAX_HUMANS_PER_ROOM = Number(process.env.MAX_HUMANS_PER_ROOM || 4);
const TOTAL_NATIONS = 10;
const LOBBY_WAIT_SEC = Number(process.env.LOBBY_WAIT_SEC || 15);

const BOT_NAMES = [
  "آرش_77", "سارا_K", "مهدی_پرو", "امیر_تاکسی", "نازنین_X",
  "کیان_99", "رضا_اسنایپر", "الناز_R", "پارسا_گیمر", "سینا_توربو",
  "نیما_شبح", "هستی_V", "عرفان_کینگ", "دانیال_M", "مریم_استار"
];

let nextClientId = 1;
let nextRoomId = 1;
const clients = new Map();
const rooms = new Map();

function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(payload));
}

function broadcastRoom(room, payload, excludeId = null) {
  const raw = JSON.stringify(payload);
  for (const p of room.players) {
    if (p.id === excludeId) continue;
    const c = clients.get(p.id);
    if (c && c.ws.readyState === 1) c.ws.send(raw);
  }
}

function getLobbyPayload(room) {
  return {
    type: "lobby_state",
    room_id: room.id,
    server: SERVER_NAME,
    countdown: room.countdown,
    max_humans: MAX_HUMANS_PER_ROOM,
    map_idx: room.mapIdx,
    host_id: room.hostId,
    players: room.players.map((p, idx) => ({
      id: p.id, slot: idx, name: p.name, cmd_idx: p.cmdIdx, is_bot: false
    }))
  };
}

function startRoomMatch(room) {
  if (room.status !== "waiting") return;
  room.status = "playing";
  room.seed = Math.floor(Math.random() * 2147483000) + 1;
  const roster = room.players.map((p, idx) => ({
    id: p.id, slot: idx, name: p.name, cmd_idx: p.cmdIdx, is_bot: false
  }));
  const used = new Set(roster.map((r) => r.name));
  const pool = BOT_NAMES.filter((n) => !used.has(n)).sort(() => Math.random() - 0.5);
  let bi = 0;
  while (roster.length < TOTAL_NATIONS) {
    roster.push({
      id: -100 - roster.length,
      slot: roster.length,
      name: pool[bi % pool.length] || `فرمانده_${roster.length + 1}`,
      cmd_idx: Math.floor(Math.random() * 6),
      is_bot: true
    });
    bi++;
  }
  broadcastRoom(room, {
    type: "match_start", room_id: room.id, seed: room.seed,
    map_idx: room.mapIdx, host_id: room.hostId, roster
  });
}

function removeClientFromRoom(client) {
  if (!client.roomId) return;
  const room = rooms.get(client.roomId);
  client.roomId = null;
  if (!room) return;
  room.players = room.players.filter((p) => p.id !== client.id);
  if (room.players.length === 0) { rooms.delete(room.id); return; }
  if (room.hostId === client.id) {
    room.hostId = room.players[0].id;
    broadcastRoom(room, { type: "host_migrated", host_id: room.hostId });
  }
  if (room.status === "waiting") broadcastRoom(room, getLobbyPayload(room));
  else broadcastRoom(room, { type: "player_left", player_id: client.id });
}

function findOrCreateRoom(client, mapIdx) {
  let target = null;
  for (const room of rooms.values()) {
    if (room.status === "waiting" && room.players.length < MAX_HUMANS_PER_ROOM) {
      target = room; break;
    }
  }
  if (!target) {
    const rid = `R${nextRoomId++}`;
    target = {
      id: rid, status: "waiting", createdAt: Date.now(),
      countdown: LOBBY_WAIT_SEC, mapIdx: Number.isInteger(mapIdx) ? mapIdx : 0,
      seed: 0, hostId: client.id, players: []
    };
    rooms.set(rid, target);
  }
  target.players.push({ id: client.id, name: client.name, cmdIdx: client.cmdIdx });
  client.roomId = target.id;
  broadcastRoom(target, getLobbyPayload(target));
  if (target.players.length >= MAX_HUMANS_PER_ROOM) startRoomMatch(target);
}

const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  res.writeHead(200);
  res.end(JSON.stringify({
    ok: true, server: SERVER_NAME, players: clients.size,
    max_players: MAX_PLAYERS, rooms: rooms.size, full: clients.size >= MAX_PLAYERS
  }));
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  if (clients.size >= MAX_PLAYERS) {
    sendJson(ws, { type: "server_full", server: SERVER_NAME, max_players: MAX_PLAYERS });
    ws.close(1013, "Server full");
    return;
  }
  const id = nextClientId++;
  const client = { id, ws, name: `فرمانده_${id}`, cmdIdx: 0, roomId: null, alive: true };
  clients.set(id, client);
  sendJson(ws, { type: "welcome", client_id: id, server: SERVER_NAME, players: clients.size, max_players: MAX_PLAYERS });
  ws.on("pong", () => { client.alive = true; });
  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString("utf8")); } catch { return; }
    if (!msg || typeof msg.type !== "string") return;
    if (msg.type === "join_queue") {
      removeClientFromRoom(client);
      if (typeof msg.name === "string" && msg.name.trim()) client.name = msg.name.trim().slice(0, 20);
      client.cmdIdx = Number.isInteger(msg.cmd_idx) ? Math.max(0, Math.min(5, msg.cmd_idx)) : 0;
      findOrCreateRoom(client, Number.isInteger(msg.map_idx) ? msg.map_idx : 0);
    } else if (msg.type === "leave_room") {
      removeClientFromRoom(client);
    } else if (msg.type === "cmd" || msg.type === "sync" || msg.type === "radio") {
      if (!client.roomId) return;
      const room = rooms.get(client.roomId);
      if (!room || room.status !== "playing") return;
      msg.from_id = client.id;
      broadcastRoom(room, msg, client.id);
    } else if (msg.type === "ping") {
      sendJson(ws, { type: "pong", t: msg.t || Date.now() });
    }
  });
  ws.on("close", () => { removeClientFromRoom(client); clients.delete(id); });
  ws.on("error", () => { removeClientFromRoom(client); clients.delete(id); });
});

setInterval(() => {
  for (const room of rooms.values()) {
    if (room.status === "waiting") {
      room.countdown -= 1;
      if (room.countdown <= 0) startRoomMatch(room);
      else broadcastRoom(room, getLobbyPayload(room));
    }
  }
}, 1000);

setInterval(() => {
  for (const [id, client] of clients.entries()) {
    if (!client.alive) { client.ws.terminate(); removeClientFromRoom(client); clients.delete(id); continue; }
    client.alive = false;
    try { client.ws.ping(); } catch { removeClientFromRoom(client); clients.delete(id); }
  }
}, 20000);

server.listen(PORT, "0.0.0.0", () => {
  console.log(`[${SERVER_NAME}] Redline Server on port ${PORT} (max ${MAX_PLAYERS})`);
});
