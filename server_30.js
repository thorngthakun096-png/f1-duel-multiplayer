// F1 Duel multiplayer relay server
// Node.js 18+
// Install: npm install ws
// Run: node server.js
const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const rooms = new Map();
const alphabet = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const RECONNECT_GRACE_MS = 45000;
const MAX_MESSAGE = 32 * 1024;

function roomCode() {
  let code;
  do {
    code = Array.from({ length: 5 }, () => alphabet[crypto.randomInt(alphabet.length)]).join("");
  } while (rooms.has(code));
  return code;
}
function token() { return crypto.randomBytes(18).toString("hex"); }
function send(ws, data) {
  if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(data));
}
function playerView(room) {
  return room.devices.map(d => ({ connected: !!d.ws, ready: !!d.ready }));
}
function broadcastRoom(room) {
  const msg = { type: "roomState", players: playerView(room) };
  room.devices.forEach(d => send(d.ws, msg));
}
function removeRoomIfEmpty(room) {
  if (room.devices.every(d => !d.ws)) rooms.delete(room.code);
}
function attach(ws, room, slot, reconnectToken) {
  const device = room.devices[slot];
  if (device.ws && device.ws !== ws) {
    try { device.ws.close(4001, "Reconnected from another connection"); } catch (_) {}
  }
  clearTimeout(device.expiry);
  device.ws = ws;
  device.used = true;
  device.ready = false;
  device.token = reconnectToken || device.token || token();
  ws.room = room;
  ws.slot = slot;
  send(ws, { type: "room", code: room.code, slotBase: slot * 2, token: device.token, phones: room.devices.length, bots: room.bots, players: playerView(room) });
  broadcastRoom(room);
  if (room.devices.every(d => d.ws)) {
    room.devices.forEach(d => send(d.ws, { type: "reconnected" }));
  }
}
function fail(ws, message) { send(ws, { type: "error", message }); }

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "content-type": "application/json", "access-control-allow-origin": "*" });
    res.end(JSON.stringify({ ok: true, service: "F1 Duel multiplayer", rooms: rooms.size }));
    return;
  }
  res.writeHead(200, { "content-type": "text/plain", "access-control-allow-origin": "*" });
  res.end("F1 Duel multiplayer WebSocket server is running.\n");
});
const wss = new WebSocketServer({ server, maxPayload: MAX_MESSAGE });

wss.on("connection", ws => {
  ws.isAlive = true;
  ws.on("pong", () => { ws.isAlive = true; });
  ws.on("message", raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch (_) { return fail(ws, "Invalid message."); }
    if (!msg || typeof msg.type !== "string") return fail(ws, "Invalid message type.");

    if (msg.type === "create") {
      if (ws.room) return fail(ws, "Already connected to a room.");
      const code = roomCode();
      const room = {
        code, seed: 0, bots: Math.min(6, Math.max(0, Number(msg.bots) | 0)), started: false,
        devices: Array.from({ length: Math.min(4, Math.max(2, Number(msg.phones) | 0)) }, () => ({ ws: null, token: token(), used: false, ready: false, meta: [], state: [], expiry: null })),
        lastStateAt: 0,
        stateSeq: 0,
        startAt: 0
      };
      rooms.set(code, room);
      attach(ws, room, 0, room.devices[0].token);
      return;
    }

    if (msg.type === "join") {
      if (ws.room) return fail(ws, "Already connected to a room.");
      const code = String(msg.code || "").toUpperCase();
      const room = rooms.get(code);
      if (!room) return fail(ws, "Room not found. Check the 5-character code.");
      let slot = -1;
      if (msg.token) slot = room.devices.findIndex(d => d.token === msg.token && !d.ws);
      if (slot < 0) slot = room.devices.findIndex((d, i) => i > 0 && !d.ws && !d.used);
      if (slot < 0) return fail(ws, "Room is full.");
      attach(ws, room, slot, room.devices[slot].token);
      return;
    }

    // Delay check used by the game to predict the other cars.
    if (msg.type === "ping") return send(ws, { type: "pong", t: msg.t });

    const room = ws.room;
    if (!room) return fail(ws, "Create or join a room first.");
    const device = room.devices[ws.slot];

    // Pass the direct-connection setup messages from one phone to another.
    if (msg.type === "rtc") {
      const other = room.devices[msg.to | 0];
      if (other && other !== device) send(other.ws, { type: "rtc", from: ws.slot, data: msg.data });
      return;
    }

    if (msg.type === "ready") {
      device.ready = true;
      device.meta = Array.isArray(msg.players) ? msg.players.slice(0, 2) : [];
      broadcastRoom(room);
      if (room.devices.every(d => d.ws && d.ready)) {
        room.started = true;
        room.seed = crypto.randomInt(1, 0x7fffffff);
        // Schedule one shared start instant so both phones begin together.
        room.startAt = Date.now() + 10500;
        room.devices.forEach(d => send(d.ws, {
          type: "raceStart",
          seed: room.seed,
          startAt: room.startAt,
          serverTime: Date.now()
        }));
        // Require both phones to press Ready again before the next race.
        room.devices.forEach(d => { d.ready = false; });
      }
      return;
    }

    if (msg.type === "meta") {
      device.meta = Array.isArray(msg.players) ? msg.players.slice(0, 2) : [];
      return;
    }

    if (msg.type === "state") {
      if (!room.started) return;
      const incoming = Array.isArray(msg.players) ? msg.players.slice(0, 2) : [];
      device.state = incoming.map((p, i) => {
        if (!p || typeof p !== "object") return null;
        const safe = {};
        for (const key of ["x","z","h","v","kx","kz","i","prog","steer","lap","nitro","boost","y","vy","air","ramp","routeChoice","car","shade"]) {
          const value = p[key];
          if (typeof value === "number" && Number.isFinite(value)) safe[key] = value;
          else if (typeof value === "boolean") safe[key] = value;
          else if (value === null) safe[key] = null;
        }
        return safe;
      });
      const all = [];
      for (let slot = 0; slot < room.devices.length; slot++) {
        const d = room.devices[slot];
        for (let i = 0; i < 2; i++) {
          const p = d.state[i] || {};
          const meta = d.meta[i] || {};
          all[slot * 2 + i] = { ...p, car: Number.isInteger(meta.car) ? meta.car : p.car, shade: Number.isInteger(meta.shade) ? meta.shade : p.shade };
        }
      }
      const packet = {
        type: "state",
        seq: ++room.stateSeq,
        serverTime: Date.now(),
        players: all
      };
      // Skip a phone that is falling behind, so old positions don't pile up.
      room.devices.forEach(d => { if (d.ws && d.ws.bufferedAmount < 8192) send(d.ws, packet); });
      return;
    }

    if (msg.type === "bots") {
      if (!room.started || ws.slot !== 0 || !Array.isArray(msg.players)) return;
      const players = msg.players.slice(0, 6).map(p => {
        const safe = {};
        for (const [key, value] of Object.entries(p || {})) {
          if (key.length < 8 && (Number.isFinite(value) || typeof value === "boolean")) safe[key] = value;
        }
        return safe;
      });
      const packet = {
        type: "bots",
        seq: ++room.stateSeq,
        serverTime: Date.now(),
        players
      };
      room.devices.slice(1).forEach(d => send(d.ws, packet));
      return;
    }

    if (msg.type === "leave") {
      try { ws.close(1000, "Left room"); } catch (_) {}
      return;
    }
  });

  ws.on("close", () => {
    const room = ws.room;
    if (!room) return;
    const device = room.devices[ws.slot];
    if (device.ws === ws) {
      device.ws = null;
      device.ready = false;
      device.expiry = setTimeout(() => {
        if (!device.ws) {
          device.state = [];
          device.meta = [];
          device.token = null;
          device.used = false;
          removeRoomIfEmpty(room);
        }
      }, RECONNECT_GRACE_MS);
      room.devices.forEach(d => send(d.ws, { type: "disconnect" }));
      broadcastRoom(room);
    }
  });
  ws.on("error", () => {});
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);
wss.on("close", () => clearInterval(heartbeat));
server.listen(PORT, "0.0.0.0", () => {
  console.log(`F1 Duel multiplayer server listening on ${PORT}`);
});
