import { createServer } from "node:http";
import { randomBytes } from "node:crypto";
import { isIPv4 } from "node:net";
import { WebSocket, WebSocketServer } from "ws";

const ROOM_ALPHABET = "23456789abcdefghjklmnpqrstuvwxyz";
const DEFAULT_MAX_PLAYERS = 4;
const DEFAULT_MAX_PAYLOAD = 2048;
const DEFAULT_GRACE_MS = 60_000;
const DEFAULT_HEARTBEAT_MS = 10_000;

export function isPrivateIPv4(host) {
  return (
    isIPv4(host) &&
    /^(127\.0\.0\.1$|10\.|192\.168\.|172\.(1[6-9]|2\d|3[01])\.)/.test(host)
  );
}

export function makeRoomCode(length = 10) {
  return Array.from(randomBytes(length), (b) => ROOM_ALPHABET[b & 31]).join("");
}

export function isValidRoomCode(value, length = 10) {
  return typeof value === "string" && new RegExp(`^[2-9a-hj-np-z]{${length}}$`, "i").test(value);
}

export function isValidToken(value) {
  return typeof value === "string" && /^[0-9a-f]{32}$/.test(value);
}

const makeToken = () => randomBytes(16).toString("hex");
const isPlainObject = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
const finiteIn = (v, min, max) => Number.isFinite(v) && v >= min && v <= max;

function sendJson(ws, payload) {
  if (ws?.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function sanitizePose(raw) {
  if (!isPlainObject(raw)) return null;
  if (!finiteIn(raw.x, -10000, 10000) || !finiteIn(raw.y, -10000, 10000) || !finiteIn(raw.z, -10000, 10000)) {
    return null;
  }
  const pose = {
    x: Math.round(raw.x * 100) / 100,
    y: Math.round(raw.y * 100) / 100,
    z: Math.round(raw.z * 100) / 100,
  };
  if (finiteIn(raw.yaw, -Math.PI * 4, Math.PI * 4)) {
    pose.yaw = Math.round(raw.yaw * 1000) / 1000;
  }
  if (typeof raw.state === "string" && /^[a-z0-9_-]{1,24}$/i.test(raw.state)) {
    pose.state = raw.state;
  }
  return pose;
}

/**
 * Create a lightweight WebSocket co-op room server.
 * Defaults to binding only loopback or RFC1918 LAN IPv4 addresses.
 */
export function createCoopRoomServer({
  host = "127.0.0.1",
  port = 43132,
  path = "/coop",
  allowPublicHost = false,
  maxPlayersPerRoom = DEFAULT_MAX_PLAYERS,
  maxRooms = 128,
  maxPayload = DEFAULT_MAX_PAYLOAD,
  reconnectGraceMs = DEFAULT_GRACE_MS,
  heartbeatMs = DEFAULT_HEARTBEAT_MS,
  now = () => Date.now(),
} = {}) {
  if (!allowPublicHost && !isPrivateIPv4(host)) {
    throw new Error("Host must be 127.0.0.1 or a private LAN IPv4 address (set allowPublicHost: true to override).");
  }

  /** @type {Map<string, { code: string, players: Map<string, any> }>} */
  const rooms = new Map();

  const wss = new WebSocketServer({
    noServer: true,
    maxPayload,
    perMessageDeflate: false,
  });

  const server = createServer((req, res) => {
    res.setHeader("Cache-Control", "no-store");
    res.setHeader("X-Content-Type-Options", "nosniff");
    if (req.method === "GET" && req.url === "/healthz") {
      res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
      return;
    }
    res.writeHead(404).end();
  });

  function snapshot(room) {
    return {
      type: "state",
      room: room.code,
      players: Array.from(room.players.values()).map((p) => ({
        id: p.id,
        online: !!p.ws,
        ready: p.ready,
        pose: p.pose,
      })),
    };
  }

  function broadcast(room, payload, excludeId = null) {
    for (const player of room.players.values()) {
      if (player.id !== excludeId) sendJson(player.ws, payload);
    }
  }

  function detachSocket(ws) {
    const { room, player } = ws;
    if (!room || !player || player.ws !== ws) return;
    player.ws = null;
    player.disconnectedAt = now();
    broadcast(room, snapshot(room));
  }

  function cleanupExpired() {
    const cutoff = now() - reconnectGraceMs;
    for (const [code, room] of rooms) {
      let removed = false;
      for (const [id, player] of room.players) {
        if (!player.ws && player.disconnectedAt !== null && player.disconnectedAt <= cutoff) {
          room.players.delete(id);
          removed = true;
        }
      }
      if (room.players.size === 0) {
        rooms.delete(code);
      } else if (removed) {
        broadcast(room, snapshot(room));
      }
    }
  }

  server.on("upgrade", (req, socket, head) => {
    const url = new URL(req.url ?? "/", `http://${req.headers.host ?? host}`);
    if (url.pathname !== path) {
      socket.destroy();
      return;
    }
    wss.handleUpgrade(req, socket, head, (ws) => {
      wss.emit("connection", ws);
    });
  });

  wss.on("connection", (ws) => {
    ws.alive = true;
    ws.room = null;
    ws.player = null;

    ws.on("pong", () => {
      ws.alive = true;
    });

    ws.on("close", () => detachSocket(ws));
    ws.on("error", () => detachSocket(ws));

    ws.on("message", (raw) => {
      let msg;
      try {
        msg = JSON.parse(raw.toString("utf8"));
      } catch {
        sendJson(ws, { type: "error", code: "BAD_JSON" });
        return;
      }
      if (!isPlainObject(msg) || typeof msg.type !== "string") {
        sendJson(ws, { type: "error", code: "BAD_MESSAGE" });
        return;
      }

      if (msg.type === "create") {
        if (rooms.size >= maxRooms) {
          sendJson(ws, { type: "error", code: "MAX_ROOMS" });
          return;
        }
        detachSocket(ws);
        let code = makeRoomCode();
        while (rooms.has(code)) code = makeRoomCode();
        const player = {
          id: "p1",
          token: makeToken(),
          ready: false,
          pose: { x: 0, y: 0, z: 0 },
          ws,
          disconnectedAt: null,
        };
        const room = { code, players: new Map([[player.id, player]]) };
        rooms.set(code, room);
        ws.room = room;
        ws.player = player;
        sendJson(ws, { type: "joined", room: code, id: player.id, token: player.token });
        sendJson(ws, snapshot(room));
        return;
      }

      if (msg.type === "join") {
        const code = typeof msg.room === "string" ? msg.room.toLowerCase() : "";
        if (!isValidRoomCode(code)) {
          sendJson(ws, { type: "error", code: "BAD_ROOM" });
          return;
        }
        const room = rooms.get(code);
        if (!room) {
          sendJson(ws, { type: "error", code: "ROOM_NOT_FOUND" });
          return;
        }

        // Token-based reconnect
        if (isValidToken(msg.token)) {
          const existing = Array.from(room.players.values()).find((p) => p.token === msg.token);
          if (existing) {
            if (existing.ws && existing.ws !== ws) existing.ws.close(1000, "replaced");
            detachSocket(ws);
            existing.ws = ws;
            existing.disconnectedAt = null;
            ws.room = room;
            ws.player = existing;
            sendJson(ws, { type: "joined", room: code, id: existing.id, token: existing.token, reconnected: true });
            broadcast(room, snapshot(room));
            return;
          }
        }

        if (room.players.size >= maxPlayersPerRoom) {
          sendJson(ws, { type: "error", code: "ROOM_FULL" });
          return;
        }
        detachSocket(ws);
        let idx = 1;
        while (room.players.has(`p${idx}`)) idx += 1;
        const player = {
          id: `p${idx}`,
          token: makeToken(),
          ready: false,
          pose: { x: 0, y: 0, z: 0 },
          ws,
          disconnectedAt: null,
        };
        room.players.set(player.id, player);
        ws.room = room;
        ws.player = player;
        sendJson(ws, { type: "joined", room: code, id: player.id, token: player.token });
        broadcast(room, snapshot(room));
        return;
      }

      if (!ws.room || !ws.player) {
        sendJson(ws, { type: "error", code: "NOT_IN_ROOM" });
        return;
      }

      if (msg.type === "ready") {
        ws.player.ready = Boolean(msg.ready);
        broadcast(ws.room, snapshot(ws.room));
        return;
      }

      if (msg.type === "pose") {
        const pose = sanitizePose(msg.pose);
        if (!pose) {
          sendJson(ws, { type: "error", code: "BAD_POSE" });
          return;
        }
        ws.player.pose = pose;
        broadcast(ws.room, { type: "pose", id: ws.player.id, pose }, ws.player.id);
        return;
      }

      if (msg.type === "emote") {
        if (typeof msg.emote !== "string" || !/^[a-z0-9_-]{1,24}$/i.test(msg.emote)) {
          sendJson(ws, { type: "error", code: "BAD_EMOTE" });
          return;
        }
        broadcast(ws.room, { type: "emote", id: ws.player.id, emote: msg.emote }, ws.player.id);
        return;
      }

      sendJson(ws, { type: "error", code: "UNKNOWN_TYPE" });
    });
  });

  const heartbeat = setInterval(() => {
    cleanupExpired();
    for (const ws of wss.clients) {
      if (!ws.alive) {
        ws.terminate();
      } else {
        ws.alive = false;
        ws.ping();
      }
    }
  }, heartbeatMs);

  server.on("close", () => {
    clearInterval(heartbeat);
    wss.close();
  });

  return {
    server,
    rooms,
    listen: () =>
      new Promise((resolve) => {
        server.listen(port, host, () => resolve(server.address()));
      }),
    stop: () =>
      new Promise((resolve) => {
        for (const ws of wss.clients) ws.close(1001, "shutdown");
        server.close(() => resolve());
      }),
    cleanupExpired,
  };
}
