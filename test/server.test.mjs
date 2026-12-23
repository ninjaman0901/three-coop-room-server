import assert from "node:assert/strict";
import test from "node:test";
import { WebSocket } from "ws";
import { createCoopRoomServer } from "../src/server.mjs";

function connect(url) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const queue = [];
    const waiters = [];
    ws.on("message", (raw) => {
      const msg = JSON.parse(raw.toString("utf8"));
      const waiter = waiters.shift();
      if (waiter) waiter(msg);
      else queue.push(msg);
    });
    ws.next = () =>
      queue.length > 0
        ? Promise.resolve(queue.shift())
        : new Promise((res) => waiters.push(res));
    ws.sendJson = (data) => ws.send(JSON.stringify(data));
    ws.once("open", () => resolve(ws));
    ws.once("error", reject);
  });
}

test("rejects non-private host unless allowPublicHost is true", () => {
  assert.throws(() => createCoopRoomServer({ host: "0.0.0.0" }));
});

test("create, join, pose sync, and token reconnect work", async () => {
  let fakeNow = 1000;
  const app = createCoopRoomServer({
    host: "127.0.0.1",
    port: 0,
    reconnectGraceMs: 5000,
    heartbeatMs: 60_000,
    now: () => fakeNow,
  });
  const addr = await app.listen();
  const url = `ws://127.0.0.1:${addr.port}/coop`;

  const p1 = await connect(url);
  p1.sendJson({ type: "create" });
  const j1 = await p1.next();
  assert.equal(j1.type, "joined");
  assert.equal(j1.id, "p1");
  const s1 = await p1.next();
  assert.equal(s1.players.length, 1);

  const p2 = await connect(url);
  p2.sendJson({ type: "join", room: j1.room });
  const j2 = await p2.next();
  assert.equal(j2.type, "joined");
  assert.equal(j2.id, "p2");
  await p2.next(); // state
  await p1.next(); // state with p2

  // Pose broadcast
  p1.sendJson({ type: "pose", pose: { x: 1.234, y: 2, z: -3.5, yaw: 1.5, state: "run" } });
  const poseMsg = await p2.next();
  assert.equal(poseMsg.type, "pose");
  assert.equal(poseMsg.id, "p1");
  assert.deepEqual(poseMsg.pose, { x: 1.23, y: 2, z: -3.5, yaw: 1.5, state: "run" });

  // Token reconnect
  p2.close();
  await p1.next(); // offline state
  const p2Back = await connect(url);
  p2Back.sendJson({ type: "join", room: j1.room, token: j2.token });
  const rejoined = await p2Back.next();
  assert.equal(rejoined.reconnected, true);
  assert.equal(rejoined.id, "p2");

  // Grace expiry cleans up room
  p1.close();
  p2Back.close();
  await new Promise((r) => setTimeout(r, 50));
  fakeNow = 10_000;
  app.cleanupExpired();
  assert.equal(app.rooms.size, 0);

  await app.stop();
});
