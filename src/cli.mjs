#!/usr/bin/env node
import { createCoopRoomServer } from "./server.mjs";

const host = process.env.HOST || process.argv[2] || "127.0.0.1";
const port = Number(process.env.PORT || process.argv[3] || 43132);
const path = process.env.WS_PATH || "/coop";

const app = createCoopRoomServer({ host, port, path });
const address = await app.listen();
console.log(`three-coop-room-server listening on ws://${host}:${address.port}${path}`);

const shutdown = async () => {
  await app.stop();
  process.exit(0);
};
process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);
