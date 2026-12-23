# three-coop-room-server

Lightweight WebSocket co-op room server for **Three.js / WebGL / Canvas** games.

- **Safe by default**: Refuses to bind non-private hosts unless `allowPublicHost: true`.
- **Readable room codes**: 10-char unambiguous alphabet (`2-9a-hj-np-z`).
- **Token-based reconnect**: 128-bit hex session tokens with configurable grace period.
- **Bounded input validation**: Rejects invalid JSON, out-of-range poses, unknown states, and oversized payloads (`perMessageDeflate: false`).
- **Heartbeat cleanup**: Pings clients on an interval, terminates dead sockets, and garbage-collects empty rooms.
- **Single runtime dependency**: `ws` only.

## Quick Start

```bash
npm install
npm start
# listening on ws://127.0.0.1:43132/coop
```

### Protocol

| Client → Server | Payload |
| :--- | :--- |
| `create` | `{ "type": "create" }` |
| `join` | `{ "type": "join", "room": "<code>", "token"?: "<hex32>" }` |
| `ready` | `{ "type": "ready", "ready": true }` |
| `pose` | `{ "type": "pose", "pose": { "x": 0, "y": 1, "z": 0, "yaw": 0, "state": "run" } }` |
| `emote` | `{ "type": "emote", "emote": "wave" }` |

## Programmatic Usage

```js
import { createCoopRoomServer } from "three-coop-room-server";

const app = createCoopRoomServer({ host: "127.0.0.1", port: 43132 });
await app.listen();
```

## Tests

```bash
npm test
```

## 中文简介

轻量的 Three.js / WebGL 多人联机 WebSocket 房间服务端，仅依赖 `ws`：默认仅绑定本机/局域网 IPv4，支持房间码、128 位令牌断线重连、心跳检测与位置/动作广播。

## License

MIT — see [LICENSE](LICENSE).
