# FCWall Hub — Input/Frame Sync Server (WSS)

> License: GPL-3.0 · Author: huangdi

[![Java](https://img.shields.io/badge/Java-25%2B-orange)](https://adoptium.net/)
[![License](https://img.shields.io/badge/License-GPL--3.0-blue)](LICENSE)
[![Transport](https://img.shields.io/badge/Transport-WebSocket%20%2F%20WSS-4a90d9)](https://datatracker.ietf.org/doc/html/rfc6455)

配套 **FCWall 模组 v0.1.0（Minecraft 26.2 / Fabric）** 的多人同步中枢。**只同步按键/帧，不传画面**，传输为 **WebSocket**（推荐经 Nginx 反代成 `wss://`）。

## 设计亮点 / Highlights

- **极轻量**：纯 WebSocket 服务端，**不含模拟、渲染、视频编解码**；一个 fat jar、单进程即可，CPU/内存占用很低，单机可承载多房间。A pure WebSocket server with **no emulation / rendering / video codecs** — one fat jar, low CPU/RAM, many rooms per machine.
- **带宽极低**：只转发按键与帧号（每帧仅数十字节，**KB/s 量级**），画面在客户端本地模拟，**不做任何画面传输**。Syncs only inputs & frame numbers (**KB/s-level**); video is rendered locally on clients — nothing streamed.
- **权威帧裁定 + 低延迟**：服务端统一裁定帧顺序，配合异步发送（每连接有界队列 + 发送线程、`TCP_NODELAY`），保证多端一致且低延迟。Server-authoritative frame ordering with async per-connection send queues + `TCP_NODELAY` for consistency and low latency.
- **易部署、安全边界清晰**：只绑 `127.0.0.1`，经 Nginx 反代 `wss://` 单端口对外，不直接暴露端口。Bind to `127.0.0.1`, fronted by Nginx `wss://` on a single port.

## 兼容 / Compatibility

| 项目 / Item | 版本 / Version |
|---|---|
| 配套模组 / Paired mod | **fcwall v0.1.0**（Minecraft **26.2** / Fabric） |
| 运行时 / Runtime | Java **25+** |
| 协议 / Protocol | 自定义 v2 二进制协议 |

## 中文
轻量级帧输入同步中枢（Hub），为 FCWall 模组提供权威帧裁定。**只同步按键/帧，不传画面**。传输为 **WebSocket**（推荐经 Nginx 反代成 `wss://`）。一帧一条二进制消息（自定义 v2 协议，MAGIC/VERSION/TYPE/SEQ/ROOMID + payload）。

- 房间/席位：CREATE_ROOM / JOIN_ROOM / REQUEST_SEAT / WATCH / READY / INPUT_BATCH / FRAME_BATCH / FRAME_STATUS。
- 异步发送（每连接有界队列 + 发送线程），TCP_NODELAY。
- 附带 `TestClient` 协议回归（8 项）。

## English
A lightweight authoritative frame-input sync Hub for the FCWall mod. Syncs only inputs/frames (no video). Transport = **WebSocket** (front it with Nginx for `wss://`). One binary message per protocol message (custom v2 protocol).

## Build / 构建
- JDK 25 + Gradle 9.9.x
- `gradle build fatJar` → `build/libs/fcwall-hub-0.1.0-all.jar`（含依赖，可直接 `java -jar`）

## Run / 运行
- `java -jar fcwall-hub-0.1.0-all.jar 40050 127.0.0.1`
  - 参数：`<port> <bindHost>`；建议绑定 `127.0.0.1`，由 Nginx 反代对外（不直接暴露端口）。
- Nginx（在 `listen 443 ssl` 的 server 块）：
  ```
  location /fcwall {
      proxy_pass http://127.0.0.1:40050;
      proxy_http_version 1.1;
      proxy_set_header Upgrade $http_upgrade;
      proxy_set_header Connection "upgrade";
      proxy_set_header Host $host;
      proxy_read_timeout 3600s;
      proxy_send_timeout 3600s;
  }
  ```

## Test / 测试
- 构建后：`java -cp build/libs/fcwall-hub-0.1.0-all.jar example.fcwall.hub.testclient.TestClient 127.0.0.1 40152`（需先起 Hub 于 40152）。

## License
GNU GPL v3.0（见 `LICENSE`）。
