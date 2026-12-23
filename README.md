# FCWall Hub — Input/Frame Sync Server (WSS)

> License: GPL-3.0 · Author: huangdi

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
