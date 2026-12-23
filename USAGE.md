# 使用说明 / Usage Guide（FCWall Hub）

FCWall Hub 是为 FCWall 模组提供**权威帧输入同步**的轻量服务（只同步按键/帧，不传画面），传输为 **WebSocket**（推荐经 Nginx 反代为 `wss://`）。

## 1. 运行
```bash
java -jar fcwall-hub-0.1.0-all.jar 40050 127.0.0.1
```
- 参数：`<port> <bindHost>`。建议绑 `127.0.0.1`（只给本机 Nginx 用，不直接对外开端口）。

## 2. Nginx 反代（wss://）
在 `listen 443 ssl` 的 server 块：
```nginx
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
`nginx -t && nginx -s reload`。客户端连 `wss://你的域名/fcwall`。

## 3. 与模组配合
- 在 MC 服务端 `config/fcwall-server.properties` 设 `hubUrl=wss://你的域名/fcwall`，客户端会自动连到这里。
- 单人房不连 Hub（模组本地直跑）；多人房才连。

## 4. 协议（v2, 二进制，一帧一条消息）
MAGIC / VERSION / TYPE / SEQ / ROOMID + payload。主要消息：
CREATE_ROOM / JOIN_ROOM / REQUEST_SEAT / WATCH / READY / INPUT_BATCH / FRAME_BATCH / FRAME_STATUS / PING-PONG。

## 5. 测试
构建后（`gradle build fatJar`）：
```bash
# 起 Hub 在 40152
java -jar build/libs/fcwall-hub-0.1.0-all.jar 40152 127.0.0.1 &
# 跑协议回归（8 项）
java -cp build/libs/fcwall-hub-0.1.0-all.jar example.fcwall.hub.testclient.TestClient 127.0.0.1 40152
```

## 6. 许可
GPL-3.0。
