package example.fcwall.hub;

import org.java_websocket.WebSocket;
import org.java_websocket.handshake.ClientHandshake;
import org.java_websocket.server.WebSocketServer;

import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/** 中枢服务 v2（WebSocket 版）：一帧一条 binary message；HELLO 版本校验；INPUT_BATCH 路由。 */
public final class HubServer extends WebSocketServer {
    private final RoomManager rooms = new RoomManager();
    private final AtomicInteger sessionSeq = new AtomicInteger(1000);
    private final Map<WebSocket, PlayerConn> conns = new ConcurrentHashMap<>();

    public HubServer(String host, int port) {
        super(new InetSocketAddress(host, port));
        setReuseAddr(true);
    }

    @Override
    public void onStart() {
        System.out.println("[FCWall-Hub] v" + Protocol.VERSION + " (ws) listening " + getAddress());
    }

    @Override
    public void onOpen(WebSocket conn, ClientHandshake handshake) {
        PlayerConn pc = new PlayerConn(conn, this);
        pc.sessionId = sessionSeq.incrementAndGet();
        conns.put(conn, pc);
        System.out.println("[FCWall-Hub] session " + pc.sessionId + " connected " + conn.getRemoteSocketAddress());
    }

    @Override
    public void onMessage(WebSocket conn, ByteBuffer message) {
        PlayerConn pc = conns.get(conn);
        if (pc != null) {
            pc.onMessage(message);
        }
    }

    @Override
    public void onMessage(WebSocket conn, String message) {
        // 本协议仅用 binary 消息；忽略文本消息
    }

    @Override
    public void onClose(WebSocket conn, int code, String reason, boolean remote) {
        PlayerConn pc = conns.remove(conn);
        if (pc != null) {
            rooms.onDisconnect(pc);
            pc.markClosed();
            System.out.println("[FCWall-Hub] session " + pc.sessionId + " disconnected (" + code + ")");
        }
    }

    @Override
    public void onError(WebSocket conn, Exception ex) {
        if (conn != null) {
            try {
                conn.close();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }

    /** 解析一条已定界消息后的分发（payload 从 in 读取）。 */
    public void dispatch(PlayerConn pc, int type, DataInputStream in) throws IOException {
        switch (type) {
            case Protocol.HELLO -> {
                int clientVersion = in.readInt();
                if (clientVersion != Protocol.VERSION) {
                    pc.send(Protocol.SYNC_ERROR, pc.roomId, o -> {
                        o.writeInt(Protocol.ERR_VERSION);
                        o.writeUTF("client version " + clientVersion + " != " + Protocol.VERSION);
                    });
                    pc.closeQuietly();
                    return;
                }
                pc.protocolVersion = clientVersion;
                pc.send(Protocol.WELCOME, pc.roomId, o -> {
                    o.writeInt(pc.sessionId);
                    o.writeInt(Protocol.VERSION);
                });
            }
            case Protocol.CREATE_ROOM -> rooms.createRoom(pc);
            case Protocol.JOIN_ROOM -> {
                int rid = in.readInt();
                rooms.joinRoom(pc, rid);
            }
            case Protocol.LEAVE_ROOM -> rooms.leaveRoom(pc);
            case Protocol.REQUEST_SEAT -> {
                int seat = in.readUnsignedByte();
                rooms.requestSeat(pc, seat);
            }
            case Protocol.WATCH -> rooms.watch(pc);
            case Protocol.READY -> {
                int r = in.readUnsignedByte();
                rooms.ready(pc, r != 0);
            }
            case Protocol.INPUT_BATCH -> {
                int startFrame = in.readInt();
                int count = in.readInt();
                if (count <= 0 || count > Protocol.MAX_BATCH) {
                    pc.send(Protocol.SYNC_ERROR, pc.roomId, o -> {
                        o.writeInt(Protocol.ERR_BAD_COUNT);
                        o.writeUTF("bad batch count");
                    });
                    pc.closeQuietly();
                    return;
                }
                if (startFrame < 0 || (long) startFrame + count > Integer.MAX_VALUE) {
                    pc.send(Protocol.SYNC_ERROR, pc.roomId, o -> {
                        o.writeInt(Protocol.ERR_BAD_RANGE);
                        o.writeUTF("bad frame range");
                    });
                    pc.closeQuietly();
                    return;
                }
                int[] p1 = new int[count];
                int[] p2 = new int[count];
                for (int i = 0; i < count; i++) {
                    p1[i] = in.readUnsignedByte();
                    p2[i] = in.readUnsignedByte();
                }
                rooms.inputBatch(pc, startFrame, count, p1, p2);
            }
            case Protocol.FRAME_ACK -> in.readInt();
            case Protocol.INPUT -> {
                in.readInt();
                in.readUnsignedByte();
                in.readUnsignedByte();
            }
            case Protocol.PING -> {
                long t = in.readLong();
                pc.send(Protocol.PONG, pc.roomId, o -> o.writeLong(t));
            }
            default -> {
                pc.send(Protocol.SYNC_ERROR, pc.roomId, o -> {
                    o.writeInt(2);
                    o.writeUTF("unknown type " + type);
                });
            }
        }
    }
}
