package example.fcwall.hub;

import org.java_websocket.WebSocket;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 单个客户端连接（WebSocket 版，保留 P4-A 异步发送隔离）。
 * - 一帧一条 binary message（MAGIC/VERSION/TYPE/SEQ/ROOMID 头 + payload），天然定界。
 * - 每连接有界发送队列 + 专属发送线程，单写者 FIFO；send() 非阻塞入队。
 * - 队列满/超长 -> closeNow() 关闭该慢连接。
 */
public final class PlayerConn {
    public interface PayloadWriter {
        void write(DataOutputStream out) throws IOException;
    }

    private static final int QUEUE_CAP = 1024;
    private static final long MAX_MSG = 65536L;

    public static final AtomicLong OVERFLOW_CLOSES = new AtomicLong();
    public static final AtomicLong SEND_ERRORS = new AtomicLong();
    public static final AtomicLong CLOSED_COUNT = new AtomicLong();
    public static final AtomicLong MAX_QUEUE = new AtomicLong();

    public final WebSocket ws;
    private final HubServer server;

    public int sessionId;
    public int protocolVersion = 0;
    public int roomId = 0;
    public int seat = 0;
    public boolean watcher = false;
    public volatile boolean closed = false;

    private volatile boolean accepting = true;
    private final AtomicBoolean closedOnce = new AtomicBoolean(false);
    private final Object sendLock = new Object();
    private int seq = 0;
    private final BlockingQueue<byte[]> queue = new LinkedBlockingQueue<>(QUEUE_CAP);
    private final Thread sender;

    public PlayerConn(WebSocket ws, HubServer server) {
        this.ws = ws;
        this.server = server;
        this.sender = new Thread(this::sendLoop, "conn-send");
        this.sender.setDaemon(true);
        this.sender.start();
    }

    public InetSocketAddress remoteAddress() {
        return ws.getRemoteSocketAddress();
    }

    public void markClosed() {
        if (closedOnce.compareAndSet(false, true)) {
            closed = true;
            CLOSED_COUNT.incrementAndGet();
        }
    }

    /** 网络线程收到一条 binary message -> 解析一条协议消息并 dispatch。 */
    public void onMessage(ByteBuffer msg) {
        try {
            byte[] arr = new byte[msg.remaining()];
            msg.get(arr);
            DataInputStream in = new DataInputStream(new ByteArrayInputStream(arr));
            int magic = in.readInt();
            if (magic != Protocol.MAGIC) {
                closeNow();
                return;
            }
            byte ver = in.readByte();
            int type = in.readInt();
            in.readInt(); // seq
            in.readInt(); // header roomId（实际用 this.roomId）
            if (ver != Protocol.VERSION) {
                send(Protocol.SYNC_ERROR, this.roomId, o -> {
                    o.writeInt(Protocol.ERR_VERSION);
                    o.writeUTF("bad version");
                });
                closeQuietly();
                return;
            }
            server.dispatch(this, type, in);
        } catch (Exception e) {
            closeNow();
        }
    }

    private void sendLoop() {
        try {
            while (true) {
                byte[] b;
                try {
                    b = queue.poll(200, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    b = null;
                }
                if (b != null) {
                    long t0 = System.nanoTime();
                    try {
                        ws.send(b);
                    } catch (Exception e) {
                        SEND_ERRORS.incrementAndGet();
                        break;
                    } finally {
                        HubPerfStats.onWriteFlush(System.nanoTime() - t0);
                    }
                } else if (!accepting) {
                    break;
                }
            }
        } finally {
            markClosed();
            try {
                ws.close();
            } catch (Exception ignored) {
            }
        }
    }

    public void send(int type, int roomId, PayloadWriter w) {
        synchronized (sendLock) {
            if (!accepting) {
                return;
            }
            long t0 = System.nanoTime();
            byte[] b;
            try {
                ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
                DataOutputStream d = new DataOutputStream(baos);
                d.writeInt(Protocol.MAGIC);
                d.writeByte(Protocol.VERSION);
                d.writeInt(type);
                d.writeInt(++seq);
                d.writeInt(roomId);
                if (w != null) {
                    w.write(d);
                }
                d.flush();
                b = baos.toByteArray();
            } catch (IOException e) {
                SEND_ERRORS.incrementAndGet();
                closeNow();
                return;
            }
            if (b.length > MAX_MSG) {
                SEND_ERRORS.incrementAndGet();
                closeNow();
                return;
            }
            if (!queue.offer(b)) {
                OVERFLOW_CLOSES.incrementAndGet();
                System.out.println("[FCWall-Hub] send queue overflow -> close session " + sessionId);
                closeNow();
                return;
            }
            long sz = queue.size();
            if (sz > MAX_QUEUE.get()) {
                MAX_QUEUE.set(sz);
            }
            HubPerfStats.onEnqueue(System.nanoTime() - t0);
            HubPerfStats.onQueueDepth((int) sz);
        }
    }

    /** 优雅关闭：停止接收新消息，发送线程发完剩余队列后关闭。 */
    public void closeQuietly() {
        accepting = false;
        Thread t = sender;
        if (t != null) {
            t.interrupt();
        }
    }

    /** 立即关闭：清空队列并关闭连接（用于队列溢出/超长消息/非法消息）。 */
    public void closeNow() {
        accepting = false;
        queue.clear();
        markClosed();
        try {
            ws.close();
        } catch (Exception ignored) {
        }
        Thread t = sender;
        if (t != null) {
            t.interrupt();
        }
    }
}
