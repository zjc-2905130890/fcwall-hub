package example.fcwall.hub.testclient;

import example.fcwall.hub.Protocol;
import org.java_websocket.client.WebSocketClient;
import org.java_websocket.handshake.ServerHandshake;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.Closeable;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.ByteBuffer;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * Hub v2 验收测试套件（WebSocket 版，只测 Hub 协议/逻辑，不涉及 HalfNES）。
 * 覆盖：正常连续提交 / 重复批次 / 乱序批次 / 冲突输入 / 缺帧 / 非法批次 / 帧号边界 / 版本兼容。
 */
public final class TestClient {

    static String host = "127.0.0.1";
    static int port = 40152;

    interface PW {
        void write(DataOutputStream o) throws IOException;
    }

    static final class Msg {
        int type;
        int roomId;
        int sessionId;
        int serverVersion;
        int seat;
        int state;
        int startFrame;
        int count;
        int code;
        String err = "";
        int[] p1;
        int[] p2;
    }

    static Msg parse(ByteBuffer buf) throws IOException {
        byte[] arr = new byte[buf.remaining()];
        buf.get(arr);
        DataInputStream in = new DataInputStream(new ByteArrayInputStream(arr));
        int magic = in.readInt();
        if (magic != Protocol.MAGIC) {
            throw new IOException("bad magic");
        }
        in.readByte();
        int type = in.readInt();
        in.readInt();
        int roomId = in.readInt();
        Msg m = new Msg();
        m.type = type;
        m.roomId = roomId;
        switch (type) {
            case Protocol.WELCOME -> { m.sessionId = in.readInt(); m.serverVersion = in.readInt(); }
            case Protocol.ROOM_CREATED -> m.roomId = in.readInt();
            case Protocol.SEAT_ASSIGNED -> m.seat = in.readUnsignedByte();
            case Protocol.ROOM_STATE -> {
                m.roomId = in.readInt();
                m.state = in.readByte();
                int n = in.readInt();
                for (int i = 0; i < n; i++) {
                    in.readInt();
                    in.readUnsignedByte();
                    in.readUnsignedByte();
                    in.readUnsignedByte();
                }
            }
            case Protocol.GAME_START -> m.startFrame = in.readInt();
            case Protocol.FRAME_BATCH -> {
                m.startFrame = in.readInt();
                m.count = in.readInt();
                m.p1 = new int[m.count];
                m.p2 = new int[m.count];
                for (int i = 0; i < m.count; i++) {
                    m.p1[i] = in.readUnsignedByte();
                    m.p2[i] = in.readUnsignedByte();
                }
            }
            case Protocol.GAME_STOP -> { }
            case Protocol.SYNC_ERROR -> {
                m.code = in.readInt();
                try { m.err = in.readUTF(); } catch (IOException e) { m.err = ""; }
            }
            case Protocol.PONG -> in.readLong();
            default -> { }
        }
        return m;
    }

    static final class Conn implements Closeable {
        final BlockingQueue<Msg> inbox = new LinkedBlockingQueue<>();
        final WsClient ws;
        volatile boolean closedFlag = false;
        int seq = 0;
        byte headerVer = Protocol.VERSION;

        Conn() throws IOException {
            try {
                ws = new WsClient(URI.create("ws://" + host + ":" + port), inbox, this);
                if (!ws.connectBlocking(4, TimeUnit.SECONDS)) {
                    throw new IOException("connect timeout");
                }
            } catch (InterruptedException e) {
                throw new IOException(e);
            }
        }

        void send(int type, int roomId, PW w) throws IOException {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
            DataOutputStream o = new DataOutputStream(baos);
            o.writeInt(Protocol.MAGIC);
            o.writeByte(headerVer);
            o.writeInt(type);
            o.writeInt(++seq);
            o.writeInt(roomId);
            if (w != null) {
                w.write(o);
            }
            o.flush();
            ws.send(baos.toByteArray());
        }

        Msg until(int type, int timeoutMs) {
            long end = System.currentTimeMillis() + timeoutMs;
            while (true) {
                long remain = end - System.currentTimeMillis();
                if (remain <= 0) {
                    return null;
                }
                Msg m;
                try {
                    m = inbox.poll(remain, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    return null;
                }
                if (m == null) {
                    return null;
                }
                if (m.type == type) {
                    return m;
                }
            }
        }

        boolean noFrameBatch(int waitMs) {
            long end = System.currentTimeMillis() + waitMs;
            while (true) {
                long remain = end - System.currentTimeMillis();
                if (remain <= 0) {
                    return true;
                }
                Msg m;
                try {
                    m = inbox.poll(remain, TimeUnit.MILLISECONDS);
                } catch (InterruptedException e) {
                    return true;
                }
                if (m == null) {
                    return true;
                }
                if (m.type == Protocol.FRAME_BATCH) {
                    return false;
                }
            }
        }

        boolean closedNow(int waitMs) {
            long end = System.currentTimeMillis() + waitMs;
            while (System.currentTimeMillis() < end) {
                if (closedFlag) {
                    return true;
                }
                try {
                    Thread.sleep(5);
                } catch (InterruptedException e) {
                    return true;
                }
            }
            return closedFlag;
        }

        public void close() {
            try {
                ws.closeBlocking();
            } catch (Exception ignored) {
                // ignore
            }
        }
    }

    static final class WsClient extends WebSocketClient {
        private final BlockingQueue<Msg> inbox;
        private final Conn owner;

        WsClient(URI uri, BlockingQueue<Msg> inbox, Conn owner) {
            super(uri);
            this.inbox = inbox;
            this.owner = owner;
        }

        @Override
        public void onOpen(ServerHandshake handshake) {
        }

        @Override
        public void onMessage(String message) {
        }

        @Override
        public void onMessage(ByteBuffer bytes) {
            try {
                inbox.add(parse(bytes));
            } catch (Exception ignored) {
                // ignore parse failure
            }
        }

        @Override
        public void onClose(int code, String reason, boolean remote) {
            owner.closedFlag = true;
        }

        @Override
        public void onError(Exception ex) {
        }
    }

    static final class Scn {
        Conn a;
        Conn b;
        int rid;
    }

    static Conn hello(int cv) throws IOException {
        Conn c = new Conn();
        c.send(Protocol.HELLO, 0, o -> o.writeInt(cv));
        return c;
    }

    static Scn playing() throws IOException {
        Scn sc = new Scn();
        sc.a = hello(Protocol.VERSION);
        sc.b = hello(Protocol.VERSION);
        sc.a.until(Protocol.WELCOME, 3000);
        sc.b.until(Protocol.WELCOME, 3000);
        sc.a.send(Protocol.CREATE_ROOM, 0, null);
        Msg rc = sc.a.until(Protocol.ROOM_CREATED, 3000);
        sc.rid = rc.roomId;
        final int rid = sc.rid;
        sc.b.send(Protocol.JOIN_ROOM, 0, o -> o.writeInt(rid));
        sc.a.send(Protocol.REQUEST_SEAT, rid, o -> o.writeByte(1));
        sc.b.send(Protocol.REQUEST_SEAT, rid, o -> o.writeByte(2));
        sc.a.send(Protocol.READY, rid, o -> o.writeByte(1));
        sc.b.send(Protocol.READY, rid, o -> o.writeByte(1));
        sc.a.until(Protocol.GAME_START, 3000);
        sc.b.until(Protocol.GAME_START, 3000);
        return sc;
    }

    static void inputBatch(Conn c, int seat, int start, int[] bits) throws IOException {
        final int n = bits.length;
        c.send(Protocol.INPUT_BATCH, 0, o -> {
            o.writeInt(start);
            o.writeInt(n);
            for (int i = 0; i < n; i++) {
                if (seat == 1) {
                    o.writeByte(bits[i]);
                    o.writeByte(0);
                } else {
                    o.writeByte(0);
                    o.writeByte(bits[i]);
                }
            }
        });
    }

    static boolean test1_normal() throws IOException {
        Scn sc = playing();
        try {
            int n = 20;
            int[] pa = new int[n];
            int[] pb = new int[n];
            for (int i = 0; i < n; i++) {
                pa[i] = (i % 8 == 0) ? (128 | 1) : 128;
                pb[i] = (i % 5 == 0) ? (16 | 2) : 0;
            }
            inputBatch(sc.a, 1, 0, pa);
            inputBatch(sc.b, 2, 0, pb);
            Msg fa = sc.a.until(Protocol.FRAME_BATCH, 3000);
            Msg fb = sc.b.until(Protocol.FRAME_BATCH, 3000);
            boolean ok = fa != null && fb != null && fa.startFrame == 0 && fa.count == n;
            int mm = 0;
            if (ok) {
                for (int i = 0; i < n; i++) {
                    if (fa.p1[i] != pa[i] || fa.p2[i] != pb[i]) {
                        mm++;
                    }
                }
            }
            int[] pa2 = new int[10];
            int[] pb2 = new int[10];
            for (int i = 0; i < 10; i++) {
                pa2[i] = 64;
                pb2[i] = 32;
            }
            inputBatch(sc.a, 1, n, pa2);
            inputBatch(sc.b, 2, n, pb2);
            Msg f2 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean ok2 = f2 != null && f2.startFrame == n && f2.count == 10;
            System.out.println("  [T1] batch0 start=" + (fa == null ? -1 : fa.startFrame)
                    + " count=" + (fa == null ? -1 : fa.count) + " mismatch=" + mm
                    + " | batch1 start=" + (f2 == null ? -1 : f2.startFrame)
                    + " count=" + (f2 == null ? -1 : f2.count));
            return ok && mm == 0 && ok2;
        } finally {
            sc.a.close();
            sc.b.close();
        }
    }

    static boolean test2_duplicate() throws IOException {
        Scn sc = playing();
        try {
            int n = 10;
            int[] pa = new int[n];
            int[] pb = new int[n];
            for (int i = 0; i < n; i++) {
                pa[i] = 128;
                pb[i] = 16;
            }
            inputBatch(sc.a, 1, 0, pa);
            inputBatch(sc.b, 2, 0, pb);
            Msg f1 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean got1 = f1 != null && f1.startFrame == 0 && f1.count == n;
            inputBatch(sc.a, 1, 0, pa);
            inputBatch(sc.b, 2, 0, pb);
            boolean none = sc.a.noFrameBatch(800);
            int[] pa2 = new int[5];
            int[] pb2 = new int[5];
            for (int i = 0; i < 5; i++) {
                pa2[i] = 1;
                pb2[i] = 2;
            }
            inputBatch(sc.a, 1, n, pa2);
            inputBatch(sc.b, 2, n, pb2);
            Msg f2 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean ok2 = f2 != null && f2.startFrame == n && f2.count == 5;
            System.out.println("  [T2] first=" + got1 + " dupNoBatch=" + none
                    + " next start=" + (f2 == null ? -1 : f2.startFrame));
            return got1 && none && ok2;
        } finally {
            sc.a.close();
            sc.b.close();
        }
    }

    static boolean test3_outOfOrder() throws IOException {
        Scn sc = playing();
        try {
            int[] p = new int[10];
            for (int i = 0; i < 10; i++) {
                p[i] = 128;
            }
            int[] q = new int[10];
            for (int i = 0; i < 10; i++) {
                q[i] = 16;
            }
            inputBatch(sc.a, 1, 10, p);
            inputBatch(sc.b, 2, 0, q);
            boolean none = sc.a.noFrameBatch(800);
            inputBatch(sc.a, 1, 0, p);
            Msg f1 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean ok1 = f1 != null && f1.startFrame == 0 && f1.count == 10;
            inputBatch(sc.b, 2, 10, q);
            Msg f2 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean ok2 = f2 != null && f2.startFrame == 10 && f2.count == 10;
            System.out.println("  [T3] gapBlocked=" + none + " first start="
                    + (f1 == null ? -1 : f1.startFrame) + " second start=" + (f2 == null ? -1 : f2.startFrame));
            return none && ok1 && ok2;
        } finally {
            sc.a.close();
            sc.b.close();
        }
    }

    static boolean test4_conflict() throws IOException {
        Scn sc = playing();
        try {
            int n = 5;
            int[] orig = new int[n];
            int[] diff = new int[n];
            int[] pb = new int[n];
            for (int i = 0; i < n; i++) {
                orig[i] = 128;
                diff[i] = 64;
                pb[i] = 16;
            }
            inputBatch(sc.a, 1, 0, orig);
            inputBatch(sc.a, 1, 0, diff);
            Msg e = sc.a.until(Protocol.SYNC_ERROR, 2000);
            boolean conflictErr = e != null && e.code == Protocol.ERR_CONFLICT_INPUT;
            inputBatch(sc.b, 2, 0, pb);
            Msg f = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean origKept = f != null && f.startFrame == 0 && f.count == n;
            if (origKept) {
                for (int i = 0; i < n; i++) {
                    if (f.p1[i] != orig[i]) {
                        origKept = false;
                    }
                }
            }
            System.out.println("  [T4] conflictErr(30)=" + conflictErr + " originalKept=" + origKept);
            return conflictErr && origKept;
        } finally {
            sc.a.close();
            sc.b.close();
        }
    }

    static boolean test5_missing() throws IOException {
        Scn sc = playing();
        try {
            int[] a10 = new int[10];
            for (int i = 0; i < 10; i++) {
                a10[i] = 128;
            }
            int[] bLow = new int[5];
            for (int i = 0; i < 5; i++) {
                bLow[i] = 16;
            }
            int[] bHigh = new int[4];
            for (int i = 0; i < 4; i++) {
                bHigh[i] = 16;
            }
            inputBatch(sc.a, 1, 0, a10);
            inputBatch(sc.b, 2, 0, bLow);
            inputBatch(sc.b, 2, 6, bHigh);
            Msg f1 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean ok1 = f1 != null && f1.startFrame == 0 && f1.count == 5;
            boolean blocked = sc.a.noFrameBatch(800);
            inputBatch(sc.b, 2, 5, new int[]{16});
            Msg f2 = sc.a.until(Protocol.FRAME_BATCH, 3000);
            boolean ok2 = f2 != null && f2.startFrame == 5 && f2.count == 5;
            System.out.println("  [T5] first(0..4)=" + ok1 + " blockedAtGap=" + blocked
                    + " afterFill start=" + (f2 == null ? -1 : f2.startFrame) + " count=" + (f2 == null ? -1 : f2.count));
            return ok1 && blocked && ok2;
        } finally {
            sc.a.close();
            sc.b.close();
        }
    }

    static boolean test6_illegal() throws IOException {
        boolean r = true;
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> { o.writeInt(0); o.writeInt(0); });
            Msg e = c.until(Protocol.SYNC_ERROR, 2000);
            boolean ok = e != null && e.code == Protocol.ERR_BAD_COUNT && c.closedNow(1500);
            System.out.println("  [T6a] count=0 code=" + (e == null ? -1 : e.code) + " closed=" + ok);
            r &= ok;
            c.close();
        }
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> { o.writeInt(0); o.writeInt(61); });
            Msg e = c.until(Protocol.SYNC_ERROR, 2000);
            boolean ok = e != null && e.code == Protocol.ERR_BAD_COUNT && c.closedNow(1500);
            System.out.println("  [T6b] count=61 code=" + (e == null ? -1 : e.code) + " closed=" + ok);
            r &= ok;
            c.close();
        }
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> { o.writeInt(-5); o.writeInt(10); });
            Msg e = c.until(Protocol.SYNC_ERROR, 2000);
            boolean ok = e != null && e.code == Protocol.ERR_BAD_RANGE && c.closedNow(1500);
            System.out.println("  [T6c] start=-5 code=" + (e == null ? -1 : e.code) + " closed=" + ok);
            r &= ok;
            c.close();
        }
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> { o.writeInt(Integer.MAX_VALUE - 4); o.writeInt(10); });
            Msg e = c.until(Protocol.SYNC_ERROR, 2000);
            boolean ok = e != null && e.code == Protocol.ERR_BAD_RANGE && c.closedNow(1500);
            System.out.println("  [T6d] overflow code=" + (e == null ? -1 : e.code) + " closed=" + ok);
            r &= ok;
            c.close();
        }
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> { o.writeInt(0); o.writeInt(1); o.writeByte(0xFF); o.writeByte(0xFF); });
            c.send(Protocol.PING, 0, o -> o.writeLong(123L));
            Msg pong = c.until(Protocol.PONG, 2000);
            boolean ok = pong != null;
            System.out.println("  [T6e] 0xFF accepted alive=" + ok);
            r &= ok;
            c.close();
        }
        return r;
    }

    static boolean test7_frameBoundary() throws IOException {
        boolean r = true;
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> { o.writeInt(Integer.MAX_VALUE - 4); o.writeInt(5); });
            Msg e = c.until(Protocol.SYNC_ERROR, 2000);
            boolean ok = e != null && e.code == Protocol.ERR_BAD_RANGE && c.closedNow(1500);
            System.out.println("  [T7a] MAX-4+5 code=" + (e == null ? -1 : e.code) + " closed=" + ok);
            r &= ok;
            c.close();
        }
        {
            Conn c = hello(Protocol.VERSION);
            c.until(Protocol.WELCOME, 2000);
            c.send(Protocol.INPUT_BATCH, 0, o -> {
                o.writeInt(Integer.MAX_VALUE - 10);
                o.writeInt(5);
                for (int i = 0; i < 5; i++) {
                    o.writeByte(1);
                    o.writeByte(2);
                }
            });
            c.send(Protocol.PING, 0, o -> o.writeLong(7L));
            Msg pong = c.until(Protocol.PONG, 2000);
            boolean ok = pong != null;
            System.out.println("  [T7b] MAX-10+5 alive=" + ok);
            r &= ok;
            c.close();
        }
        return r;
    }

    static boolean test8_version() throws IOException {
        boolean r = true;
        {
            Conn c = new Conn();
            c.headerVer = 1;
            c.send(Protocol.HELLO, 0, o -> o.writeInt(1));
            Msg e = c.until(Protocol.SYNC_ERROR, 2000);
            boolean ok = e != null && e.code == Protocol.ERR_VERSION && c.closedNow(1500);
            System.out.println("  [T8a] v1 client code=" + (e == null ? -1 : e.code) + " closed=" + ok);
            r &= ok;
            c.close();
        }
        {
            Conn c = hello(Protocol.VERSION);
            Msg w = c.until(Protocol.WELCOME, 2000);
            boolean ok = w != null && w.serverVersion == Protocol.VERSION;
            System.out.println("  [T8b] v2 WELCOME srv=" + (w == null ? -1 : w.serverVersion));
            r &= ok;
            c.close();
        }
        return r;
    }

    static boolean hubHealthyCheck() throws IOException {
        Conn c = hello(Protocol.VERSION);
        Msg w = c.until(Protocol.WELCOME, 2000);
        c.send(Protocol.CREATE_ROOM, 0, null);
        Msg rc = c.until(Protocol.ROOM_CREATED, 2000);
        boolean ok = w != null && rc != null;
        c.close();
        System.out.println("  [HEALTH] fresh connect+create room ok=" + ok);
        return ok;
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0) {
            host = args[0];
        }
        if (args.length > 1) {
            port = Integer.parseInt(args[1]);
        }
        System.out.println("== Hub v2 TestClient suite (ws) ==");
        boolean[] res = new boolean[8];
        res[0] = safe("T1 normal continuous", TestClient::test1_normal);
        res[1] = safe("T2 duplicate batch", TestClient::test2_duplicate);
        res[2] = safe("T3 out-of-order", TestClient::test3_outOfOrder);
        res[3] = safe("T4 conflict input", TestClient::test4_conflict);
        res[4] = safe("T5 missing frame", TestClient::test5_missing);
        res[5] = safe("T6 illegal batch", TestClient::test6_illegal);
        res[6] = safe("T7 frame boundary", TestClient::test7_frameBoundary);
        res[7] = safe("T8 version compat", TestClient::test8_version);
        boolean health = safe("HEALTH hub alive", TestClient::hubHealthyCheck);
        int pass = 0;
        for (boolean b : res) {
            if (b) {
                pass++;
            }
        }
        System.out.println("== SUMMARY: " + pass + "/8 tests passed, hubHealthy=" + health + " ==");
        System.out.println((pass == 8 && health) ? "ALL_PASS" : "SOME_FAIL");
        System.exit((pass == 8 && health) ? 0 : 1);
    }

    interface TestFn {
        boolean run() throws IOException;
    }

    static boolean safe(String name, TestFn fn) {
        try {
            boolean ok = fn.run();
            System.out.println((ok ? "PASS " : "FAIL ") + name);
            return ok;
        } catch (Exception e) {
            System.out.println("FAIL " + name + " (exception: " + e + ")");
            return false;
        }
    }
}
