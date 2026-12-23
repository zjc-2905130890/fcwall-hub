package example.fcwall.hub;

import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLongArray;

/**
 * Hub 端只读性能埋点：不改变协议/队列策略/发送行为，仅统计并每 10s 输出。
 * 覆盖：两席位输入到达差、tryCommit 等待、裁定耗时、FRAME_BATCH 入队耗时、socket write/flush 耗时、发送队列深度、GC 增量。
 */
public final class HubPerfStats {
    private static final int MAX_MS = 4000;
    private static final AtomicLongArray INPUT_GAP = new AtomicLongArray(MAX_MS + 1);
    private static final AtomicLongArray WAIT_COMMIT = new AtomicLongArray(MAX_MS + 1);
    private static final AtomicLongArray COMMIT_NS = new AtomicLongArray(MAX_MS + 1);
    private static final AtomicLongArray ENQ_NS = new AtomicLongArray(MAX_MS + 1);
    private static final AtomicLongArray WRITE_NS = new AtomicLongArray(MAX_MS + 1);
    private static final AtomicLongArray QDEPTH = new AtomicLongArray(4096);

    private static final ConcurrentHashMap<Integer, long[]> ARRIVAL = new ConcurrentHashMap<>();
    private static volatile long lastReport = System.nanoTime();
    private static long lastGcCount = 0L;
    private static long lastGcTime = 0L;

    private HubPerfStats() {
    }

    private static void add(AtomicLongArray h, long ns) {
        int ms = (int) (ns / 1_000_000L);
        if (ms < 0) {
            ms = 0;
        }
        if (ms > MAX_MS) {
            ms = MAX_MS;
        }
        h.incrementAndGet(ms);
    }

    public static void inputArrival(int seat, int frame) {
        long now = System.nanoTime();
        long[] a = ARRIVAL.computeIfAbsent(frame, k -> new long[]{0L, 0L});
        synchronized (a) {
            if (seat == 1) {
                a[0] = now;
            } else if (seat == 2) {
                a[1] = now;
            }
        }
        if (ARRIVAL.size() > 200000) {
            ARRIVAL.clear();
        }
    }

    /** 提交一段帧时调用：now 为裁定提交时刻，统计两路到达差与“等待另一席位”时长。 */
    public static void onCommit(int startFrame, int count, long now) {
        for (int i = 0; i < count; i++) {
            long[] a = ARRIVAL.remove(startFrame + i);
            if (a == null) {
                continue;
            }
            long t1;
            long t2;
            synchronized (a) {
                t1 = a[0];
                t2 = a[1];
            }
            if (t1 == 0L || t2 == 0L) {
                continue;
            }
            add(INPUT_GAP, Math.abs(t1 - t2));
            long wait = now - Math.min(t1, t2);
            add(WAIT_COMMIT, Math.max(0L, wait));
        }
    }

    public static void onCommitNs(long ns) {
        add(COMMIT_NS, ns);
    }

    public static void onEnqueue(long ns) {
        add(ENQ_NS, ns);
    }

    public static void onWriteFlush(long ns) {
        add(WRITE_NS, ns);
    }

    public static void onQueueDepth(int depth) {
        QDEPTH.incrementAndGet(Math.max(0, Math.min(depth, 4095)));
    }

    public static synchronized void maybeReport() {
        long now = System.nanoTime();
        if (now - lastReport < 10_000_000_000L) {
            return;
        }
        lastReport = now;
        long gcCnt = 0L;
        long gcMs = 0L;
        List<GarbageCollectorMXBean> beans = ManagementFactory.getGarbageCollectorMXBeans();
        for (GarbageCollectorMXBean b : beans) {
            if (b.getCollectionCount() > 0) {
                gcCnt += b.getCollectionCount();
                gcMs += b.getCollectionTime();
            }
        }
        long dCnt = gcCnt - lastGcCount;
        long dMs = gcMs - lastGcTime;
        lastGcCount = gcCnt;
        lastGcTime = gcMs;
        StringBuilder sb = new StringBuilder("[FCWall-Hub][perf]");
        sb.append(" gcCount=").append(dCnt).append(" gcMs=").append(dMs);
        sb.append(" | inputGap ").append(fmt(INPUT_GAP));
        sb.append(" | waitToCommit ").append(fmt(WAIT_COMMIT));
        sb.append(" | commit ").append(fmt(COMMIT_NS));
        sb.append(" | enqueue ").append(fmt(ENQ_NS));
        sb.append(" | writeFlush ").append(fmt(WRITE_NS));
        sb.append(" | sendQDepth ").append(fmt(QDEPTH));
        System.out.println(sb.toString());
        AtomicLongArray[] all = {INPUT_GAP, WAIT_COMMIT, COMMIT_NS, ENQ_NS, WRITE_NS, QDEPTH};
        for (AtomicLongArray h : all) {
            for (int i = 0; i < h.length(); i++) {
                h.set(i, 0);
            }
        }
    }

    public static void startReporter() {
        Thread t = new Thread(() -> {
            while (true) {
                try {
                    Thread.sleep(2000L);
                } catch (InterruptedException e) {
                    return;
                }
                maybeReport();
            }
        }, "hub-perf");
        t.setDaemon(true);
        t.start();
    }

    private static String fmt(AtomicLongArray h) {
        long cnt = 0L;
        long total = 0L;
        int max = 0;
        for (int i = 0; i < h.length(); i++) {
            long c = h.get(i);
            if (c != 0L) {
                cnt += c;
                total += c * i;
                max = i;
            }
        }
        if (cnt == 0L) {
            return "avg=0/p50=0/p95=0/p99=0/max=0(n=0)";
        }
        long avg = total / cnt;
        return "avg=" + avg + "/p50=" + perc(h, cnt, 0.50) + "/p95=" + perc(h, cnt, 0.95)
                + "/p99=" + perc(h, cnt, 0.99) + "/max=" + max + "(n=" + cnt + ")";
    }

    private static long perc(AtomicLongArray h, long cnt, double q) {
        long target = (long) Math.ceil(cnt * q);
        long acc = 0L;
        for (int i = 0; i < h.length(); i++) {
            acc += h.get(i);
            if (acc >= target) {
                return i;
            }
        }
        return h.length() - 1;
    }
}