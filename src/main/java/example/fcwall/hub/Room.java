package example.fcwall.hub;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * 房间 v2：两操作席位 + 观战；连续批量提交（不等逐帧 ACK）。
 * 帧号：lastCommittedFrame(-1 起) / nextCommitFrame=last+1 / GAME_START startFrame=0。
 * P4-C：游戏进行中拒绝新观战加入（明确 SYNC_ERROR 并移除该成员，不影响现有玩家）。
 */
public final class Room {
    private final int roomId;
    private final int protocolVersion;
    private final List<PlayerConn> members = new ArrayList<>();
    private PlayerConn seat1;
    private PlayerConn seat2;
    private final Set<PlayerConn> watchers = new HashSet<>();
    private final Map<PlayerConn, Boolean> readyMap = new HashMap<>();

    private int state = Protocol.ROOM_LOBBY;
    private int lastCommittedFrame = -1;
    private int nextCommitFrame = 0;
    private final Map<Integer, TreeMap<Integer, int[]>> pending = new HashMap<>();

    public Room(int roomId, int protocolVersion) {
        this.roomId = roomId;
        this.protocolVersion = protocolVersion;
    }

    public int getRoomId() {
        return roomId;
    }

    public int getProtocolVersion() {
        return protocolVersion;
    }

    public synchronized void addMember(PlayerConn pc) {
        if (!members.contains(pc)) {
            members.add(pc);
        }
    }

    public synchronized void removeMember(PlayerConn pc) {
        boolean wasSeat = (pc == seat1 || pc == seat2);
        members.remove(pc);
        watchers.remove(pc);
        readyMap.remove(pc);
        if (pc == seat1) {
            seat1 = null;
        }
        if (pc == seat2) {
            seat2 = null;
        }
        pc.seat = 0;
        pc.watcher = false;
        pc.roomId = 0;
        if (state == Protocol.ROOM_PLAYING && wasSeat) {
            stop();
        } else {
            broadcastState();
        }
    }

    public synchronized void requestSeat(PlayerConn pc, int seat) {
        if (state == Protocol.ROOM_PLAYING) {
            err(pc, Protocol.ERR_SEAT_TAKEN, "game running");
            return;
        }
        addMember(pc);
        if (seat == 1) {
            if (seat1 != null && seat1 != pc) {
                err(pc, Protocol.ERR_SEAT_TAKEN, "seat1 taken");
                return;
            }
            if (seat2 == pc) {
                seat2 = null;
            }
            seat1 = pc;
            pc.seat = 1;
        } else if (seat == 2) {
            if (seat2 != null && seat2 != pc) {
                err(pc, Protocol.ERR_SEAT_TAKEN, "seat2 taken");
                return;
            }
            if (seat1 == pc) {
                seat1 = null;
            }
            seat2 = pc;
            pc.seat = 2;
        } else {
            err(pc, Protocol.ERR_BAD_SEAT, "bad seat");
            return;
        }
        pc.watcher = false;
        watchers.remove(pc);
        final int s = seat;
        pc.send(Protocol.SEAT_ASSIGNED, roomId, o -> o.writeByte(s));
        broadcastState();
    }

    public synchronized void watch(PlayerConn pc) {
        if (state == Protocol.ROOM_PLAYING) {
            err(pc, Protocol.ERR_WATCH_LATE, "cannot watch mid-game");
            removeMember(pc);
            return;
        }
        addMember(pc);
        if (pc == seat1) {
            seat1 = null;
        }
        if (pc == seat2) {
            seat2 = null;
        }
        pc.seat = 0;
        pc.watcher = true;
        watchers.add(pc);
        broadcastState();
    }

    public synchronized void setReady(PlayerConn pc, boolean b) {
        addMember(pc);
        readyMap.put(pc, b);
        broadcastState();
        maybeStart();
    }

    private void maybeStart() {
        if (state != Protocol.ROOM_LOBBY || seat1 == null || seat2 == null) {
            return;
        }
        if (Boolean.TRUE.equals(readyMap.get(seat1)) && Boolean.TRUE.equals(readyMap.get(seat2))) {
            state = Protocol.ROOM_PLAYING;
            lastCommittedFrame = -1;
            nextCommitFrame = 0;
            pending.clear();
            broadcastAll(Protocol.GAME_START, o -> o.writeInt(0));
        }
    }

    public synchronized void onInputBatch(PlayerConn pc, int startFrame, int count, int[] p1, int[] p2) {
        if (state != Protocol.ROOM_PLAYING) {
            return;
        }
        int seat = pc.seat;
        if (seat != 1 && seat != 2) {
            return;
        }
        TreeMap<Integer, int[]> q = pending.computeIfAbsent(seat, k -> new TreeMap<>());
        for (int k = 0; k < count; k++) {
            int f = startFrame + k;
            HubPerfStats.inputArrival(seat, f);
            if (f <= lastCommittedFrame) {
                continue;
            }
            int b1 = p1[k] & 0xFF;
            int b2 = p2[k] & 0xFF;
            int[] prev = q.get(f);
            if (prev == null) {
                q.put(f, new int[]{b1, b2});
            } else if (prev[0] != b1 || prev[1] != b2) {
                err(pc, Protocol.ERR_CONFLICT_INPUT, "conflicting input for frame " + f);
            }
        }
        tryCommit();
    }

    private void tryCommit() {
        if (state != Protocol.ROOM_PLAYING) {
            return;
        }
        while (true) {
            long roundStart = System.nanoTime();
            TreeMap<Integer, int[]> q1 = pending.get(1);
            TreeMap<Integer, int[]> q2 = pending.get(2);
            if (q1 == null || q2 == null) {
                return;
            }
            int start = nextCommitFrame;
            if (!q1.containsKey(start) || !q2.containsKey(start)) {
                return;
            }
            int n = 0;
            while (n < Protocol.MAX_BATCH && q1.containsKey(start + n) && q2.containsKey(start + n)) {
                n++;
            }
            final int f0 = start;
            final int cnt = n;
            final int[] bp1 = new int[n];
            final int[] bp2 = new int[n];
            for (int i = 0; i < n; i++) {
                int f = start + i;
                bp1[i] = q1.get(f)[0] & 0xFF;
                bp2[i] = q2.get(f)[1] & 0xFF;
            }
            broadcastAll(Protocol.FRAME_BATCH, o -> {
                o.writeInt(f0);
                o.writeInt(cnt);
                for (int i = 0; i < cnt; i++) {
                    o.writeByte(bp1[i]);
                    o.writeByte(bp2[i]);
                }
            });
            long now = System.nanoTime();
            HubPerfStats.onCommit(start, n, now);
            HubPerfStats.onCommitNs(now - roundStart);
            for (int i = 0; i < n; i++) {
                q1.remove(start + i);
                q2.remove(start + i);
            }
            lastCommittedFrame += n;
            nextCommitFrame += n;
        }
    }

    private void stop() {
        if (state == Protocol.ROOM_STOPPED) {
            return;
        }
        state = Protocol.ROOM_STOPPED;
        broadcastAll(Protocol.GAME_STOP, o -> { });
        broadcastState();
    }

    public synchronized void onDisconnect(PlayerConn pc) {
        removeMember(pc);
    }

    public synchronized void broadcastState() {
        for (PlayerConn m : new ArrayList<>(members)) {
            m.send(Protocol.ROOM_STATE, roomId, o -> {
                o.writeInt(roomId);
                o.writeByte(state);
                o.writeInt(members.size());
                for (PlayerConn x : members) {
                    o.writeInt(x.sessionId);
                    o.writeByte(x.seat);
                    o.writeByte(x.watcher ? 1 : 0);
                    o.writeByte(Boolean.TRUE.equals(readyMap.get(x)) ? 1 : 0);
                }
            });
        }
    }

    private void broadcastAll(int type, PlayerConn.PayloadWriter w) {
        for (PlayerConn m : new ArrayList<>(members)) {
            m.send(type, roomId, w);
        }
    }

    private void err(PlayerConn pc, int code, String msg) {
        pc.send(Protocol.SYNC_ERROR, roomId, o -> {
            o.writeInt(code);
            o.writeUTF(msg);
        });
    }
}
