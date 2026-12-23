package example.fcwall.hub;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

/** 房间管理（v2）：创建时锁定协议版本；转发批量输入。 */
public final class RoomManager {
    private final Map<Integer, Room> rooms = new HashMap<>();
    private final AtomicInteger roomSeq = new AtomicInteger(100);

    public synchronized void createRoom(PlayerConn pc) {
        int rid = roomSeq.incrementAndGet();
        Room room = new Room(rid, pc.protocolVersion);
        rooms.put(rid, room);
        pc.roomId = rid;
        room.addMember(pc);
        pc.send(Protocol.ROOM_CREATED, rid, o -> o.writeInt(rid));
        room.broadcastState();
    }

    public synchronized void joinRoom(PlayerConn pc, int rid) {
        Room room = rooms.get(rid);
        if (room == null) {
            sendErr(pc, Protocol.ERR_NO_ROOM, "no such room");
            return;
        }
        if (room.getProtocolVersion() != pc.protocolVersion) {
            sendErr(pc, Protocol.ERR_VERSION, "room protocol version mismatch");
            return;
        }
        pc.roomId = rid;
        room.addMember(pc);
        room.broadcastState();
    }

    public synchronized void leaveRoom(PlayerConn pc) {
        Room room = roomOf(pc);
        if (room != null) {
            room.removeMember(pc);
        }
    }

    public synchronized void requestSeat(PlayerConn pc, int seat) {
        Room room = requireRoom(pc);
        if (room != null) {
            room.requestSeat(pc, seat);
        }
    }

    public synchronized void watch(PlayerConn pc) {
        Room room = requireRoom(pc);
        if (room != null) {
            room.watch(pc);
        }
    }

    public synchronized void ready(PlayerConn pc, boolean b) {
        Room room = requireRoom(pc);
        if (room != null) {
            room.setReady(pc, b);
        }
    }

    public synchronized void inputBatch(PlayerConn pc, int startFrame, int count, int[] p1, int[] p2) {
        Room room = requireRoom(pc);
        if (room != null) {
            room.onInputBatch(pc, startFrame, count, p1, p2);
        }
    }

    public synchronized void onDisconnect(PlayerConn pc) {
        Room room = roomOf(pc);
        if (room != null) {
            room.onDisconnect(pc);
        }
    }

    private Room roomOf(PlayerConn pc) {
        return pc.roomId == 0 ? null : rooms.get(pc.roomId);
    }

    private Room requireRoom(PlayerConn pc) {
        Room room = roomOf(pc);
        if (room == null) {
            sendErr(pc, Protocol.ERR_NOT_IN_ROOM, "not in room");
        }
        return room;
    }

    private void sendErr(PlayerConn pc, int code, String msg) {
        pc.send(Protocol.SYNC_ERROR, pc.roomId, o -> {
            o.writeInt(code);
            o.writeUTF(msg);
        });
    }
}
