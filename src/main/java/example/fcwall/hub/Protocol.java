package example.fcwall.hub;

/** 中枢二进制协议常量（v2）。头部：magic(int)+version(byte)+type(int)+seq(int)+roomId(int)。大端。 */
public final class Protocol {
    public static final int MAGIC = 0x46574842; // 'FWHB'
    public static final byte VERSION = 2;
    public static final int MAX_BATCH = 60;

    // C2S
    public static final int HELLO = 0x01;
    public static final int CREATE_ROOM = 0x10;
    public static final int JOIN_ROOM = 0x11;
    public static final int LEAVE_ROOM = 0x12;
    public static final int REQUEST_SEAT = 0x13;
    public static final int WATCH = 0x14;
    public static final int READY = 0x15;
    public static final int INPUT = 0x17;
    public static final int FRAME_ACK = 0x18;
    public static final int PING = 0x20;
    public static final int INPUT_BATCH = 0x30;

    // S2C
    public static final int WELCOME = 0x81;
    public static final int ROOM_CREATED = 0x90;
    public static final int ROOM_STATE = 0x91;
    public static final int SEAT_ASSIGNED = 0x94;
    public static final int GAME_START = 0x98;
    public static final int FRAME_INPUTS = 0x99;
    public static final int FRAME_COMMIT = 0x9A;
    public static final int GAME_STOP = 0x9C;
    public static final int SYNC_ERROR = 0x9D;
    public static final int PONG = 0xA0;
    public static final int FRAME_BATCH = 0xA1;
    public static final int FRAME_STATUS = 0xA2;

    // 房间状态
    public static final int ROOM_LOBBY = 0;
    public static final int ROOM_PLAYING = 1;
    public static final int ROOM_STOPPED = 2;

    // 错误码
    public static final int ERR_VERSION = 1;
    public static final int ERR_NO_ROOM = 10;
    public static final int ERR_NOT_IN_ROOM = 11;
    public static final int ERR_SEAT_TAKEN = 21;
    public static final int ERR_BAD_SEAT = 22;
    public static final int ERR_CONFLICT_INPUT = 30;
    public static final int ERR_BAD_COUNT = 32;
    public static final int ERR_BAD_RANGE = 33;
    public static final int ERR_WATCH_LATE = 40; // 游戏进行中拒绝观战加入

    private Protocol() {
    }
}
