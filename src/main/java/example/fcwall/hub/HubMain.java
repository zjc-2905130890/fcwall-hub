package example.fcwall.hub;

/** 中枢启动入口（WebSocket），"端口 地址" 可用前两个参数覆盖：默认 40050 127.0.0.1。 */
public final class HubMain {
    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 40050;
        if (args.length > 0) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException ignored) {
                // 使用默认端口
            }
        }
        if (args.length > 1) {
            host = args[1];
        }
        HubPerfStats.startReporter();
        new HubServer(host, port).start();
    }
}
