package minired;

import java.nio.file.Path;

/** Phase 4: Entry point. Usage: java -jar mini-redis.jar [port] [snapshotFile] */
public final class Main {
    public static void main(String[] args) throws Exception {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : 6380; // 6380 avoids clashing with real Redis
        Path file = Path.of(args.length > 1 ? args[1] : "dump.mrdb");
        RespServer server = new RespServer(port, new Store(), file);
        Runtime.getRuntime().addShutdownHook(new Thread(server::close, "minired-shutdown")); // Ctrl+C saves data
        server.start();
        Thread.currentThread().join(); // keep the JVM alive
    }
}
