package minired;

import java.io.*;
import java.net.ProtocolException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Pattern;

/** Phase 3: TCP server speaking RESP, so the real redis-cli can talk to it. */
public final class RespServer implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger("minired");
    private static final int MAX_LINE = 64 * 1024, MAX_ARGS = 1024, MAX_BULK = 1 << 20;
    private static final byte[] CRLF = {'\r', '\n'};

    private final int port;
    private final Store store;
    private final Path snapshotFile;
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "minired-scheduler");
        t.setDaemon(true);
        return t;
    });
    private final ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor(); // one cheap thread per client
    private volatile ServerSocket server;
    private volatile boolean running;

    public RespServer(int port, Store store, Path snapshotFile) {
        this.port = port;
        this.store = store;
        this.snapshotFile = snapshotFile;
    }

    // Phase 3.1: Lifecycle
    public void start() throws IOException {
        Persistence.load(store, snapshotFile);
        server = new ServerSocket(port);
        running = true;
        scheduler.scheduleWithFixedDelay(store::sweep, 1, 1, TimeUnit.SECONDS);   // active expiry
        scheduler.scheduleWithFixedDelay(this::saveQuietly, 30, 30, TimeUnit.SECONDS); // autosave
        Thread.ofPlatform().name("minired-accept").start(this::acceptLoop);
        LOG.info("MiniRedis listening on port " + port());
    }

    public int port() { return server.getLocalPort(); } // useful when started with port 0

    @Override public void close() {
        if (!running) return;
        running = false;
        try { server.close(); } catch (IOException ignored) {}
        scheduler.shutdownNow();
        clients.shutdownNow();
        saveQuietly(); // final snapshot
    }

    private void saveQuietly() {
        try { Persistence.save(store, snapshotFile); }
        catch (IOException e) { LOG.log(Level.WARNING, "Snapshot failed", e); }
    }

    // Phase 3.2: Accept loop and per-client loop
    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                clients.submit(() -> serve(s));
            } catch (IOException e) {
                if (running) LOG.log(Level.WARNING, "Accept failed", e);
            }
        }
    }

    private void serve(Socket socket) {
        try (socket;
             InputStream in = new BufferedInputStream(socket.getInputStream());
             OutputStream out = new BufferedOutputStream(socket.getOutputStream())) {
            socket.setTcpNoDelay(true);
            socket.setSoTimeout(300_000); // drop idle clients after 5 minutes
            try {
                while (true) {
                    List<String> cmd = readCommand(in);
                    if (cmd == null) break;      // client closed
                    if (cmd.isEmpty()) continue; // blank line
                    boolean keepOpen = execute(cmd, out);
                    out.flush();
                    if (!keepOpen) break;
                }
            } catch (ProtocolException e) {      // malformed input: tell the client, then hang up
                error(out, "Protocol error: " + e.getMessage());
                out.flush();
            }
        } catch (IOException ignored) {
            // connection reset or timeout: nothing to recover
        }
    }

    // Phase 3.3: RESP request parsing (array of bulk strings, plus plain inline text for telnet)
    private static List<String> readCommand(InputStream in) throws IOException {
        String line = readLine(in);
        if (line == null) return null;
        if (line.isEmpty()) return List.of();
        if (line.charAt(0) != '*') return Arrays.asList(line.trim().split("\\s+"));
        int n = parseLen(line.substring(1));
        if (n < 0 || n > MAX_ARGS) throw new ProtocolException("invalid multibulk length");
        List<String> args = new ArrayList<>(n);
        for (int i = 0; i < n; i++) {
            String header = readLine(in);
            if (header == null) return null;
            if (header.isEmpty() || header.charAt(0) != '$') throw new ProtocolException("expected '$'");
            int len = parseLen(header.substring(1));
            if (len < 0 || len > MAX_BULK) throw new ProtocolException("invalid bulk length");
            byte[] data = in.readNBytes(len);
            if (data.length < len) return null;
            in.readNBytes(2); // trailing CRLF
            args.add(new String(data, StandardCharsets.UTF_8));
        }
        return args;
    }

    private static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream buf = new ByteArrayOutputStream();
        int b;
        while ((b = in.read()) != -1) {
            if (b == '\n') {
                byte[] a = buf.toByteArray();
                int n = a.length;
                if (n > 0 && a[n - 1] == '\r') n--;
                return new String(a, 0, n, StandardCharsets.UTF_8);
            }
            if (buf.size() > MAX_LINE) throw new ProtocolException("line too long");
            buf.write(b);
        }
        return null;
    }

    private static int parseLen(String s) throws ProtocolException {
        try { return Integer.parseInt(s.trim()); }
        catch (NumberFormatException e) { throw new ProtocolException("bad number"); }
    }

    // Phase 3.4: Command dispatch
    private boolean execute(List<String> c, OutputStream out) throws IOException {
        String name = c.get(0).toUpperCase(Locale.ROOT);
        try {
            switch (name) {
                case "PING" -> {
                    arity(c, 1, 2);
                    if (c.size() == 1) simple(out, "PONG"); else bulk(out, c.get(1));
                }
                case "SET" -> {
                    arity(c, 3, 5);
                    long ttl = 0;
                    if (c.size() == 5) {
                        long v = Long.parseLong(c.get(4));
                        if (v <= 0) throw new IllegalArgumentException("invalid expire time in 'set' command");
                        ttl = switch (c.get(3).toUpperCase(Locale.ROOT)) {
                            case "EX" -> Math.multiplyExact(v, 1000L);
                            case "PX" -> v;
                            default -> throw new IllegalArgumentException("syntax error");
                        };
                    } else if (c.size() == 4) throw new IllegalArgumentException("syntax error");
                    store.set(c.get(1), c.get(2), ttl);
                    simple(out, "OK");
                }
                case "GET" -> {
                    arity(c, 2, 2);
                    String v = store.get(c.get(1));
                    if (v == null) nullBulk(out); else bulk(out, v);
                }
                case "DEL" -> {
                    arity(c, 2, Integer.MAX_VALUE);
                    long n = c.subList(1, c.size()).stream().filter(store::delete).count();
                    integer(out, n);
                }
                case "EXISTS" -> {
                    arity(c, 2, Integer.MAX_VALUE);
                    integer(out, c.subList(1, c.size()).stream().filter(store::exists).count());
                }
                case "EXPIRE" -> {
                    arity(c, 3, 3);
                    long secs = Long.parseLong(c.get(2));
                    integer(out, store.expire(c.get(1), Math.multiplyExact(secs, 1000L)) ? 1 : 0);
                }
                case "TTL" -> {
                    arity(c, 2, 2);
                    long ms = store.ttlMillis(c.get(1));
                    integer(out, ms < 0 ? ms : (ms + 500) / 1000); // round to nearest second like Redis
                }
                case "INCR" -> { arity(c, 2, 2); integer(out, store.incr(c.get(1))); }
                case "KEYS" -> {
                    arity(c, 2, 2);
                    Pattern p = glob(c.get(1));
                    List<String> hits = store.keys().stream().filter(k -> p.matcher(k).matches()).sorted().toList();
                    out.write(("*" + hits.size()).getBytes(StandardCharsets.US_ASCII));
                    out.write(CRLF);
                    for (String k : hits) bulk(out, k);
                }
                case "DBSIZE" -> { arity(c, 1, 1); integer(out, store.keys().size()); }
                case "SAVE" -> { arity(c, 1, 1); Persistence.save(store, snapshotFile); simple(out, "OK"); }
                case "QUIT" -> { simple(out, "OK"); return false; }
                default -> error(out, "unknown command '" + c.get(0) + "'");
            }
        } catch (NumberFormatException e) {
            error(out, "value is not an integer or out of range");
        } catch (ArithmeticException e) {
            error(out, "increment or decrement would overflow");
        } catch (IllegalArgumentException e) {
            error(out, e.getMessage());
        }
        return true;
    }

    private static void arity(List<String> c, int min, int max) {
        if (c.size() < min || c.size() > max)
            throw new IllegalArgumentException("wrong number of arguments for '" + c.get(0).toLowerCase(Locale.ROOT) + "' command");
    }

    private static Pattern glob(String g) {
        StringBuilder sb = new StringBuilder();
        for (char ch : g.toCharArray()) {
            switch (ch) {
                case '*' -> sb.append(".*");
                case '?' -> sb.append('.');
                default -> sb.append(Pattern.quote(String.valueOf(ch)));
            }
        }
        return Pattern.compile(sb.toString(), Pattern.DOTALL);
    }

    // Phase 3.5: RESP reply writers
    private static void simple(OutputStream o, String s) throws IOException { o.write(("+" + s + "\r\n").getBytes(StandardCharsets.UTF_8)); }
    private static void error(OutputStream o, String s) throws IOException { o.write(("-ERR " + s.replace('\n', ' ') + "\r\n").getBytes(StandardCharsets.UTF_8)); }
    private static void integer(OutputStream o, long n) throws IOException { o.write((":" + n + "\r\n").getBytes(StandardCharsets.US_ASCII)); }
    private static void nullBulk(OutputStream o) throws IOException { o.write("$-1\r\n".getBytes(StandardCharsets.US_ASCII)); }
    private static void bulk(OutputStream o, String s) throws IOException {
        byte[] b = s.getBytes(StandardCharsets.UTF_8);
        o.write(("$" + b.length + "\r\n").getBytes(StandardCharsets.US_ASCII));
        o.write(b);
        o.write(CRLF);
    }
}
