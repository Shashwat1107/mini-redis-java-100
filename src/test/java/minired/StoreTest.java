package minired;

import static org.junit.jupiter.api.Assertions.*;

import java.io.*;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StoreTest {

    // Test 1: key disappears after its TTL, using a fake clock (no sleeping)
    @Test void keyExpiresAfterTtl() {
        AtomicLong now = new AtomicLong(1_000);
        Store s = new Store(now::get);
        s.set("a", "1", 5_000);
        assertEquals("1", s.get("a"));
        assertEquals(5, (s.ttlMillis("a") + 500) / 1000);
        now.addAndGet(5_000);
        assertNull(s.get("a"));
        assertEquals(-2, s.ttlMillis("a"));
    }

    // Test 2: INCR creates, increments, and rejects non-numbers
    @Test void incrWorks() {
        Store s = new Store();
        assertEquals(1, s.incr("n"));
        assertEquals(2, s.incr("n"));
        s.set("x", "abc", 0);
        assertThrows(NumberFormatException.class, () -> s.incr("x"));
    }

    // Test 3: snapshot survives a restart
    @Test void persistenceRoundTrip(@TempDir Path dir) throws IOException {
        Store a = new Store();
        a.set("name", "Shash \u2713", 0);
        Path f = dir.resolve("d.mrdb");
        Persistence.save(a, f);
        Store b = new Store();
        Persistence.load(b, f);
        assertEquals("Shash \u2713", b.get("name"));
    }

    // Test 4: end-to-end over a real socket using raw RESP bytes
    @Test void serverSpeaksResp(@TempDir Path dir) throws Exception {
        try (RespServer srv = new RespServer(0, new Store(), dir.resolve("d.mrdb"))) {
            srv.start();
            try (Socket c = new Socket("localhost", srv.port())) {
                String req = "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*2\r\n$3\r\nGET\r\n$1\r\nk\r\n*1\r\n$4\r\nPING\r\n";
                c.getOutputStream().write(req.getBytes(StandardCharsets.UTF_8));
                c.getOutputStream().flush();
                BufferedReader r = new BufferedReader(new InputStreamReader(c.getInputStream(), StandardCharsets.UTF_8));
                assertEquals("+OK", r.readLine());
                assertEquals("$1", r.readLine());
                assertEquals("v", r.readLine());
                assertEquals("+PONG", r.readLine());
            }
        }
    }
}
