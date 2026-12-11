package minired;

import java.io.*;
import java.nio.file.*;
import java.util.*;

/** Phase 2: Snapshot persistence (like Redis RDB). Atomic write: temp file, then rename. */
final class Persistence {
    private static final int MAGIC = 0x4D524442; // "MRDB"
    private Persistence() {}

    // Phase 2.1: Save
    static synchronized void save(Store store, Path file) throws IOException {
        Path tmp = file.resolveSibling(file.getFileName() + ".tmp");
        Map<String, Store.Entry> snap = store.snapshot();
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(Files.newOutputStream(tmp)))) {
            out.writeInt(MAGIC);
            out.writeInt(snap.size());
            for (var en : snap.entrySet()) {
                writeStr(out, en.getKey());
                writeStr(out, en.getValue().value());
                out.writeLong(en.getValue().expireAt());
            }
        }
        try {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ex) {
            Files.move(tmp, file, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    // Phase 2.2: Load (missing file is fine, corrupt file is an error)
    static void load(Store store, Path file) throws IOException {
        if (!Files.exists(file)) return;
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            if (in.readInt() != MAGIC) throw new IOException("Not a MiniRedis snapshot: " + file);
            int n = in.readInt();
            Map<String, Store.Entry> data = new HashMap<>();
            for (int i = 0; i < n; i++) {
                String k = readStr(in);
                String v = readStr(in);
                data.put(k, new Store.Entry(v, in.readLong()));
            }
            store.restore(data);
        }
    }

    // Phase 2.3: Length-prefixed strings (no 64 KB limit like writeUTF)
    private static void writeStr(DataOutputStream out, String s) throws IOException {
        byte[] b = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
        out.writeInt(b.length);
        out.write(b);
    }
    private static String readStr(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > (64 << 20)) throw new IOException("Corrupt snapshot");
        byte[] b = new byte[len];
        in.readFully(b);
        return new String(b, java.nio.charset.StandardCharsets.UTF_8);
    }
}
