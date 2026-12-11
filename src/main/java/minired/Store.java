package minired;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/** Phase 1: Thread-safe in-memory key-value store with TTL (time to live). */
public final class Store {

    /** expireAt is an absolute time in epoch millis; 0 means "never expires". */
    public record Entry(String value, long expireAt) {
        boolean expired(long now) { return expireAt != 0 && now >= expireAt; }
    }

    private final ConcurrentHashMap<String, Entry> map = new ConcurrentHashMap<>();
    private final LongSupplier clock; // injectable clock makes expiry testable

    public Store() { this(System::currentTimeMillis); }
    public Store(LongSupplier clock) { this.clock = clock; }

    // Phase 1.1: Basic read, lazy expiry (an expired key is removed when touched)
    public String get(String key) {
        Entry e = map.get(key);
        if (e == null) return null;
        if (e.expired(clock.getAsLong())) { map.remove(key, e); return null; }
        return e.value();
    }

    // Phase 1.2: Write, ttlMillis <= 0 means no expiry
    public void set(String key, String value, long ttlMillis) {
        map.put(key, new Entry(value, ttlMillis > 0 ? clock.getAsLong() + ttlMillis : 0));
    }

    // Phase 1.3: Delete and existence
    public boolean delete(String key) {
        Entry e = map.remove(key);
        return e != null && !e.expired(clock.getAsLong());
    }
    public boolean exists(String key) { return get(key) != null; }

    // Phase 1.4: Expiry control, returns false if the key does not exist
    public boolean expire(String key, long ttlMillis) {
        boolean[] ok = {false};
        map.computeIfPresent(key, (k, e) -> {
            long now = clock.getAsLong();
            if (e.expired(now)) return null;
            ok[0] = true;
            return new Entry(e.value(), now + ttlMillis);
        });
        return ok[0];
    }

    /** Returns -2 if missing, -1 if no expiry, else remaining milliseconds. */
    public long ttlMillis(String key) {
        Entry e = map.get(key);
        long now = clock.getAsLong();
        if (e == null || e.expired(now)) return -2;
        return e.expireAt() == 0 ? -1 : e.expireAt() - now;
    }

    // Phase 1.5: Atomic counter, keeps the old expiry. Throws NumberFormatException / ArithmeticException.
    public long incr(String key) {
        long[] result = new long[1];
        map.compute(key, (k, e) -> {
            boolean live = e != null && !e.expired(clock.getAsLong());
            long current = live ? Long.parseLong(e.value()) : 0;
            result[0] = Math.addExact(current, 1);
            return new Entry(Long.toString(result[0]), live ? e.expireAt() : 0);
        });
        return result[0];
    }

    // Phase 1.6: Listing and housekeeping
    public List<String> keys() {
        long now = clock.getAsLong();
        List<String> out = new ArrayList<>();
        map.forEach((k, e) -> { if (!e.expired(now)) out.add(k); });
        return out;
    }

    /** Active expiry: called by a background thread so unread keys do not pile up. */
    public int sweep() {
        long now = clock.getAsLong();
        int before = map.size();
        map.entrySet().removeIf(en -> en.getValue().expired(now));
        return before - map.size();
    }

    // Phase 1.7: Snapshot support for persistence
    Map<String, Entry> snapshot() {
        long now = clock.getAsLong();
        Map<String, Entry> copy = new HashMap<>();
        map.forEach((k, e) -> { if (!e.expired(now)) copy.put(k, e); });
        return copy;
    }
    void restore(Map<String, Entry> data) {
        long now = clock.getAsLong();
        data.forEach((k, e) -> { if (!e.expired(now)) map.put(k, e); });
    }
}
