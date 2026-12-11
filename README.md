# MiniRedis

A small Redis-compatible key-value server written in plain Java 21 with no external runtime dependencies.
It speaks the real Redis wire protocol (RESP), so the official `redis-cli` and client libraries can connect to it.

## Features

- Commands: `PING`, `SET` (with `EX` and `PX`), `GET`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`, `INCR`, `KEYS`, `DBSIZE`, `SAVE`, `QUIT`
- Key expiry (TTL) with two strategies: lazy (checked on read) and active (background sweep every second)
- Snapshot persistence to disk, with atomic write (temp file, then rename) and autosave every 30 seconds
- Final save on shutdown (Ctrl+C)
- One virtual thread per client (Java 21), so thousands of connections stay cheap
- Atomic `INCR` using `ConcurrentHashMap.compute`
- Safety limits: max line length, max arguments, max value size, 5 minute idle timeout

## Requirements

- Java 21 or newer
- Maven 3.8 or newer

## Build and test

```
mvn package
```

This compiles the code, runs the JUnit 5 tests, and creates `target/mini-redis-1.0.0.jar`.

## Run

```
java -jar target/mini-redis-1.0.0.jar [port] [snapshotFile]
```

Defaults: port `6380` (avoids clashing with a real Redis on 6379), file `dump.mrdb`.

## Try it

With `redis-cli`:

```
redis-cli -p 6380
127.0.0.1:6380> SET city Chennai EX 60
OK
127.0.0.1:6380> GET city
"Chennai"
127.0.0.1:6380> TTL city
(integer) 60
127.0.0.1:6380> INCR visits
(integer) 1
127.0.0.1:6380> KEYS *
1) "city"
2) "visits"
```

Without `redis-cli`, plain `telnet localhost 6380` or `nc localhost 6380` also works because inline commands are supported:

```
PING
+PONG
```

## Command reference

| Command | Description | Reply |
|---|---|---|
| `PING [msg]` | Health check | `PONG` or the message |
| `SET key value [EX s \| PX ms]` | Store a value, optional expiry | `OK` |
| `GET key` | Read a value | value or nil |
| `DEL key [key ...]` | Delete keys | number deleted |
| `EXISTS key [key ...]` | Count existing keys | integer |
| `EXPIRE key seconds` | Set expiry on an existing key | 1 if set, 0 if key missing |
| `TTL key` | Remaining seconds | seconds, -1 no expiry, -2 missing |
| `INCR key` | Atomic +1 (missing key starts at 0) | new value |
| `KEYS pattern` | Glob match with `*` and `?` | list of keys |
| `DBSIZE` | Number of live keys | integer |
| `SAVE` | Write a snapshot now | `OK` |
| `QUIT` | Close the connection | `OK` |

## Architecture

```
Client (redis-cli, telnet, any Redis library)
   |  RESP over TCP
   v
RespServer   accepts sockets, parses RESP, dispatches commands (virtual thread per client)
   |
   v
Store        ConcurrentHashMap<String, Entry(value, expireAt)>, lazy + active expiry
   |
   v
Persistence  snapshot file: magic number, entry count, then (key, value, expireAt) records
```

| File | Role |
|---|---|
| `Store.java` | Thread-safe storage and TTL logic, injectable clock for testing |
| `Persistence.java` | Save and load snapshots, atomic file replace |
| `RespServer.java` | Networking, RESP parsing and replies, scheduler for sweep and autosave |
| `Main.java` | Entry point, shutdown hook |

## Design decisions

1. **Injectable clock.** `Store` takes a `LongSupplier` for time, so expiry tests run instantly without `Thread.sleep`.
2. **Two-layer expiry.** Lazy expiry gives correct reads. The background sweep frees memory for keys nobody reads again.
3. **Atomic snapshot write.** Data is written to `dump.mrdb.tmp` and then renamed, so a crash during save never leaves a half-written file.
4. **Virtual threads.** Blocking socket code stays simple while scaling to many clients.
5. **Defensive parsing.** Malformed input gets an error reply and the connection is closed, instead of crashing the server.

## Limitations

- Only string values (no lists, hashes, or sets)
- Snapshot persistence only (no append-only log), so writes after the last save are lost on a hard crash
- `KEYS` scans every key, so avoid it on very large datasets
- No authentication or TLS; bind to trusted networks only

## Possible extensions

- LRU eviction with a max memory setting
- Append-only file (AOF) for stronger durability
- Hash and list data types
- Pub/Sub channels
