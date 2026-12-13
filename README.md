# Multithreaded Key-Value Store

A **Redis-like in-memory key-value database** built from scratch in C++17.

Supports concurrent client connections over TCP, a fixed-size worker thread pool,
the [RESP](https://redis.io/docs/reference/protocol-spec/) wire protocol,
and per-key TTL expiration with background eviction.

```
┌──────────┐  TCP   ┌───────────────────────────────────────┐
│  Client  │◄──────►│              Server                   │
│ (CLI /   │  RESP  │  ┌──────────┐  ┌───────────────────┐ │
│  telnet) │        │  │ Protocol │─►│   Thread Pool     │ │
└──────────┘        │  │ Parser   │  │  (N workers)      │ │
                    │  └──────────┘  └────────┬──────────┘ │
                    │                         │            │
                    │               ┌─────────▼──────────┐ │
                    │               │  Storage Engine     │ │
                    │               │ shared_mutex R/W    │ │
                    │               │ + background TTL    │ │
                    │               └────────────────────┘ │
                    └───────────────────────────────────────┘
```

---

## Features

| Area | Details |
|---|---|
| **Networking** | TCP server (Winsock on Windows, POSIX on Linux/macOS) |
| **Concurrency** | Fixed thread pool, `std::shared_mutex` reader-writer lock |
| **Protocol** | RESP (Redis Serialization Protocol) + inline text commands |
| **Data ops** | String values, atomic INCR/DECR, APPEND, STRLEN, MSET/MGET |
| **TTL** | Per-key expiration with lazy + active background eviction |
| **CLI** | Interactive client with pretty-printed RESP responses |
| **Testing** | 25 unit tests including 3 multi-threaded correctness tests |
| **Benchmark** | SET / GET / mixed R/W / INCR across 1–8 threads |

---

## Supported Commands

| Command | Syntax | Description |
|---|---|---|
| `PING` | `PING [msg]` | Test connectivity |
| `ECHO` | `ECHO message` | Echo a message back |
| `SET` | `SET key value [EX sec] [NX]` | Set key with optional TTL or only-if-new |
| `SETNX` | `SETNX key value` | Set only if key does not exist |
| `GET` | `GET key` | Retrieve value |
| `DEL` | `DEL key [key …]` | Delete one or more keys |
| `EXISTS` | `EXISTS key [key …]` | Count how many of the given keys exist |
| `KEYS` | `KEYS pattern` | List keys matching glob (`*`, `?`) |
| `MSET` | `MSET k1 v1 k2 v2 …` | Set multiple keys |
| `MGET` | `MGET k1 k2 …` | Get multiple values |
| `APPEND` | `APPEND key value` | Append to string; returns new length |
| `STRLEN` | `STRLEN key` | Length of the stored string |
| `INCR` | `INCR key` | Increment integer value by 1 |
| `DECR` | `DECR key` | Decrement integer value by 1 |
| `INCRBY` | `INCRBY key n` | Increment by arbitrary integer |
| `EXPIRE` | `EXPIRE key sec` | Set TTL on an existing key |
| `TTL` | `TTL key` | Remaining seconds (`-1` = no expiry, `-2` = missing) |
| `PERSIST` | `PERSIST key` | Remove TTL from a key |
| `DBSIZE` | `DBSIZE` | Number of keys in the store |
| `FLUSHALL` | `FLUSHALL` | Delete all keys |
| `INFO` | `INFO` | Server stats (uptime, clients, keyspace, thread pool) |
| `QUIT` | `QUIT` | Close connection |

---

## Building

### Prerequisites

- C++17 compiler — GCC 7+, Clang 5+, or MSVC 2019+
- CMake 3.16+

### Build

```bash
git clone https://github.com/<your-username>/multithreaded-kv-store.git
cd multithreaded-kv-store
mkdir build && cd build
cmake .. -G "MinGW Makefiles"   # or just: cmake ..
cmake --build . --config Release
```

This produces four binaries:

| Binary | Purpose |
|---|---|
| `kvstore-server` | The database server |
| `kvstore-cli` | Interactive command-line client |
| `kvstore-tests` | Unit test runner |
| `kvstore-bench` | Performance benchmark |

---

## Usage

### Start the server

```bash
./kvstore-server                    # defaults: port 6380, 4 threads
./kvstore-server -p 7000 -t 8      # custom port & thread count
./kvstore-server --help             # show all options
```

### Connect with the CLI

```bash
./kvstore-cli                       # connects to 127.0.0.1:6380
./kvstore-cli -p 7000              # custom port
```

### Or use any TCP-compatible client

```bash
redis-cli -p 6380                  # standard redis-cli works
telnet 127.0.0.1 6380              # or plain telnet
```

### Example Sessions

#### Basic CRUD

```
127.0.0.1:6380> SET name alice
OK
127.0.0.1:6380> GET name
"alice"
127.0.0.1:6380> SET name bob
OK
127.0.0.1:6380> GET name
"bob"
127.0.0.1:6380> DEL name
(integer) 1
127.0.0.1:6380> GET name
(nil)
127.0.0.1:6380> EXISTS name
(integer) 0
```

#### SET Options (NX, EX) & TTL

```
127.0.0.1:6380> SET user:1 alice
OK
127.0.0.1:6380> SETNX user:1 bob
(integer) 0
127.0.0.1:6380> GET user:1
"alice"
127.0.0.1:6380> SET session:abc token123 EX 30
OK
127.0.0.1:6380> TTL session:abc
(integer) 28
127.0.0.1:6380> PERSIST session:abc
(integer) 1
127.0.0.1:6380> TTL session:abc
(integer) -1
127.0.0.1:6380> SETEX temp hello 5
OK
127.0.0.1:6380> TTL temp
(integer) 4
```

#### Multi-Key Operations

```
127.0.0.1:6380> MSET city Delhi country India lang Hindi
OK
127.0.0.1:6380> MGET city country lang
1) "Delhi"
2) "India"
3) "Hindi"
127.0.0.1:6380> KEYS *
1) "city"
2) "country"
3) "lang"
127.0.0.1:6380> KEYS c*
1) "city"
2) "country"
127.0.0.1:6380> DBSIZE
(integer) 3
```

#### String Operations

```
127.0.0.1:6380> SET greeting "hello"
OK
127.0.0.1:6380> APPEND greeting " world"
(integer) 11
127.0.0.1:6380> GET greeting
"hello world"
127.0.0.1:6380> STRLEN greeting
(integer) 11
```

#### Atomic Counters

```
127.0.0.1:6380> SET views 0
OK
127.0.0.1:6380> INCR views
(integer) 1
127.0.0.1:6380> INCR views
(integer) 2
127.0.0.1:6380> INCRBY views 10
(integer) 12
127.0.0.1:6380> DECR views
(integer) 11
127.0.0.1:6380> GET views
"11"
127.0.0.1:6380> SET name alice
OK
127.0.0.1:6380> INCR name
(error) ERR value is not an integer or out of range
```

#### Server Info & Cleanup

```
127.0.0.1:6380> PING
"PONG"
127.0.0.1:6380> ECHO "hello from server"
"hello from server"
127.0.0.1:6380> INFO
# Server
version:1.0.0
tcp_port:6380
uptime_in_seconds:42

# Clients
connected_clients:1
total_connections_received:3

# Stats
total_commands_processed:18
total_storage_ops:12

# Keyspace
db0_keys:5

# ThreadPool
thread_pool_size:4
thread_pool_pending:0

127.0.0.1:6380> DBSIZE
(integer) 5
127.0.0.1:6380> FLUSHALL
OK
127.0.0.1:6380> DBSIZE
(integer) 0
127.0.0.1:6380> QUIT
OK
```

---

## Testing

```bash
cd build
./kvstore-tests     # or: ctest --output-on-failure
```

**25 tests** covering:

- Basic CRUD — SET / GET / DEL / EXISTS / KEYS
- SETNX, APPEND, STRLEN
- INCR / DECR / INCRBY (including error on non-integer)
- TTL / EXPIRE / SETEX / PERSIST
- Actual key expiration after sleep
- DBSIZE / FLUSHALL
- **Concurrent SET** — 8 threads × 2 000 keys (16 000 total)
- **Concurrent mixed R/W** — 4 writers + 4 readers
- **Concurrent INCR** — 8 threads × 5 000 increments on a single key

---

## Benchmarking

```bash
cd build
./kvstore-bench
```

Measures **ops/sec** and **µs/op** for SET, GET, 80/20 mixed R/W, and
contended INCR at 1 / 2 / 4 / 8 threads with 200 000 operations per run.

---

## Project Structure

```
.
├── CMakeLists.txt
├── README.md
├── LICENSE
├── .gitignore
├── include/                    # Public headers
│   ├── platform.h              #   Cross-platform socket types
│   ├── storage.h               #   Thread-safe KV engine
│   ├── thread_pool.h           #   Fixed worker pool
│   ├── protocol.h              #   RESP parser & builder
│   ├── server.h                #   TCP server
│   └── utils.h                 #   Platform helpers
├── src/                        # Implementations
│   ├── main.cpp                #   Server entry point
│   ├── storage.cpp
│   ├── thread_pool.cpp
│   ├── protocol.cpp
│   ├── server.cpp
│   └── utils.cpp
├── examples/
│   └── simple_client.cpp       # Interactive CLI client
├── tests/
│   └── test_storage.cpp        # 25 unit tests
├── bench/
│   └── benchmark.cpp           # Multi-threaded benchmark
└── docs/
    └── architecture.md         # Design documentation
```

---

## Technical Highlights

### Thread-Safety Model

The storage engine uses `std::shared_mutex` for reader-writer locking:

- **Read operations** (GET, EXISTS, KEYS, TTL, STRLEN, DBSIZE) acquire a
  `shared_lock` — multiple readers proceed concurrently.
- **Write operations** (SET, DEL, INCR, EXPIRE, FLUSHALL) acquire a
  `unique_lock` — only one writer at a time, no concurrent readers.
- A **background eviction thread** wakes every second to scan and remove
  expired keys (lazy + active eviction hybrid).

### RESP Protocol

The server implements the [RESP protocol](https://redis.io/docs/reference/protocol-spec/),
the same binary-safe wire format used by Redis. Standard Redis clients
(`redis-cli`, Jedis, go-redis, etc.) can connect without modification.
Inline (space-separated) commands are also supported for use with telnet.

### Thread Pool

A fixed-size pool of `std::thread` workers pulls tasks from a shared
queue protected by `std::mutex` + `std::condition_variable`. Each TCP
connection is dispatched to the pool, keeping the accept loop responsive
and bounding the total number of active threads.

### Cross-Platform

Socket handling is abstracted in a single `platform.h` header, providing
unified types and functions for both Windows (Winsock2) and POSIX systems.
The server, client, and all tests compile and run on Windows, Linux, and macOS.

---

## License

MIT — see [LICENSE](LICENSE).
