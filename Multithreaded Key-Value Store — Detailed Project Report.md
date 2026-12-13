# Multithreaded Key-Value Store — Detailed Project Report

---

## Table of Contents

1. [Project Overview](#1-project-overview)
2. [Architecture Design — How It Was Finalized](#2-architecture-design--how-it-was-finalized)
3. [Component Architecture Diagram](#3-component-architecture-diagram)
4. [Layer-by-Layer Component Implementation](#4-layer-by-layer-component-implementation)
   - 4.1 [Storage Engine](#41-storage-engine)
   - 4.2 [Thread Pool](#42-thread-pool)
   - 4.3 [Protocol Layer (RESP Parser & Builder)](#43-protocol-layer-resp-parser--builder)
   - 4.4 [TCP Server](#44-tcp-server)
   - 4.5 [CLI Client](#45-cli-client)
   - 4.6 [Platform Utilities](#46-platform-utilities)
5. [Command Implementation (Command by Command)](#5-command-implementation-command-by-command)
   - 5.1 [PING / ECHO](#51-ping--echo)
   - 5.2 [SET / SETNX / SETEX](#52-set--setnx--setex)
   - 5.3 [GET](#53-get)
   - 5.4 [DEL / EXISTS](#54-del--exists)
   - 5.5 [KEYS](#55-keys)
   - 5.6 [MSET / MGET](#56-mset--mget)
   - 5.7 [APPEND / STRLEN](#57-append--strlen)
   - 5.8 [INCR / DECR / INCRBY](#58-incr--decr--incrby)
   - 5.9 [EXPIRE / TTL / PERSIST](#59-expire--ttl--persist)
   - 5.10 [DBSIZE / FLUSHALL](#510-dbsize--flushall)
   - 5.11 [INFO](#511-info)
   - 5.12 [QUIT](#512-quit)
6. [Detailed Source File Descriptions](#6-detailed-source-file-descriptions)
7. [Concurrency Model Design](#7-concurrency-model-design)
8. [TTL & Expiration Design](#8-ttl--expiration-design)
9. [Error Handling Strategy](#9-error-handling-strategy)
10. [Testing Architecture](#10-testing-architecture)
11. [Benchmarking Architecture](#11-benchmarking-architecture)
12. [Build System](#12-build-system)
13. [Key Design Decisions and Rationale](#13-key-design-decisions-and-rationale)

---

## 1. Project Overview

The Multithreaded Key-Value Store is a **Redis-like in-memory database** built from scratch in modern C++17. It implements the full architecture of a concurrent TCP-based data store — TCP server, wire protocol parser, thread pool, and a thread-safe storage engine with TTL-based key expiration — all with **zero runtime dependencies** beyond the C++17 standard library and platform socket APIs (Winsock on Windows, POSIX sockets on Linux/macOS).

The system supports:
- **Networking**: TCP server with non-blocking accept loop (Winsock / POSIX), configurable bind address & port
- **Concurrency**: Fixed-size worker thread pool dispatching client connections; `std::shared_mutex` for reader/writer locking on the storage engine
- **Protocol**: Full RESP (Redis Serialization Protocol) parsing and serialization, plus inline command support
- **String commands**: `SET`, `GET`, `DEL`, `EXISTS`, `KEYS` (with glob matching), `SETNX`, `MSET`, `MGET`, `APPEND`, `STRLEN`
- **Numeric commands**: `INCR`, `DECR`, `INCRBY` — atomic integer operations
- **TTL commands**: `EXPIRE`, `TTL`, `PERSIST`, `SET ... EX`, `SETEX` — per-key expiration with dual eviction (lazy + active background sweep)
- **Server commands**: `DBSIZE`, `FLUSHALL`, `INFO`, `PING`, `ECHO`, `QUIT`
- **CLI client**: Interactive command-line client with pretty-printed RESP response formatting (mimics `redis-cli` output)
- **25 unit tests** — including 3 multi-threaded correctness tests (concurrent SET across 8 threads, concurrent mixed read/write, concurrent INCR on a contended key)
- **Multi-threaded benchmark** — measures ops/sec and µs/op for SET, GET, mixed R/W 80/20, and contended INCR across 1/2/4/8 threads with 200,000 operations each

---

## 2. Architecture Design — How It Was Finalized

### Problem Statement
The challenge was to build a Redis-compatible in-memory data store from scratch that handles multiple concurrent clients over TCP, without embedding any third-party database or networking library. Two approaches were considered:
1. **Single-threaded event loop** — use `select`/`epoll`/`kqueue` to multiplex all clients on one thread (how Redis actually works).
2. **Multi-threaded server with thread pool** — accept connections on a main thread, dispatch each client session to a worker thread pool.

The second approach was chosen because the primary goal was demonstrating **concurrent programming in C++17** — thread pools, mutexes, condition variables, atomic operations, and reader/writer locks. A single-threaded event loop would hide all of these concepts. The multi-threaded model also provides genuine parallelism for read-heavy workloads via `std::shared_mutex`.

### Design Decisions Made

**Decision 1 — Separate protocol from storage.**
The RESP protocol parser knows nothing about data storage. The `Protocol` class produces a `Command` struct (name + args), and the `Server::executeCommand` method dispatches it to `Storage` method calls. This separation means the protocol layer can be tested independently and swapped for a different wire format without touching storage logic.

**Decision 2 — `std::shared_mutex` reader/writer lock.**
Instead of a simple `std::mutex` (which would serialize all operations), a `std::shared_mutex` allows multiple readers (`GET`, `EXISTS`, `KEYS`, `TTL`, `STRLEN`, `DBSIZE`) to execute concurrently while writers (`SET`, `DEL`, `INCR`, `EXPIRE`, `FLUSHALL`) take exclusive access. This directly maps to the read-heavy workload pattern of most key-value stores.

**Decision 3 — `std::unordered_map` for the data store.**
Keys are arbitrary strings and the primary access pattern is exact key lookup — O(1) average case with a hash map versus O(log n) with `std::map`. Iteration (for `KEYS` glob matching and background eviction) is O(n) either way. Since range queries are not needed, the hash map is the right choice.

**Decision 4 — Dual TTL eviction strategy.**
Two eviction mechanisms cooperate:
1. **Lazy eviction** — on every `get()`, if the key is expired it is silently removed and `nullopt` is returned. This means an expired key is never returned to a client.
2. **Active eviction** — a dedicated background thread wakes up every second, acquires the write lock, and scans the entire map to erase expired entries. This prevents memory growth from keys that are set with TTL but never read again.

This dual approach mirrors Redis's own eviction model (lazy deletion + periodic sampling).

**Decision 5 — Fixed-size thread pool with task queue.**
Workers pull tasks from a shared `std::queue<std::function<void()>>` protected by a `std::mutex` + `std::condition_variable`. The pool size is configurable at startup. This is preferable to creating a new thread per connection because:
- Thread creation overhead is O(ms); task dispatch overhead is O(µs)
- Bounded concurrency prevents thread explosion under load
- Worker threads are reused across multiple client lifetimes

**Decision 6 — RESP protocol compatibility.**
Instead of inventing a custom protocol, the system implements the Redis Serialization Protocol (RESP). This allows any existing Redis client tool (`redis-cli`, `telnet`, client libraries) to communicate with the server — zero client-side development needed. The parser also supports Redis "inline" commands (space-separated tokens) for convenience.

**Decision 7 — Non-copyable, non-movable `Storage`.**
The `Storage` class deletes copy and move constructors/operators. It owns a background thread (`eviction_thread_`) and a `shared_mutex` — both of which have complex or deleted copy/move semantics. Making `Storage` explicitly non-copyable prevents accidental resource duplication and dangling thread references.

---

## 3. Component Architecture Diagram

```
  Client (CLI / telnet / redis-cli)
       │
       │  TCP connection (RESP or inline commands)
       ▼
┌──────────────────────────────────────────────────────────────┐
│                        TCP Server                            │
│  server.h / server.cpp                                       │
│                                                              │
│  ┌──────────────────────────────────────────────────────────┐│
│  │  Accept Loop (main thread)                               ││
│  │  socket() → bind() → listen() → accept()                ││
│  │  Dispatches each client connection to thread pool        ││
│  └──────────────────────────────────────────────────────────┘│
│                          │                                   │
│                 pool_->submit(handleClient)                  │
│                          ▼                                   │
│  ┌──────────────────────────────────────────────────────────┐│
│  │  Thread Pool  (thread_pool.h / thread_pool.cpp)          ││
│  │  N worker threads (configurable)                         ││
│  │  std::queue<function<void()>> + mutex + condition_var    ││
│  │  submit() returns std::future<T>                         ││
│  └──────────────┬───────────────────────────────────────────┘│
│                 │                                            │
│       handleClient(socket)                                   │
│                 │                                            │
│                 ▼                                            │
│  ┌──────────────────────────────────────────────────────────┐│
│  │  Protocol Layer  (protocol.h / protocol.cpp)             ││
│  │  parse() → Command { name, args }                        ││
│  │  Supports RESP arrays (*N\r\n...) and inline commands    ││
│  │  Response builders: simpleString, error, integer,        ││
│  │                     bulkString, nullBulkString, array    ││
│  └──────────────┬───────────────────────────────────────────┘│
│                 │                                            │
│       executeCommand(cmd)                                    │
│                 │                                            │
│                 ▼                                            │
│  ┌──────────────────────────────────────────────────────────┐│
│  │  Storage Engine  (storage.h / storage.cpp)               ││
│  │                                                          ││
│  │  std::unordered_map<string, ValueEntry>                  ││
│  │  protected by std::shared_mutex                          ││
│  │                                                          ││
│  │  ┌─────────────────┐  ┌────────────────────────────────┐ ││
│  │  │  Read operations │  │  Write operations              │ ││
│  │  │  shared_lock     │  │  unique_lock                   │ ││
│  │  │  GET, EXISTS,    │  │  SET, DEL, INCR, EXPIRE,      │ ││
│  │  │  KEYS, TTL,      │  │  FLUSHALL, APPEND, SETNX      │ ││
│  │  │  STRLEN, DBSIZE  │  │                                │ ││
│  │  └─────────────────┘  └────────────────────────────────┘ ││
│  │                                                          ││
│  │  ┌─────────────────────────────────────────────────────┐ ││
│  │  │  Background Eviction Thread                         │ ││
│  │  │  Wakes every 1s, acquires unique_lock,              │ ││
│  │  │  scans and erases expired entries                   │ ││
│  │  └─────────────────────────────────────────────────────┘ ││
│  └──────────────────────────────────────────────────────────┘│
└──────────────────────────────────────────────────────────────┘

  ┌──────────────────────────────┐
  │  Platform Utilities          │
  │  utils.h / utils.cpp         │
  │  - Winsock init/cleanup      │
  │  - formatUptime()            │
  │  - formatBytes()             │
  └──────────────────────────────┘
```

---

## 4. Layer-by-Layer Component Implementation

---

### 4.1 Storage Engine

**Files:** `include/storage.h`, `src/storage.cpp`

The storage engine is the heart of the system — a thread-safe in-memory key-value store backed by a hash map with per-key TTL support and background eviction.

#### ValueEntry — The Stored Value Type

```cpp
struct ValueEntry {
    std::string                              value;
    std::chrono::steady_clock::time_point    expiry;
    bool                                     has_expiry = false;
};
```

Every stored key maps to a `ValueEntry` containing:
- `value` — the string value (all Redis values are strings at the protocol level; integer operations parse and re-serialize)
- `expiry` — an absolute time point (`steady_clock`, monotonic, not affected by wall-clock adjustments)
- `has_expiry` — whether this key has a TTL; if `false`, the key lives forever

Using `steady_clock` instead of `system_clock` is deliberate: `system_clock` can jump backward (NTP adjustments), which would break TTL calculations. `steady_clock` is monotonic and guaranteed to never decrease.

#### Storage Class — Thread-Safe Data Store

The `Storage` class owns:
- `data_` — `std::unordered_map<std::string, ValueEntry>` — the primary data store
- `mutex_` — `mutable std::shared_mutex` — reader/writer lock
- `running_` — `std::atomic<bool>` — controls the eviction thread lifecycle
- `eviction_thread_` — `std::thread` — background TTL eviction
- `ops_count_` — `std::atomic<size_t>` — total operation counter for INFO stats

The class is explicitly **non-copyable and non-movable** (copy/move constructors and assignment operators are `= delete`). This prevents accidental duplication of the mutex and background thread.

#### Constructor / Destructor — Lifecycle Management

```cpp
Storage::Storage() {
    eviction_thread_ = std::thread(&Storage::evictionLoop, this);
}

Storage::~Storage() {
    running_ = false;
    if (eviction_thread_.joinable())
        eviction_thread_.join();
}
```

The constructor launches the background eviction thread immediately. The destructor sets `running_` to `false` (via the atomic), then joins the thread — blocking until the eviction loop finishes its current iteration and exits. This is the RAII pattern: the resource (background thread) is acquired at construction and released at destruction.

#### Read Operations — `shared_lock`

Read-only operations acquire a `std::shared_lock<std::shared_mutex>`, allowing multiple readers to execute concurrently:

- **`get(key)`** — two-phase locking: first tries `shared_lock` for the fast path (key exists and not expired → return value). If the key is expired, drops the shared lock and upgrades to `unique_lock` to erase it. This avoids taking an exclusive lock on every GET, which would serialize reads.
- **`exists(keys)`** — iterates the key list, counts non-expired hits.
- **`keys(pattern)`** — iterates the entire map, filters by glob pattern via `matchPattern()`, collects matching non-expired keys.
- **`strlen(key)`** — returns `.value.size()` or 0 for missing/expired keys.
- **`ttl(key)`** — returns `-2` (key missing), `-1` (no expiry), or remaining seconds.
- **`dbsize()`** — counts non-expired keys by iterating the map.

#### Write Operations — `unique_lock`

Write operations acquire a `std::unique_lock<std::shared_mutex>`, taking exclusive access:

- **`set(key, value)`** — inserts or overwrites the entry with no expiry.
- **`setex(key, value, seconds)`** — inserts with an expiry time point computed as `now() + seconds`.
- **`setnx(key, value)`** — set-not-exists: only inserts if the key is absent or expired. Returns `true` on success, `false` if the key already exists.
- **`del(keys)`** — erases each key from the map, returns count of actually deleted keys.
- **`append(key, value)`** — concatenates to the existing value (or creates if absent); returns new length.
- **`expire(key, seconds)`** — sets a TTL on an existing key; returns `false` if key doesn't exist.
- **`persist(key)`** — removes the TTL from a key, making it permanent; returns `false` if already permanent.
- **`flushall()`** — clears the entire map.

#### Numeric Operations — Integer Arithmetic on String Values

```cpp
std::optional<long long> Storage::incrby(const std::string& key, long long amount) {
    std::unique_lock lock(mutex_);
    long long current = 0;
    auto it = data_.find(key);
    if (it != data_.end()) {
        if (isExpired(it->second)) {
            data_.erase(it);
        } else {
            try {
                current = std::stoll(it->second.value);
            } catch (...) {
                return std::nullopt;        // value is not an integer
            }
        }
    }
    current += amount;
    data_[key] = ValueEntry{std::to_string(current), {}, false};
    ++ops_count_;
    return current;
}
```

`INCR`, `DECR`, and `INCRBY` all delegate to `incrby()`. The value is stored as a string (like Redis), parsed to `long long` for arithmetic, and serialized back. If the current value is not a valid integer, `std::stoll` throws, which is caught and returns `std::nullopt` — the server translates this to an error response. The operation is atomic under the `unique_lock`.

#### Glob Pattern Matcher — `matchPattern()`

```cpp
bool Storage::matchPattern(const std::string& pattern, const std::string& str) const;
```

An iterative glob matcher supporting `*` (match zero or more characters) and `?` (match exactly one character). Uses the standard "star backtracking" algorithm:
1. Walk `pattern` and `str` in parallel
2. If current chars match (or pattern has `?`), advance both
3. If pattern has `*`, record the star position and the current string position as a backtrack point; advance the pattern cursor only
4. If mismatch and a previous `*` exists, backtrack: advance the string cursor from the recorded position, restart pattern after the `*`
5. After the string is exhausted, consume trailing `*` characters in the pattern
6. Match succeeds if both cursors reach the end

This runs in O(n·m) worst case but O(n) for common patterns like `user:*`.

#### Eviction Loop — Background TTL Sweep

```cpp
void Storage::evictionLoop() {
    while (running_) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        std::unique_lock lock(mutex_);
        for (auto it = data_.begin(); it != data_.end(); ) {
            if (isExpired(it->second))
                it = data_.erase(it);
            else
                ++it;
        }
    }
}
```

The eviction thread sleeps for 1 second, then acquires a `unique_lock` and scans the entire map for expired entries. The `erase` call returns the iterator to the next element, enabling safe iteration during deletion. When `running_` is set to `false` (by the destructor), the loop exits after the current sleep/scan cycle.

---

### 4.2 Thread Pool

**Files:** `include/thread_pool.h`, `src/thread_pool.cpp`

A classic bounded thread pool implementing the producer-consumer pattern.

#### Core Components

```cpp
class ThreadPool {
    std::vector<std::thread>          workers_;
    std::queue<std::function<void()>> tasks_;
    mutable std::mutex                queue_mutex_;
    std::condition_variable           condition_;
    std::atomic<bool>                 stop_{false};
};
```

- `workers_` — fixed-size vector of worker threads created at construction
- `tasks_` — shared task queue (FIFO)
- `queue_mutex_` — protects the task queue
- `condition_` — wakes idle workers when a new task is enqueued
- `stop_` — atomic flag for graceful shutdown

The class is **non-copyable** (copy constructor/assignment `= delete`) because `std::thread` and `std::mutex` are non-copyable.

#### Constructor — Worker Thread Launch

```cpp
ThreadPool::ThreadPool(size_t num_threads) {
    for (size_t i = 0; i < num_threads; ++i) {
        workers_.emplace_back([this] {
            while (true) {
                std::function<void()> task;
                {
                    std::unique_lock<std::mutex> lock(queue_mutex_);
                    condition_.wait(lock, [this] {
                        return stop_.load() || !tasks_.empty();
                    });
                    if (stop_ && tasks_.empty())
                        return;
                    task = std::move(tasks_.front());
                    tasks_.pop();
                }
                task();
            }
        });
    }
}
```

Each worker runs a loop:
1. Acquire the queue mutex
2. `condition_.wait(lock, predicate)` — atomically releases the lock and suspends the thread until `stop_` is true or the queue is non-empty. The predicate prevents spurious wakeups.
3. If `stop_` is set and the queue is empty, the worker exits (returns from the lambda)
4. Otherwise, move the front task out of the queue, release the lock, and execute the task
5. Loop back to step 1

The key design point: the lock is held **only** while dequeuing the task, not while executing it. This means task execution is lock-free — multiple workers run tasks in parallel.

#### `submit()` — Task Submission with Future

```cpp
template <typename F, typename... Args>
auto ThreadPool::submit(F&& f, Args&&... args)
    -> std::future<decltype(f(args...))>
{
    using return_type = decltype(f(args...));
    auto task = std::make_shared<std::packaged_task<return_type()>>(
        std::bind(std::forward<F>(f), std::forward<Args>(args)...)
    );
    std::future<return_type> result = task->get_future();
    {
        std::lock_guard<std::mutex> lock(queue_mutex_);
        if (stop_)
            throw std::runtime_error("submit() on stopped ThreadPool");
        tasks_.emplace([task]() { (*task)(); });
    }
    condition_.notify_one();
    return result;
}
```

This is a variadic template that:
1. Wraps the callable + arguments into a `std::packaged_task` (which provides a `std::future` for the return value)
2. The `packaged_task` is wrapped in a `shared_ptr` so it can be captured in a `std::function<void()>` lambda (since `packaged_task` is move-only, but `std::function` requires copyable callables)
3. The lambda is enqueued under the lock
4. `notify_one()` wakes one idle worker
5. Returns the `std::future` so callers can optionally wait for the result

In the server, the future is discarded (fire-and-forget), but the API supports synchronous waiting if needed.

#### Destructor — Graceful Shutdown

```cpp
ThreadPool::~ThreadPool() {
    stop_ = true;
    condition_.notify_all();
    for (auto& w : workers_)
        if (w.joinable()) w.join();
}
```

Sets the stop flag, wakes all workers (they will see `stop_ == true` and exit if the queue is empty), then joins all threads. The destructor blocks until every worker has finished its current task and exited. This ensures no use-after-free of the `ThreadPool` object.

---

### 4.3 Protocol Layer (RESP Parser & Builder)

**Files:** `include/protocol.h`, `src/protocol.cpp`

The protocol layer implements the Redis Serialization Protocol (RESP) — the wire format used by all Redis clients.

#### Command Structure

```cpp
struct Command {
    std::string              name;   // upper-cased command name
    std::vector<std::string> args;
};
```

All commands are normalized to uppercase on parse.

#### Parsing — Dual Mode

```cpp
Command Protocol::parse(const std::string& input) {
    if (!input.empty() && input[0] == '*')
        return parseResp(input);
    return parseInline(input);
}
```

The parser automatically detects the format:
- If the input starts with `*`, it's a RESP array (`*N\r\n$len\r\ndata\r\n...`)
- Otherwise, it's an inline command (space-separated tokens)

**Inline parser (`parseInline`)**:
Splits the input on whitespace, supporting double-quoted strings (with backslash escaping) and single-quoted strings. The first token becomes the command name (uppercased); remaining tokens become arguments. This supports direct use with `telnet` or manual typing.

**RESP parser (`parseResp`)**:
Reads the array count from `*N\r\n`, then reads `N` bulk strings. Each bulk string starts with `$len\r\n`, followed by `len` bytes and `\r\n`. This is a streaming-friendly format that eliminates ambiguity in message framing.

#### Response Builders — RESP Serialization

| Method | Wire Format | Usage |
|---|---|---|
| `simpleString("OK")` | `+OK\r\n` | Success responses |
| `error("message")` | `-ERR message\r\n` | Error responses |
| `integer(42)` | `:42\r\n` | Counters, boolean results |
| `bulkString("hello")` | `$5\r\nhello\r\n` | String values |
| `nullBulkString()` | `$-1\r\n` | Missing keys (nil) |
| `array(elems)` | `*N\r\n$...\r\n...` | Multi-value responses (KEYS, MGET) |
| `nullArray()` | `*-1\r\n` | Empty array |

Each builder produces a complete RESP message as a `std::string`, ready to `send()` over the socket.

---

### 4.4 TCP Server

**Files:** `include/server.h`, `src/server.cpp`, `src/main.cpp`

The TCP server ties all components together — networking, protocol parsing, thread pool dispatch, and storage engine interaction.

#### ServerConfig — Configuration

```cpp
struct ServerConfig {
    int         port             = 6380;
    size_t      thread_pool_size = 4;
    size_t      max_clients      = 1000;
    std::string bind_address     = "127.0.0.1";
};
```

All settings are configurable via command-line arguments (`-p`, `-t`, `-b`).

#### Server Class — Ownership Model

The server owns all subsystems as member variables:
```cpp
ServerConfig                config_;
Storage                     storage_;           // the data store
std::unique_ptr<ThreadPool> pool_;              // worker threads
socket_t                    server_socket_;     // listening socket
std::atomic<bool>           running_;           // lifecycle flag
std::atomic<size_t>         connected_clients_; // active connection count
std::atomic<size_t>         total_connections_; // cumulative stats
std::atomic<size_t>         total_commands_;    // cumulative stats
std::chrono::steady_clock::time_point start_time_;
```

`std::unique_ptr<ThreadPool>` is used instead of a direct member because the pool is created in the constructor body (needs `config_.thread_pool_size`) and must be destroyed before the platform cleanup in the destructor.

#### Platform Abstraction — Cross-Platform Sockets

Socket types and close functions differ between Windows and POSIX. A dedicated header `include/platform.h` provides a single source of truth for all socket abstractions, shared by both the server and the CLI client:

```cpp
// include/platform.h
#ifdef _WIN32
    using socket_t = SOCKET;
    constexpr socket_t kInvalidSocket = INVALID_SOCKET;
    inline int closeSocket(socket_t s) { return closesocket(s); }
#else
    using socket_t = int;
    constexpr socket_t kInvalidSocket = -1;
    inline int closeSocket(socket_t s) { return ::close(s); }
#endif
```

Using `constexpr` constants and `inline` functions instead of preprocessor macros (`#define`) provides type safety, debugger visibility, and proper scoping. Both `include/server.h` and `examples/simple_client.cpp` include `platform.h` — no duplicated socket definitions anywhere in the codebase. `utils::initPlatform()` calls `WSAStartup()` on Windows (required before any Winsock call); `utils::cleanupPlatform()` calls `WSACleanup()`.

#### `start()` — Socket Setup and Accept Loop

1. Create a TCP socket (`AF_INET`, `SOCK_STREAM`)
2. Set `SO_REUSEADDR` — allows fast restart without "address already in use" errors
3. Bind to the configured address and port via `inet_pton` + `bind()`
4. `listen(SOMAXCONN)` — start accepting connections
5. Print the startup banner with port, thread count, and bind address
6. Enter the accept loop

#### `acceptLoop()` — Connection Dispatch

```cpp
void Server::acceptLoop() {
    while (running_) {
        socket_t client = ::accept(server_socket_, ...);
        if (client == kInvalidSocket) { ... continue; }
        if (connected_clients_ >= config_.max_clients) {
            // Send error response and close
            continue;
        }
        ++total_connections_;
        ++connected_clients_;
        pool_->submit([this, client]() { handleClient(client); });
    }
}
```

The accept loop runs on the main thread. Each accepted client socket is dispatched to the thread pool via `submit()`, where a worker thread runs `handleClient(client)`. The max-clients check prevents thread pool starvation under load.

#### `handleClient()` — Per-Client Session

```cpp
void Server::handleClient(socket_t client_socket) {
    char buffer[4096];
    std::string partial;
    bool quit = false;
    while (running_ && !quit) {
        int bytes = ::recv(client_socket, buffer, 4095, 0);
        if (bytes <= 0) break;
        partial += buffer;
        // Process every complete line
        while ((pos = partial.find('\n')) != std::string::npos) {
            // Extract line, parse command, execute, send response
            if (cmd.name == "QUIT") quit = true;
        }
    }
    closeSocket(client_socket);
    --connected_clients_;
}
```

Each client session is a loop:
1. `recv()` bytes into a buffer; append to `partial` accumulator
2. Extract complete lines (delimited by `\n`) from `partial`
3. Detect RESP multi-bulk (`*`) vs inline commands
4. Parse via `Protocol::parse()`, execute via `executeCommand()`, send response via `send()`
5. If the command is `QUIT`, set the `quit` flag — the outer `while` condition exits the loop cleanly
6. On disconnect (bytes ≤ 0), close the socket and decrement the client counter

The `partial` buffer handles TCP fragmentation — a single `recv()` may contain partial messages, which are accumulated until a complete line is available.

#### `executeCommand()` — Command Dispatcher

A series of `if` checks on `cmd.name`:
```cpp
if (cmd.name == "SET") { ... }
if (cmd.name == "GET") { ... }
if (cmd.name == "INCR") { ... }
// ... 22 command handlers
```

Each handler:
1. Validates argument count (returns `Protocol::error(...)` on mismatch)
2. Calls the corresponding `storage_` method
3. Wraps the result in the appropriate RESP response type

For example, `SET key value [EX sec] [NX]` checks for the optional `EX` flag (case-insensitive comparison after uppercasing) to call `setex()`, or the `NX` flag to call `setnx()`, or the plain `set()`.

#### `handleInfo()` — Server Statistics

Returns a Redis-compatible INFO string with sections:
- **Server**: version, port, uptime
- **Clients**: connected clients, total connections received
- **Stats**: total commands processed, total storage operations
- **Keyspace**: key count
- **ThreadPool**: pool size, pending task count

#### Signal Handling and Entry Point (`main.cpp`)

```cpp
static kvstore::Server* g_server = nullptr;
static void signalHandler(int) {
    if (g_server) g_server->stop();
}
int main(int argc, char* argv[]) {
    // Parse CLI args into ServerConfig
    std::signal(SIGINT, signalHandler);
    kvstore::Server server(config);
    g_server = &server;
    server.start();  // blocking
}
```

`SIGINT` (Ctrl+C) triggers `server.stop()`, which sets `running_ = false` and closes the listening socket. The closed socket causes `accept()` to return `kInvalidSocket`, breaking the accept loop. The destructor then joins the thread pool and cleans up platform resources.

---

### 4.5 CLI Client

**File:** `examples/simple_client.cpp`

A standalone TCP client that connects to the KVStore server and provides an interactive command-line interface.

#### Connection Setup
Creates a TCP socket using `platform.h` abstractions (`socket_t`, `kInvalidSocket`, `closeSocket()`), connects to the configured host:port via `inet_pton` + `connect()`. Includes platform-specific Winsock initialization on Windows.

#### Command Loop
```
host:port> SET user:1 alice
OK
host:port> GET user:1
"alice"
host:port> KEYS user:*
1) "user:1"
```

1. Read a line from stdin
2. Append `\r\n` and `send()` over TCP
3. `recv()` the response
4. Pretty-print via `prettyResp()` — a function that parses RESP responses and formats them in the `redis-cli` style:
   - Simple string: printed directly
   - Error: prefixed with `(error)`
   - Integer: prefixed with `(integer)`
   - Bulk string: wrapped in double quotes
   - Null: printed as `(nil)`
   - Array: numbered elements (`1)`, `2)`, ...)
5. Exit on `QUIT` or Ctrl+C

---

### 4.6 Platform Utilities

**Files:** `include/utils.h`, `src/utils.cpp`

Provides cross-platform helpers:

- **`initPlatform()`** / **`cleanupPlatform()`** — call `WSAStartup()` / `WSACleanup()` on Windows; no-ops on POSIX. Ensures Winsock is initialized before any socket call.
- **`formatUptime(seconds)`** — converts a `chrono::seconds` duration to a human-readable string like `"2d 3h 15m 42s"`, used in the INFO command.
- **`formatBytes(bytes)`** — converts a byte count to `"1.23 MB"` format using a unit escalation loop (`B → KB → MB → GB → TB`).

---

## 5. Command Implementation (Command by Command)

---

### 5.1 PING / ECHO

**PING**: Returns `+PONG\r\n` if no argument, or the bulk string of the argument if one is provided. Used for connectivity testing and latency measurement.

**ECHO**: Returns the first argument as a bulk string. Error if no argument.

---

### 5.2 SET / SETNX / SETEX

**SET key value [EX seconds] [NX]**:
The dispatcher checks for optional flags (case-insensitive):
- `EX seconds` — calls `storage_.setex(key, value, seconds)`, which computes `now() + seconds` as the expiry
- `NX` — calls `storage_.setnx(key, value)`, which only inserts if the key doesn't exist; returns `+OK\r\n` on success, `$-1\r\n` (nil) on failure

Without flags, calls `storage_.set(key, value)` — unconditional insert/overwrite with no expiry.

**SETNX key value**: Standalone set-if-not-exists. Returns `:1\r\n` on success, `:0\r\n` on failure. Implemented via `storage_.setnx()`.

---

### 5.3 GET

**GET key**: Calls `storage_.get(key)`. If the key exists and is not expired, returns its value as a bulk string. If missing or expired, returns null bulk string (`$-1\r\n`).

The `get()` implementation uses two-phase locking:
1. **Shared lock** — fast path: if key exists and not expired, return value (concurrent with other readers)
2. **If expired** — drop shared lock, acquire unique lock, erase the entry, return `nullopt`

This avoids taking an exclusive lock on every read operation.

---

### 5.4 DEL / EXISTS

**DEL key [key ...]**: Calls `storage_.del(keys)` which acquires a unique lock and erases each key. Returns the count of actually deleted keys as an integer response.

**EXISTS key [key ...]**: Calls `storage_.exists(keys)` which acquires a shared lock and counts non-expired matches. Returns the count as an integer.

---

### 5.5 KEYS

**KEYS pattern**: Calls `storage_.keys(pattern)` which iterates the entire map under a shared lock, filters by the glob pattern matcher, and returns matching non-expired keys. Response is a RESP array of bulk strings.

The glob matcher supports:
- `*` — matches any sequence of characters (including empty)
- `?` — matches exactly one character
- Literal characters — exact match

Examples: `KEYS *` returns all keys; `KEYS user:*` returns keys starting with `user:`; `KEYS a?` returns two-character keys starting with `a`.

---

### 5.6 MSET / MGET

**MSET k1 v1 k2 v2 ...**: Validates argument count is even, then calls `storage_.set(k, v)` for each pair. Note: each `set()` call acquires its own lock, so MSET is not fully atomic across all keys — but each individual SET is atomic.

**MGET k1 k2 ...**: Calls `storage_.get(k)` for each key. Returns a RESP array where each element is either a bulk string (key exists) or null bulk string (key missing/expired).

---

### 5.7 APPEND / STRLEN

**APPEND key value**: Calls `storage_.append(key, value)`. If the key exists and is not expired, concatenates the value to the existing string. If the key doesn't exist, creates it with the given value. Returns the new length as an integer.

**STRLEN key**: Calls `storage_.strlen(key)`. Returns 0 for missing keys, or the length of the stored value.

---

### 5.8 INCR / DECR / INCRBY

**INCR key**: Increments the integer value by 1. Calls `storage_.incr(key)` which delegates to `incrby(key, 1)`.

**DECR key**: Decrements by 1. Calls `storage_.decr(key)` which delegates to `incrby(key, -1)`.

**INCRBY key amount**: Increments by an arbitrary integer. Parses the amount via `std::stoll`. If the current value is not a valid integer, returns an error response. If the key doesn't exist, starts from 0. The operation is atomic under a unique lock.

All numeric operations store the result as a string (via `std::to_string`), maintaining the invariant that all values are strings at the storage level.

---

### 5.9 EXPIRE / TTL / PERSIST

**EXPIRE key seconds**: Sets a TTL on an existing key. Returns `:1` on success, `:0` if key doesn't exist.

**TTL key**: Returns the remaining time to live:
- `:N` — remaining seconds
- `:-1` — key exists but has no expiry
- `:-2` — key doesn't exist

**PERSIST key**: Removes the TTL from a key, making it permanent. Returns `:1` on success, `:0` if key doesn't exist or already has no TTL.

---

### 5.10 DBSIZE / FLUSHALL

**DBSIZE**: Returns the number of non-expired keys in the store. Iterates the map under a shared lock, skipping expired entries.

**FLUSHALL**: Clears the entire map under a unique lock. Returns `+OK\r\n`.

---

### 5.11 INFO

**INFO**: Returns a multi-line bulk string with server statistics formatted as `key:value` pairs, grouped into sections:
- `# Server` — version, port, uptime
- `# Clients` — connected/total connections
- `# Stats` — total commands, total ops
- `# Keyspace` — key count
- `# ThreadPool` — pool size, pending tasks

Compatible with Redis INFO format, parseable by Redis monitoring tools.

---

### 5.12 QUIT

**QUIT**: Returns `+OK\r\n` and sets a `quit` flag in `handleClient()`. The outer `while (running_ && !quit)` loop exits cleanly on the next iteration, closing the socket and decrementing the client counter.

---

## 6. Detailed Source File Descriptions

### `include/storage.h`
Declares the `Storage` class and `ValueEntry` struct. Public API: `set`, `setex`, `setnx`, `get`, `del`, `exists`, `keys`, `append`, `strlen`, `expire`, `ttl`, `persist`, `incr`, `decr`, `incrby`, `dbsize`, `flushall`, `getOpsCount`. Private: `evictionLoop`, `isExpired`, `matchPattern`. Non-copyable, non-movable. ~80 lines.

### `src/storage.cpp`
Full implementation of the storage engine. ~230 lines. Implements all string, TTL, numeric, and server commands. Contains the eviction loop, expiration check, and glob pattern matcher. Every public method acquires either a `shared_lock` (read) or `unique_lock` (write) before accessing `data_`.

### `include/thread_pool.h`
Declares the `ThreadPool` class. Template `submit()` method (must stay in header). Public API: `submit`, `getThreadCount`, `getQueueSize`. ~75 lines including the template implementation.

### `src/thread_pool.cpp`
Constructor (launches worker threads with the wait-dequeue-execute loop) and destructor (stop + notify_all + join). `getQueueSize()`. ~45 lines.

### `include/protocol.h`
Declares the `Protocol` class (all static methods) and `Command` struct. Parsing: `parse`. Builders: `simpleString`, `error`, `integer`, `bulkString`, `nullBulkString`, `array`, `nullArray`. Private: `parseInline`, `parseResp`, `trim`, `toUpper`. ~45 lines.

### `src/protocol.cpp`
Implements inline and RESP parsing, all response builders. Inline parser handles single-quoted, double-quoted, and bare-word tokens. RESP parser reads `*N\r\n` + `$len\r\n data\r\n` sequences. ~130 lines.

### `include/platform.h`
Cross-platform socket abstraction header. Defines `socket_t`, `kInvalidSocket` (`constexpr`), and `closeSocket()` (`inline` function) with `#ifdef _WIN32` / POSIX branching. Included by both `server.h` and `simple_client.cpp` — single source of truth, no duplicated socket definitions. ~35 lines.

### `include/server.h`
Declares `ServerConfig` struct and `Server` class. Includes `platform.h` for socket type abstraction. Server owns: `config_`, `storage_`, `pool_` (unique_ptr), `server_socket_`, `running_`, connection stats. Private methods: `acceptLoop`, `handleClient`, `executeCommand`, `handleInfo`. ~75 lines.

### `src/server.cpp`
The largest file (~420 lines). Uses `kInvalidSocket` and `closeSocket()` from `platform.h` throughout (no preprocessor macros for socket operations). Implements:
- Lifecycle: constructor (platform init + pool creation), destructor (stop + cleanup)
- `start()` — socket creation, bind, listen, startup banner, accept loop
- `stop()` — sets running flag, closes listening socket
- `acceptLoop()` — accepts connections, dispatches to thread pool
- `handleClient()` — per-client recv loop with `quit` flag for clean QUIT handling (no `goto`)
- `executeCommand()` — 22 command handlers with argument validation and RESP response construction
- `handleInfo()` — builds the INFO response string with server stats

### `src/main.cpp`
Server entry point (~65 lines). Parses CLI arguments (`-p`, `-t`, `-b`, `-h`). Installs `SIGINT`/`SIGTERM` handlers for graceful shutdown. Creates `Server` and calls `start()` (blocking).

### `src/utils.cpp`
~55 lines. Implements `formatUptime` (days/hours/mins/secs string), `formatBytes` (human-readable byte count), `initPlatform` (WSAStartup on Windows), `cleanupPlatform` (WSACleanup on Windows).

### `include/utils.h`
Declares utility functions. ~25 lines.

### `examples/simple_client.cpp`
~190 lines. Standalone CLI client. Includes `platform.h` for cross-platform socket abstraction (no inline `#ifdef` blocks). `connect()`, stdin read loop, `send()`/`recv()`, `prettyResp()` RESP response formatter. Supports `--host` and `--port` arguments.

### `tests/test_storage.cpp`
~240 lines. 25 unit tests covering: basic CRUD (SET/GET/DEL/EXISTS/KEYS), SETNX, APPEND, STRLEN, INCR/DECR/INCRBY (including non-integer error), EXPIRE/TTL/SETEX/PERSIST, actual expiration after sleep, DBSIZE, FLUSHALL, 3 concurrency tests (concurrent SET 8×2000 keys, concurrent mixed R/W 4+4 threads, concurrent INCR 8×5000 on single key).

### `bench/benchmark.cpp`
~140 lines. Measures ops/sec and µs/op for SET, GET, mixed R/W 80/20, and contended INCR across 1/2/4/8 threads with 200,000 operations. Uses `std::chrono::high_resolution_clock` for timing.

---

## 7. Concurrency Model Design

The concurrency model has three levels:

### Level 1: Thread Pool — Task Parallelism

The thread pool provides task-level parallelism. Each client connection is a task. Workers dequeue tasks from a shared queue protected by a `std::mutex`. The `std::condition_variable` ensures workers sleep when idle and wake on new tasks — no busy-waiting.

**Producer**: The accept loop calls `pool_->submit(handleClient)`.
**Consumer**: Worker threads dequeue and execute `handleClient`.

The pool size is fixed at startup (`-t` flag, default 4). This bounds the maximum concurrency and prevents thread explosion under high connection rates.

### Level 2: Reader/Writer Lock — Data Parallelism

The storage engine uses `std::shared_mutex` to allow concurrent read access:

| Operation | Lock Type | Concurrency |
|---|---|---|
| `get()`, `exists()`, `keys()`, `ttl()`, `strlen()`, `dbsize()` | `std::shared_lock` (reader) | Multiple readers in parallel |
| `set()`, `setex()`, `setnx()`, `del()`, `incr()`, `expire()`, `persist()`, `flushall()`, `append()` | `std::unique_lock` (writer) | Exclusive — blocks all other readers and writers |

This reader/writer lock is critical for throughput. In a typical workload (80% reads, 20% writes), most operations can execute in parallel. Only writes require exclusive access.

### Level 3: Atomic Operations — Lock-Free Stats

`std::atomic<size_t>` is used for:
- `ops_count_` — incremented on every storage operation (no lock contention for stats tracking)
- `connected_clients_` — incremented on accept, decremented on disconnect
- `total_connections_`, `total_commands_` — cumulative counters
- `running_` (`atomic<bool>`) — lifecycle flag, set by the main thread, read by workers and the eviction thread

Atomics avoid the need for a mutex on these hot-path counters.

### Lock Ordering and Deadlock Prevention

The system has exactly one lock per subsystem:
- `Storage::mutex_` — protects `data_`
- `ThreadPool::queue_mutex_` — protects `tasks_`

No operation ever holds both locks simultaneously, so deadlock is impossible by construction.

### The `get()` Two-Phase Lock Pattern

```cpp
std::optional<std::string> Storage::get(const std::string& key) {
    {
        std::shared_lock lock(mutex_);           // Phase 1: read
        auto it = data_.find(key);
        if (it == data_.end()) return std::nullopt;
        if (!isExpired(it->second)) return it->second.value;
    }
    std::unique_lock lock(mutex_);               // Phase 2: write (only if expired)
    auto it = data_.find(key);
    if (it != data_.end() && isExpired(it->second))
        data_.erase(it);
    return std::nullopt;
}
```

Phase 1 uses a shared lock for the common case (key exists, not expired). Only when a key is found to be expired does Phase 2 acquire an exclusive lock to erase it. The iterator is re-acquired in Phase 2 because the map may have been modified between the two phases (another thread could have deleted the key or the eviction thread could have erased it).

---

## 8. TTL & Expiration Design

### Expiration Semantics

Each `ValueEntry` optionally carries an `expiry` time point (`std::chrono::steady_clock::time_point`). The `has_expiry` flag distinguishes "no TTL" from "expired at epoch" (though in practice, epoch is far in the past).

`isExpired()` returns `true` iff `has_expiry && now() > expiry`.

### Dual Eviction Strategy

**1. Lazy Eviction** — on every `get()`:
If the key is found but expired, it is erased immediately (after upgrading to a write lock). The caller sees `nullopt` — as if the key didn't exist. This ensures expired keys are never returned to clients.

Other read operations (`exists()`, `keys()`, `strlen()`, `dbsize()`, `ttl()`) check `isExpired()` and skip expired entries, but do not erase them (they only hold read locks). This is acceptable because:
- The background evictor will clean them up within 1 second
- Erasing during a shared-lock operation would require an exclusive lock, which could introduce contention

**2. Active Eviction** — background sweep:
A dedicated thread sleeps for 1 second, then acquires a unique lock and scans the entire map. Expired entries are erased. This prevents memory growth from keys that are set with TTL but never read — without this, they would accumulate indefinitely.

### Why Both Strategies Are Needed

| Strategy | Covers | Limitation |
|---|---|---|
| Lazy only | Keys that are actively read | Write-once keys accumulate forever |
| Active only | All keys | Up to 1 second of stale data between sweeps |
| Both (dual) | All keys, minimal staleness | Best of both approaches |

This mirrors Redis's own approach of lazy deletion + periodic random sampling.

---

## 9. Error Handling Strategy

**Protocol errors**: If a command has the wrong number of arguments, `executeCommand()` returns `Protocol::error("wrong number of arguments for 'cmd' command")`.

**Type errors**: `INCR`/`DECR`/`INCRBY` on a non-integer value — `std::stoll` throws, caught by `incrby()` which returns `std::nullopt`, translated to `Protocol::error("value is not an integer or out of range")`.

**Connection errors**: `recv()` returning 0 or negative — `handleClient()` breaks out of the loop, closes the socket, and decrements the connection counter. No crash, no exception — the worker thread returns to the pool.

**Socket errors**: `accept()` returning `kInvalidSocket` while `running_` is true — logged as a warning, loop continues. If `running_` is false (shutdown), silently ignored.

**Server startup errors**: `bind()` or `listen()` failure — throws `std::runtime_error`, caught in `main()`, prints `[FATAL]` message and exits with code 1.

**Thread pool errors**: `submit()` on a stopped pool throws `std::runtime_error`. This shouldn't happen in normal operation because `stop()` is called only during shutdown.

**Robustness**: The server never crashes from a client-side error. Bad commands return error responses. Disconnections are handled gracefully. The accept loop continues even if individual connections fail.

---

## 10. Testing Architecture

**Test runner** (`test_storage.cpp`):
A lightweight custom test framework using macros:
```cpp
#define TEST(name)  static void test_##name(); ...
#define ASSERT(expr) if (!(expr)) throw std::runtime_error("assertion failed: " #expr)
```

The `TEST` macro generates a test function and a runner function that catches exceptions and updates pass/fail counters. The `main()` function calls all runners in sequence and prints the final tally.

**Test categories (25 tests)**:

| Category | Tests | Coverage |
|---|---|---|
| Basic CRUD | 5 | `set_and_get`, `get_missing_key`, `overwrite_key`, `setnx`, `del_keys` |
| Key operations | 4 | `exists`, `keys_star`, `keys_prefix_glob`, `keys_question_mark` |
| String operations | 3 | `append_existing`, `append_new`, `strlen_cmd` |
| Numeric operations | 4 | `incr_from_zero`, `incr_decr_sequence`, `incrby`, `incr_non_integer` |
| TTL operations | 4 | `expire_and_ttl`, `setex_ttl`, `persist`, `key_expires_after_sleep` |
| Server operations | 2 | `dbsize`, `flushall` |
| **Concurrency** | **3** | `concurrent_set`, `concurrent_read_write`, `concurrent_incr` |

**Concurrency tests — detailed**:

1. **`concurrent_set`**: 8 threads, each setting 2,000 unique keys (16,000 total). Asserts `dbsize() == 16000`. Validates that no keys are lost under concurrent writes — all writes complete and are visible.

2. **`concurrent_read_write`**: Pre-populates 2,000 keys. Launches 4 writer threads (each updates all 2,000 keys) and 4 reader threads (each reads all 2,000 keys). Asserts `reads > 0` — verifies that readers see data even under concurrent writes. The shared mutex prevents data races.

3. **`concurrent_incr`**: 8 threads, each incrementing a single key 5,000 times (40,000 total). Asserts the final value equals `"40000"`. This is the strongest correctness test — it verifies that the unique lock on `incrby()` serializes all increments correctly, with no lost updates.

---

## 11. Benchmarking Architecture

**File:** `bench/benchmark.cpp`

The benchmark measures raw storage engine throughput — no network overhead, no protocol parsing.

**Benchmark structure**:
```cpp
struct BenchResult {
    std::string name;
    int         threads;
    int         total_ops;
    double      ops_per_sec;
    double      avg_latency_us;
};
```

Each benchmark function:
1. Divides `ops` (200,000) evenly across `thr` threads
2. Records `high_resolution_clock::now()` as `t0`
3. Launches `thr` threads, each performing `ops/thr` operations
4. Joins all threads
5. Computes elapsed time, ops/sec, and average latency in microseconds

**Four benchmarks** at each thread count (1, 2, 4, 8):

| Benchmark | Operation | Pattern |
|---|---|---|
| **SET** | `s.set("k_" + i, "val_" + i)` | Sequential unique keys — measures write throughput under exclusive lock |
| **GET** | `s.get("k_" + i)` | Sequential lookups — measures read throughput under shared lock |
| **Mixed R/W** | 80% `get()`, 20% `set()` — random keys | Realistic workload — shows shared_mutex benefit |
| **INCR** | `s.incr("bench_ctr")` — single contended key | Worst-case scenario — all threads contend on one lock |

**Why these four benchmarks matter**:
- **SET** scales poorly with threads (exclusive lock contention)
- **GET** scales well (shared lock allows parallelism)
- **Mixed** shows the net effect of reader/writer lock strategy
- **INCR** is the worst case — demonstrates the cost of lock contention

---

## 12. Build System

**`CMakeLists.txt`**:
- `cmake_minimum_required(VERSION 3.16)`
- `project(kvstore VERSION 1.0.0 LANGUAGES CXX)`
- `set(CMAKE_CXX_STANDARD 17)` — C++17 required
- `set(CMAKE_CXX_EXTENSIONS OFF)` — strict ISO C++17 (no GNU extensions)
- `find_package(Threads REQUIRED)` — links `pthread` on Linux
- Compiler warnings: `-Wall -Wextra -Wpedantic` (GCC/Clang) or `/W4` (MSVC)
- `enable_testing()` + `add_test(NAME unit_tests COMMAND kvstore-tests)` — CTest integration

**Five build targets**:

| Target | Type | Sources | Links |
|---|---|---|---|
| `kvstore_lib` | Static library | `storage.cpp`, `thread_pool.cpp`, `protocol.cpp`, `server.cpp`, `utils.cpp` | `Threads::Threads`, `ws2_32` (Windows) |
| `kvstore-server` | Executable | `main.cpp` | `kvstore_lib` |
| `kvstore-cli` | Executable | `simple_client.cpp` | `Threads::Threads`, `ws2_32` (Windows) |
| `kvstore-tests` | Executable | `test_storage.cpp` | `kvstore_lib` |
| `kvstore-bench` | Executable | `benchmark.cpp` | `kvstore_lib` |

**Core library pattern**: All reusable code is compiled into `kvstore_lib` (static library). Server, tests, and benchmarks link against it. The CLI client is standalone (doesn't need the server code — it only uses sockets).

**Platform handling**: `if(WIN32)` conditionally links `ws2_32` (Winsock library).

**Build procedure**:
```bash
mkdir build && cd build
cmake ..
cmake --build . --config Release
```

**Zero external dependencies**: no `FetchContent`, no `ExternalProject`, no vendored libraries. The only includes are from the C++17 standard library and platform socket headers.

---

## 13. Key Design Decisions and Rationale

| Decision | Alternative Considered | Rationale for Choice |
|---|---|---|
| `std::shared_mutex` for reader/writer lock | `std::mutex` (exclusive only) | Allows concurrent reads — critical for read-heavy workloads (80%+ reads in typical KV usage) |
| `std::unordered_map` for data store | `std::map` (ordered), concurrent hash map | O(1) average lookup; no range queries needed; standard library — no external dependency |
| `std::chrono::steady_clock` for TTL | `system_clock` | Monotonic — immune to wall-clock adjustments (NTP, daylight saving); expiration is a relative duration, not an absolute time |
| Dual eviction (lazy + active) | Lazy only, active only | Lazy ensures correctness (never return expired data); active prevents memory leaks (clean up unreferenced expired keys) |
| Fixed thread pool | Thread-per-connection, event loop | Bounded concurrency (no thread explosion); demonstrates producer-consumer pattern; reuses threads across connections |
| `std::packaged_task` + `std::future` in `submit()` | Raw `std::function<void()>` only | Type-safe return channel; callers can optionally wait for results; more expressive API |
| `std::atomic<bool>` for `running_` flag | `bool` + mutex, `std::atomic_flag` | Read from multiple threads without locking; `atomic<bool>` is clearer than `atomic_flag` (no test-and-set semantics needed) |
| RESP protocol | Custom text protocol, gRPC, HTTP | Redis-compatible — use any existing Redis client; simple to parse; efficient wire format |
| Inline + RESP dual parsing | RESP only | Inline commands allow `telnet` usage and direct typing; RESP handles production Redis clients |
| Non-copyable `Storage` | Default copy/move | `Storage` owns a background thread and a mutex — neither can be safely copied/moved; explicit `= delete` prevents subtle bugs |
| String values only (like Redis) | Typed values (`std::variant`) | RESP protocol is string-based; integer operations parse/serialize on demand; matches Redis semantics |
| `std::optional<long long>` for INCR return | Throw exception on non-integer | `std::optional` is a clean "success or failure" signal; no exception overhead on the error path; the server translates to an error response |
| `bool quit` flag in `handleClient` for QUIT | `goto done`, `break` from inner loop | A `quit` flag checked in the outer `while` condition (`running_ && !quit`) provides structured control flow — cleaner than `goto` and unambiguous unlike `break` (which only exits the inner loop) |
| `SO_REUSEADDR` on server socket | No option | Prevents "address already in use" errors on quick restart; standard practice for server sockets |
| Global `g_server` pointer for signal handler | Pass via `sigaction` context | `std::signal` doesn't support context parameters; a file-static global pointer is the standard C/C++ pattern for signal handler state |
| `platform.h` with `constexpr`/`inline` abstractions | Preprocessor macros (`#define`), abstract socket class | A single shared header (`platform.h`) with `constexpr kInvalidSocket` and `inline closeSocket()` provides type safety and debugger visibility over macros, while avoiding the over-engineering of a full abstract socket class |

---

*End of Project Report*
