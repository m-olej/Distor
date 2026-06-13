# Distor — Distributed Monitor: Technical Documentation

## Table of Contents

1. [System Overview](#1-system-overview)
2. [Architecture](#2-architecture)
3. [Protocol Buffer Schema](#3-protocol-buffer-schema)
4. [Rust Client Library (`distor-core`)](#4-rust-client-library-distor-core)
5. [Elixir Daemon (Server)](#5-elixir-daemon-server)
6. [Concurrency Model & Synchronization Primitives](#6-concurrency-model--synchronization-primitives)
7. [Failure Prevention & Fault Tolerance](#7-failure-prevention--fault-tolerance)
8. [Distributed Deployment Strategy](#8-distributed-deployment-strategy)
9. [Scenario Walkthroughs](#9-scenario-walkthroughs)
10. [Testing Strategy](#10-testing-strategy)

---

## 1. System Overview

Distor is a distributed synchronization mechanism (Monitor) that provides mutual exclusion and condition variable semantics to application processes across a cluster. It follows the **Per-Host Daemon Proxy Pattern**: lightweight Rust client libraries communicate with a co-located Elixir daemon over Unix Domain Sockets (UDS), while the Elixir daemons form a distributed mesh and coordinate lock ownership transparently.

### Design Goals

- **Language-agnostic synchronization**: Application code is written in Rust; distributed coordination is written in Elixir. The two are decoupled by a Protobuf/gRPC contract.
- **Transparency**: Rust clients are completely unaware that their locks may be negotiated across a multi-node cluster. The distribution boundary is invisible.
- **Crash safety**: A crashed client holding a lock does not block progress. Server-side TTL-based lease eviction guarantees eventual lock release.
- **Reentrancy**: The same execution context (host + PID + thread) can acquire the same lock recursively without deadlocking.
- **Mesa-semantic condition variables**: `wait()` atomically releases the lock and blocks; `signal()` moves waiters to the lock queue without transferring ownership (signal-and-continue).

### Technology Stack

| Layer | Technology | Role |
|-------|-----------|------|
| Client library | Rust, `tokio`, `tonic`, `prost` | Async gRPC client over UDS |
| IPC | Unix Domain Sockets + gRPC | Local, zero-copy transport |
| Schema | Protocol Buffers v3 | Single source of truth for all messages |
| Daemon | Elixir, OTP `GenServer` | Lock state machine, lease management |
| Cluster mesh | `libcluster` | Automatic node discovery and TCP mesh |
| Cluster singletons | `Horde` (Registry + DynamicSupervisor) | CRDT-based distributed process registry |
| Token persistence | `:mnesia` | Distributed real-time database for fencing tokens |

---

## 2. Architecture

### 2.1 The Proxy Pattern

```
┌─────────────────────────────────────────────────────────────────┐
│  Host A                                                         │
│                                                                 │
│  ┌──────────────┐     UDS (/tmp/distor.sock)     ┌───────────┐  │
│  │ Rust Worker 1 │ ─────────────────────────────▶ │           │  │
│  └──────────────┘       gRPC (tonic)              │  Elixir   │  │
│  ┌──────────────┐                                 │  Daemon   │  │
│  │ Rust Worker 2 │ ─────────────────────────────▶ │           │  │
│  └──────────────┘                                 │ (Cowboy/  │  │
│  ┌──────────────┐                                 │  gRPC)    │  │
│  │ Rust Worker 3 │ ─────────────────────────────▶ │           │  │
│  └──────────────┘                                 └─────┬─────┘  │
│                                                         │        │
└─────────────────────────────────────────────────────────┼────────┘
                                                          │
                                              BEAM Distribution
                                             (Erlang TCP Mesh)
                                                          │
┌─────────────────────────────────────────────────────────┼────────┐
│  Host B                                                 │        │
│                                                   ┌─────┴─────┐  │
│  ┌──────────────┐     UDS                         │  Elixir   │  │
│  │ Rust Worker 4 │ ─────────────────────────────▶ │  Daemon   │  │
│  └──────────────┘                                 └───────────┘  │
└─────────────────────────────────────────────────────────────────┘
```

**Key insight**: The Rust clients never open a TCP connection. All distributed complexity is absorbed by the Elixir daemons communicating over the Erlang distribution protocol.

### 2.2 Supervision Tree

```
Server.Supervisor (:one_for_one)
├── Cluster.Supervisor             # libcluster — node discovery
├── Horde.Registry                 # Distributed process registry (CRDT)
│   name: Server.MonitorRegistry
├── Horde.DynamicSupervisor        # Distributed process supervisor (CRDT)
│   name: Server.MonitorSupervisor
└── GRPC.Server.Supervisor         # Cowboy HTTP/2 on UDS
    └── Server.Endpoint
        └── Server.MonitorService  # gRPC controller
```

Each `MonitorWorker` GenServer is started on-demand by `Horde.DynamicSupervisor` and registered in `Horde.Registry` under its `{namespace, name}` key. Horde guarantees at most one worker per key across the entire cluster.

### 2.3 Source Layout

```
distor/
├── proto/
│   └── monitor.proto              # Protobuf schema (single source of truth)
├── client/
│   ├── distor-core/               # Rust client library
│   │   ├── src/
│   │   │   ├── lib.rs             # Public API re-exports
│   │   │   ├── daemon.rs          # UDS gRPC connection
│   │   │   ├── resource.rs        # DistributedResource (acquire/release)
│   │   │   ├── guard.rs           # MonitorGuard (RAII + heartbeat + condvar)
│   │   │   ├── identity.rs        # ExecutionContext builder
│   │   │   └── error.rs           # MonitorError enum
│   │   └── build.rs               # tonic-prost codegen
│   └── distor-demo/               # Demo scenarios
├── server/
│   └── lib/
│       ├── server/
│       │   ├── application.ex     # OTP application + supervision tree
│       │   ├── endpoint.ex        # GRPC.Endpoint
│       │   ├── monitor_service.ex # gRPC controller (routes to workers)
│       │   ├── monitor_worker.ex  # GenServer state machine (lock logic)
│       │   └── token_store.ex     # Mnesia fencing token persistence
│       └── distributed_monitor/
│           └── v1/
│               └── monitor.pb.ex  # Generated protobuf modules
└── demo/                          # Bash scenario scripts
```

---

## 3. Protocol Buffer Schema

The schema (`proto/monitor.proto`) defines five RPC methods on the `LocalMonitorDaemon` service:

```protobuf
service LocalMonitorDaemon {
  rpc AcquireLock(AcquireRequest)           returns (AcquireResponse);
  rpc ReleaseLock(ReleaseRequest)           returns (ReleaseResponse);
  rpc MaintainLease(stream HeartbeatRequest) returns (stream HeartbeatResponse);
  rpc WaitCondition(WaitRequest)            returns (stream WaitWakeup);
  rpc SignalCondition(SignalRequest)        returns (SignalResponse);
}
```

### Core Message Design Decisions

**`ExecutionContext`** — Uniquely identifies a thread across the distributed system using `{host_id, process_id, thread_id}`. This triple is the reentrant lock ownership key. Two requests from the same thread are treated as reentrancy; two requests from different threads on the same host are treated as contention.

**`lease_id` (Fencing Token)** — A strictly monotonically increasing `uint64`. This is *not* a UUID. It serves as a [fencing token](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html) that downstream resources can use to reject stale writes. If a lock is granted with token `5`, any resource that has already seen token `6` can reject the write.

**`idempotency_key`** — Every state-mutating RPC carries a random key generated by the client. The server caches responses keyed by this value (up to 100 entries). This distinguishes network retries (same key → return cached response) from intentional recursive calls (different key → increment reentrancy depth).

**`ttl_ms`** — A relative time-to-live, never an absolute timestamp. The server uses `Process.send_after/3` with the local monotonic clock. This avoids clock skew issues across nodes.

---

## 4. Rust Client Library (`distor-core`)

### 4.1 Public API

The library exposes three types:

```rust
// Connect to a named monitor resource
let resource = DistributedResource::new("production", "database").await?;

// Acquire the lock (blocks until granted)
let mut guard = resource.acquire().await?;

// Inspect the fencing token
println!("Token: {}", guard.fencing_token());

// Condition variable operations
guard.wait("data-ready").await?;           // atomically release + wait
guard.signal("data-ready").await?;         // wake one waiter
guard.signal_all("data-ready").await?;     // wake all waiters

// Explicit release
guard.release().await?;
// OR: implicit fire-and-forget release via Drop
```

### 4.2 `DaemonClient` — UDS Transport

The client connects to the Elixir daemon over a Unix Domain Socket at `/tmp/distor.sock`. This uses `tonic`'s `Endpoint::connect_with_connector` with a custom `tower::service_fn` that wraps a `tokio::net::UnixStream` in `hyper_util::rt::TokioIo`:

```rust
let channel = Endpoint::from_static("http://[::]:50051")
    .connect_with_connector(service_fn(move |_: Uri| {
        let path = path.clone();
        async move {
            let stream = tokio::net::UnixStream::connect(path).await?;
            Ok::<_, std::io::Error>(hyper_util::rt::TokioIo::new(stream))
        }
    }))
    .await?;
```

The dummy URI `http://[::]:50051` is required by tonic but is never used — the connector ignores it and connects to the UDS path directly.

### 4.3 `MonitorGuard` — RAII Lock + Background Heartbeat

On construction, `MonitorGuard` spawns a background `tokio::spawn` task that opens a `MaintainLease` bidirectional stream and sends `HeartbeatRequest` messages at `ttl_ms / 3` intervals:

```rust
fn spawn_heartbeat(...) -> AbortHandle {
    let task = tokio::spawn(async move {
        let request_stream = async_stream::stream! {
            let mut tick = tokio::time::interval(interval);
            loop {
                tick.tick().await;
                yield HeartbeatRequest { monitor, lease_id };
            }
        };
        // Open bidi stream, process responses...
    });
    task.abort_handle()
}
```

**Invalidation**: If the server responds with `is_valid: false` or the stream errors, the guard sets an `Arc<AtomicBool>` flag. The application can check `guard.is_valid()` to detect revocation.

**Drop behavior**: The `Drop` impl aborts the heartbeat task and sends a fire-and-forget `ReleaseLock` RPC via `tokio::spawn`. If the runtime is shutting down and this fails, the server-side TTL lease mechanism evicts the lock automatically.

### 4.4 `ExecutionContext` Generation

The `identity` module builds the context from the local machine:

- `host_id`: Read from `/etc/hostname`
- `process_id`: `std::process::id()`
- `thread_id`: Parsed from `std::thread::current().id()`

The `idempotency_key()` generates a random `u64` via `std::hash::RandomState` to uniquely tag each RPC call.

---

## 5. Elixir Daemon (Server)

### 5.1 `MonitorService` — gRPC Controller

The service module is a thin routing layer. It receives gRPC requests, extracts the `{namespace, name}` from the `MonitorId`, and delegates to `MonitorWorker` public API functions:

| RPC | Handler Pattern |
|-----|----------------|
| `AcquireLock` | Unary → `MonitorWorker.acquire/3` (blocks via `GenServer.call/3` with `:infinity` timeout) |
| `ReleaseLock` | Unary → `MonitorWorker.release/3` |
| `MaintainLease` | Bidi stream → `Enum.reduce/3` over requests, calling `MonitorWorker.heartbeat/3` per message |
| `WaitCondition` | Server stream → `MonitorWorker.wait_condition/3` (blocks until signaled + re-granted) |
| `SignalCondition` | Unary → `MonitorWorker.signal_condition/3` |

### 5.2 `MonitorWorker` — The Lock State Machine

Each `MonitorWorker` is a `GenServer` with the following state:

```elixir
defstruct [
  :monitor_id,            # {namespace, name}
  current_owner: nil,     # {host_id, process_id, thread_id} | nil
  fencing_token: 0,       # Monotonically increasing uint64
  reentrancy_depth: 0,    # Current lock depth (>1 = reentrant)
  lease_timer_ref: nil,   # Process.send_after reference
  lock_queue: :queue.new(),       # FIFO queue of blocked callers
  condition_queues: %{},          # condition_name => :queue of waiters
  idempotency_cache: %{}          # key => cached response (max 100)
]
```

#### Lock Acquisition State Machine

```
                    ┌─────────────────┐
                    │ AcquireRequest   │
                    │ received         │
                    └────────┬────────┘
                             │
                    ┌────────▼────────┐
                    │ Check idempotency│
                    │ cache            │
                    └────────┬────────┘
                         hit │ miss
                    ┌────┘   └────────┐
                    │                  │
              Return cached      ┌────▼────────┐
              response           │ current_owner│
                                 │ == nil?      │
                                 └────┬────────┘
                                  yes │ no
                             ┌────┘   └──────────┐
                             │                    │
                    ┌────────▼──┐          ┌──────▼──────┐
                    │ grant_lock │          │ same owner? │
                    │ token++ ¹  │          └──────┬──────┘
                    │ start TTL  │            yes  │  no
                    │ reply      │          ┌──┘   └──────┐
                    └───────────┘          │              │
                                  ┌───────▼────┐  ┌──────▼──────┐
                                  │ grant_      │  │ enqueue in  │
                                  │ reentrant   │  │ lock_queue  │
                                  │ depth++     │  │ (FIFO, no   │
                                  │ same token  │  │  reply yet) │
                                  └────────────┘  └─────────────┘
```

¹ Every `grant_lock` call persists the new token to Mnesia via `Server.TokenStore.persist_token/2` before replying.

#### Lock Release Flow

```
Release(context, lease_id)
    │
    ├── context != current_owner → {success: false}
    ├── reentrancy_depth > 1     → depth--, {success: true, remaining: depth}
    └── reentrancy_depth == 1    → full release:
           1. Cancel lease timer
           2. Clear owner
           3. grant_next_in_queue() → dequeue + grant_lock
```

#### Queue Entry Types

The lock queue uses tagged tuples to differentiate between regular acquirers and condition variable waiters:

```elixir
{:acquire, context_key, idempotency_key, from}   # Normal acquire
{:condwait, context_key, from}                     # Condition variable waiter
```

When `grant_next_in_queue/1` dequeues an entry, it dispatches to the correct reply function:
- `:acquire` → `grant_lock/4` → replies with `AcquireResponse`
- `:condwait` → `grant_lock_for_waiter/3` → replies with `{:ok, WaitWakeup}`

### 5.3 `TokenStore` — Mnesia Persistence

Fencing tokens must survive process crashes. When `Horde` restarts a `MonitorWorker` on a different node after a crash, the new process reads its last persisted token from Mnesia:

```elixir
# On init
def init({namespace, name}) do
  token = Server.TokenStore.read_token({namespace, name})
  {:ok, %State{monitor_id: {namespace, name}, fencing_token: token}}
end

# On every token increment
Server.TokenStore.persist_token(state.monitor_id, new_token)
```

The Mnesia table uses `disc_copies` on named (distributed) nodes for durability across restarts, and `ram_copies` in non-distributed mode (dev/test):

```elixir
copy_type = if Node.alive?(), do: :disc_copies, else: :ram_copies
```

Writes use `:sync_transaction` to ensure the token is committed before the lock is granted, preventing a window where a granted token could be lost.

---

## 6. Concurrency Model & Synchronization Primitives

### 6.1 Mutual Exclusion

The lock is a single-owner, FIFO-queued mutex. Only the `current_owner` context key can access the critical section. All other callers are suspended via `GenServer.call/3` with `:infinity` timeout — the GenServer holds their `from` reference and replies asynchronously when the lock is available.

**Fairness guarantee**: The `:queue` (Erlang's double-ended queue) ensures strict FIFO ordering. The first to enqueue is the first to be granted.

### 6.2 Reentrancy

If the `current_owner` acquires the same lock again (with a *different* `idempotency_key`), the depth counter increments without blocking. The same `lease_id` (fencing token) is returned. Release decrements depth; the lock is only fully released when depth reaches 0.

### 6.3 Condition Variables (Mesa Semantics)

The implementation follows [Mesa semantics](https://en.wikipedia.org/wiki/Monitor_(synchronization)#Nonblocking_condition_variables) (signal-and-continue):

**`wait(condition_name)`**:
1. Validates ownership and lease_id freshness
2. Atomically releases the lock (clears `current_owner`, cancels TTL)
3. Enqueues `{context_key, from}` on the named condition queue
4. Calls `grant_next_in_queue()` to hand the lock to the next waiter
5. The caller's `GenServer.call` remains suspended (no reply yet)

**`signal(condition_name)`**:
1. Validates ownership
2. Moves one entry from the condition queue to the **back** of the lock queue (tagged as `:condwait`)
3. The signaler retains the lock (signal-and-continue)

**`signal_all(condition_name)`**:
1. Same as `signal`, but moves all entries

After the signaler releases the lock, the condition waiter is eventually dequeued and granted the lock via `grant_lock_for_waiter/3`, which replies with a `WaitWakeup` containing a fresh fencing token.

**Why Mesa semantics?** Because the signaler keeps the lock, the condition that was signaled may no longer hold when the waiter actually runs. This is the correct model for distributed systems where network delays make Hoare semantics (immediate handoff) impractical.

### 6.4 Multiple Named Conditions

Each monitor supports an arbitrary number of named condition variables, stored as:

```elixir
condition_queues: %{
  "data-ready"  => :queue.new(),   # waiters for data availability
  "space-free"  => :queue.new(),   # waiters for buffer space
}
```

Signaling one condition has no effect on waiters of another.

---

## 7. Failure Prevention & Fault Tolerance

### 7.1 Lease-Based Lock Eviction (TTL)

Every lock grant starts a `Process.send_after(self(), :lease_expired, 5000)` timer. If the client stops heartbeating (crash, network partition, or process exit), the timer fires and the lock is forcibly released:

```elixir
def handle_info(:lease_expired, state) do
  state
  |> Map.merge(%{current_owner: nil, reentrancy_depth: 0, lease_timer_ref: nil})
  |> grant_next_in_queue()
end
```

**Heartbeat mechanism**: The Rust client maintains a `MaintainLease` bidirectional gRPC stream. Every `ttl_ms / 3` milliseconds (~1.67 seconds at the default 5s TTL), it sends a `HeartbeatRequest`. The server resets the TTL timer on each valid heartbeat:

```elixir
def handle_call({:heartbeat, lease_id}, _from, state) do
  if state.fencing_token == lease_id and state.current_owner != nil do
    state = reset_lease_timer(state)
    {:reply, %HeartbeatResponse{is_valid: true, next_ttl_ms: @default_ttl_ms}, state}
  end
end
```

### 7.2 Fencing Tokens

The `lease_id` is a strictly monotonically increasing integer, functioning as a [fencing token](https://martin.kleppmann.com/2016/02/08/how-to-do-distributed-locking.html). It prevents the following scenario:

```
1. Client A acquires lock (token=5), writes to database
2. Client A pauses (GC, network)
3. Server TTL evicts Client A, grants to Client B (token=6)
4. Client B writes to database
5. Client A resumes and writes (stale data!)
```

With fencing tokens, the database rejects Client A's write at step 5 because it has already processed a write with a higher token (6 > 5).

Mnesia persistence ensures tokens never reset, even after process crashes or node failures.

### 7.3 Idempotency

Every state-mutating RPC includes an `idempotency_key`. The server maintains a bounded cache (100 entries, halved on overflow):

```elixir
defp check_idempotency(state, key) do
  case Map.get(state.idempotency_cache, key) do
    nil -> :miss
    response -> {:hit, response}
  end
end
```

This prevents:
- **Double-granting** on network retry (same key → return cached token)
- **False reentrancy** — a retry with the same key returns the original response instead of incrementing depth

### 7.4 Client-Side Crash Recovery

When a `MonitorGuard` is dropped without calling `release()`:

1. `Drop::drop()` aborts the heartbeat task
2. Spawns a fire-and-forget `tokio::spawn` with a `ReleaseLock` RPC
3. If the runtime is shutting down and the spawn fails → server TTL evicts within 5 seconds

This is a best-effort approach. The architectural guarantee is that **TTL eviction always works**, even if the Drop never executes.

### 7.5 Distributed Fault Tolerance (Horde)

If the node hosting a `MonitorWorker` crashes:

1. Horde's CRDTs detect the node departure
2. Horde respawns the worker on a surviving node
3. The worker's `init/1` reads the last fencing token from Mnesia
4. Active clients' heartbeats fail → `is_valid` becomes `false`
5. Clients must re-acquire (new fencing token, no stale state)

---

## 8. Distributed Deployment Strategy

### 8.1 Phase 1: Mesh Networking (`libcluster`)

[libcluster](https://github.com/bitwalker/libcluster) automatically discovers and connects Elixir nodes into a fully connected Erlang mesh. Configuration is strategy-based:

```elixir
# config/runtime.exs — Gossip strategy for LAN
config :libcluster,
  topologies: [
    gossip: [
      strategy: Cluster.Strategy.Gossip
    ]
  ]

# Kubernetes DNS strategy
config :libcluster,
  topologies: [
    k8s: [
      strategy: Cluster.Strategy.Kubernetes.DNS,
      config: [
        service: "distor-headless",
        application_name: "server"
      ]
    ]
  ]
```

When a daemon boots, libcluster uses the designated strategy to find peers and establishes secure, multiplexed TCP connections between BEAM VMs via `Node.connect/1`.

**Available strategies**: `Epmd` (static host list), `Gossip` (multicast UDP), `Kubernetes` (metadata API), `Kubernetes.DNS` (headless service), `Rancher`, and custom implementations.

### 8.2 Phase 2: Cluster Singletons (`Horde`)

[Horde](https://github.com/derekkraan/horde) replaces the local `Registry` and `DynamicSupervisor` with distributed, CRDT-backed alternatives:

```elixir
# BEFORE (single-node)
{:via, Registry, {Server.MonitorRegistry, {namespace, name}}}

# AFTER (distributed)
{:via, Horde.Registry, {Server.MonitorRegistry, {namespace, name}}}
```

**How Horde works**:
- Uses δ-CRDTs (Delta Conflict-free Replicated Data Types) to maintain a consistent view of which processes are running across the cluster
- When `Horde.Registry.lookup/2` is called, it returns the PID of the process regardless of which node it's on
- `GenServer.call(remote_pid, msg)` transparently routes over the Erlang distribution — no custom networking required
- `members: :auto` automatically includes all connected nodes in the Horde cluster

**Cluster Singleton guarantee**: Horde ensures that for any given `{namespace, name}`, at most one `MonitorWorker` exists across all nodes. If a node crashes, Horde detects the failure and restarts the worker on a surviving node.

### 8.3 Phase 3: Token Persistence (`:mnesia`)

[Mnesia](https://www.erlang.org/doc/apps/mnesia/mnesia_chap1) is Erlang's native distributed, real-time database. It provides:

- **`disc_copies`**: Data stored both in RAM and on disk, surviving node restarts
- **`sync_transaction`**: Synchronous writes ensure the token is committed before the lock is granted
- **Automatic replication**: When new nodes join, Mnesia can replicate tables to them

```elixir
# Table schema
:mnesia.create_table(:monitor_tokens,
  attributes: [:monitor_id, :fencing_token],
  disc_copies: [node() | Node.list()],
  type: :set
)
```

### 8.4 The Distributed Request Lifecycle

```
1.  Rust Client (Host A)
    │  AcquireRequest("production", "database")
    │  ──── UDS /tmp/distor.sock ────▶
    │
2.  gRPC Controller (Host A)
    │  MonitorWorker.acquire("production", "database", req)
    │  ──── Horde.Registry.lookup ────▶
    │
3.  Horde (distributed hash ring)
    │  MonitorWorker for {"production", "database"} lives on Host B
    │  Returns remote PID: #PID<12345.678.0>
    │
4.  GenServer.call(remote_pid, {:acquire, request})
    │  ──── BEAM distribution (TCP) ────▶
    │
5.  MonitorWorker (Host B)
    │  Processes request, increments token, persists to Mnesia
    │  ◀──── reply ────
    │
6.  gRPC Controller (Host A)
    │  ◀──── AcquireResponse{lease_id: 42, ttl_ms: 5000} ────
    │
7.  Rust Client (Host A)
    │  Receives response, spawns heartbeat task
```

**Zero custom networking**: The BEAM VM handles serialization, routing, and delivery. `GenServer.call/3` works identically for local and remote PIDs.

---

## 9. Scenario Walkthroughs

### 9.1 Scenario: Basic Lock Contention (3 Workers)

```
Time    Event
─────   ──────────────────────────────────────────────
0.000   Worker 0: AcquireRequest("demo", "contention-lock")
0.001   Worker 1: AcquireRequest("demo", "contention-lock")
0.001   Worker 2: AcquireRequest("demo", "contention-lock")

        MonitorWorker state:
          current_owner: Worker 0
          fencing_token: 1
          lock_queue: [Worker 1, Worker 2]  (FIFO)
          lease_timer: 5000ms

0.002   Worker 0: AcquireResponse{lease_id=1, ttl=5000, depth=1}
        Worker 0 spawns heartbeat task (interval: 1666ms)

        Worker 1 & 2: blocked (GenServer.call suspended)

0.200   Worker 0: (holds lock, performs work)

0.200   Worker 0: ReleaseLock(lease_id=1)
        MonitorWorker: cancel TTL timer
        MonitorWorker: grant_next_in_queue → Worker 1

0.201   Worker 1: AcquireResponse{lease_id=2, ttl=5000, depth=1}

0.400   Worker 1: ReleaseLock(lease_id=2)
        MonitorWorker: grant_next_in_queue → Worker 2

0.401   Worker 2: AcquireResponse{lease_id=3, ttl=5000, depth=1}
```

**Invariant**: Fencing tokens are strictly monotonic: 1 → 2 → 3. No two workers ever hold the lock simultaneously.

### 9.2 Scenario: Zombie Process (TTL Eviction)

```
Time    Event
─────   ──────────────────────────────────────────────
0.000   Zombie: AcquireRequest → lease_id=1, ttl=5000ms
0.050   Survivor: AcquireRequest → blocked (queued)

0.300   Zombie spawns heartbeat (interval ~1666ms)

0.500   kill -9 <zombie_pid>
        │
        ├── Zombie process terminated
        ├── UDS connection severed
        ├── Heartbeat stream broken
        └── Rust Drop never executes (SIGKILL)

        Server: heartbeat stream closed, but TTL timer still running

5.001   Server: :lease_expired fires
        │
        ├── current_owner := nil
        ├── reentrancy_depth := 0
        └── grant_next_in_queue() → Survivor

5.002   Survivor: AcquireResponse{lease_id=2, ttl=5000, depth=1}
        (Lock recovered without any manual intervention)
```

**Key**: The zombie held token 1. The survivor gets token 2. Any downstream resource that saw token 1 will accept token 2 (higher = valid).

### 9.3 Scenario: Condition Variables (Producer-Consumer)

```
Time    Event
─────   ──────────────────────────────────────────────
0.000   Consumer 1: AcquireRequest → lease_id=1
0.001   Consumer 1: WaitCondition("data-ready", lease_id=1)
        │
        ├── Atomically release lock (current_owner := nil)
        ├── Enqueue {Consumer1, from} on condition_queues["data-ready"]
        ├── Cancel TTL timer
        └── grant_next_in_queue() → (queue empty, no-op)

0.002   Consumer 2: AcquireRequest → lease_id=2
0.003   Consumer 2: WaitCondition("data-ready", lease_id=2)
        (Same atomic release flow; lock becomes free again)

        State:
          current_owner: nil
          condition_queues: {"data-ready" => [Consumer1, Consumer2]}
          lock_queue: []

0.500   Producer: AcquireRequest → lease_id=3
0.501   Producer: (produces data)
0.700   Producer: SignalCondition("data-ready", signal_all=true)
        │
        ├── Move Consumer1 to lock_queue as {:condwait, ...}
        ├── Move Consumer2 to lock_queue as {:condwait, ...}
        └── Return SignalResponse{threads_woken: 2}

        State:
          current_owner: Producer (still holds lock!)
          lock_queue: [Consumer1(:condwait), Consumer2(:condwait)]

0.701   Producer: ReleaseLock(lease_id=3)
        │
        └── grant_next_in_queue() → Consumer 1

0.702   Consumer 1: WaitWakeup{new_lease_id=4, new_ttl_ms=5000}
        (Consumer 1's wait() returns, it now holds the lock)

0.802   Consumer 1: ReleaseLock(lease_id=4)
        └── grant_next_in_queue() → Consumer 2

0.803   Consumer 2: WaitWakeup{new_lease_id=5, new_ttl_ms=5000}
```

**Mesa semantics in action**: The producer signals but keeps the lock. Consumers don't run until the producer releases. Each consumer gets a new fencing token (4, 5) — not the old one they had before waiting (1, 2).

### 9.4 Scenario: Reentrancy

```
Time    Event
─────   ──────────────────────────────────────────────
0.000   Worker: AcquireRequest(idempotency_key="aaa")
        → lease_id=1, depth=1

0.001   Worker: AcquireRequest(idempotency_key="bbb")  ← different key!
        → lease_id=1, depth=2  ← same token, incremented depth

0.002   Worker: AcquireRequest(idempotency_key="ccc")
        → lease_id=1, depth=3

0.100   Worker: ReleaseLock → depth=2
0.101   Worker: ReleaseLock → depth=1
0.102   Worker: ReleaseLock → depth=0 (fully released)
```

**Idempotency vs. reentrancy**: If the client retries with `idempotency_key="aaa"`, the cached response `{lease_id=1, depth=1}` is returned without incrementing depth. A new key means a genuine recursive acquisition.

### 9.5 Scenario: Node Failure in Distributed Mode

```
Time    Event
─────   ──────────────────────────────────────────────

        Cluster: [NodeA, NodeB, NodeC]
        MonitorWorker for "database" running on NodeB
        Fencing token persisted in Mnesia: 42

0.000   Client (NodeA): AcquireRequest("database")
        → Horde routes to NodeB's MonitorWorker
        → lease_id=43, heartbeat streaming

3.000   NodeB crashes (hardware failure)
        │
        ├── Horde detects NodeB departure via CRDT
        ├── Horde respawns MonitorWorker on NodeC
        │   └── init/1 reads token=43 from Mnesia
        │
        ├── Client's heartbeat stream on NodeA errors
        │   └── guard.is_valid() returns false
        │
        └── Client re-acquires:
            AcquireRequest("database")
            → Horde routes to NodeC's new MonitorWorker
            → lease_id=44 (resumed from 43, not 0!)
```

**Without Mnesia**: The new worker would start at token 0, and downstream resources would reject tokens 1-42 as stale. With Mnesia, the token resumes from the last persisted value.

---

## 10. Testing Strategy

### 10.1 Test Infrastructure

Tests run with `async: true` and use unique monitor names per test (`unique_name/1`) to avoid cross-test interference. Each test creates its own workers via the public API (`acquire/4`, `release/5`), exercising the full `Horde.Registry` → `Horde.DynamicSupervisor` → `GenServer` path.

TTL eviction is tested by directly sending `:lease_expired` to the worker process (found via `Horde.Registry.lookup/2`), avoiding 5-second waits.

### 10.2 Test Coverage Matrix (39 Tests)

| Category | Tests | Key Scenarios |
|----------|-------|---------------|
| **Lock Mechanics** | 9 | Grant, token increment, reentrancy, depth decrement, non-owner rejection, FIFO queue ordering, cross-context blocking, monotonic tokens, release on non-existent worker |
| **Idempotency** | 4 | Acquire dedup, release dedup, signal dedup, cache eviction past 100 entries |
| **TTL / Heartbeat** | 7 | TTL eviction with queue handoff, TTL clear without waiters, valid heartbeat, stale heartbeat, release cancels timer, double `lease_expired` idempotent, `lease_expired` on free lock is no-op, heartbeat on non-existent worker |
| **Condition Variables** | 8 | Wait+signal basic flow, signal with no waiters, signal_all broadcast, signal-one-from-many, multiple named conditions, TTL eviction of lock-queued waiter, wait atomically releases, wait by non-owner rejected, stale lease rejected |
| **Mixed Interactions** | 3 | Acquire queue + condvar waiter interleave, rapid concurrent cycles (20 sequential tokens from 2 tasks) |
| **Mnesia Persistence** | 2 | Token survives worker restart, TokenStore read/write roundtrip |
| **Misc** | 1 | Module doctest |

### 10.3 Demo Scenarios

Four bash scripts in `demo/` spawn multiple Rust processes against a live daemon:

| Script | What It Tests |
|--------|--------------|
| `run_contention.sh [N] [ITERS] [HOLD_MS]` | N workers competing for one lock, FIFO ordering, token monotonicity |
| `run_reentrancy.sh` | Recursive acquisition to depth 3 and full unwind |
| `run_condvar.sh [N]` | 1 producer + N consumers with `signal_all` |
| `run_zombie.sh [DIE_MS]` | `kill -9` a lock holder, observe TTL eviction and automatic recovery |

Each script captures output to a log file, sorts by timestamp, and displays with ANSI-colored per-worker identifiers for visual verification.
