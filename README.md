# Distor
> Distributed Monitor

A synchronizing Monitor object implementation made for distributed systems. Detailed description of the service is at `ARCHITECTURE.md`.

## Usage

### Prerequisites:
- [elixir 1.19.4 & mix](https://elixir-lang.org/install.html)
- [erlang 28.4.2](https://www.erlang.org/downloads)
- [cargo 1.94.1](https://rust-lang.org/tools/install/)

**Run control server**: `cd server && mix run --no-halt`
**Run client-demo program**: `cd client/ && cargo run distor-demo --scenario <scenario>`
**Run automated demo**: `./demo/run_all.sh`

## Project components

The mechanism consists of these components

### Protobuf schema

The entirety of the service schema is defined using protobuf and compiled to languages of all project components. 

```proto
syntax = "proto3";

package distributed_monitor.v1;

// ====================================================================
// 1. Core Identity & State Messages
// ====================================================================

// Uniquely identifies a specific thread of execution across the entire distributed system.
// Reentrancy (recursive locking) support.
message ExecutionContext {
  string host_id = 1;      // e.g., "node-alpha-42"
  uint32 process_id = 2;   // Local OS Process ID
  uint64 thread_id = 3;    // Local OS Thread ID
}

// Identifies the distributed monitor/resource being accessed.
message MonitorId {
  string namespace = 1;    // e.g., "production-cluster"
  string name = 2;         // e.g., "resource-db-lock"
}

// ====================================================================
// 2. Lock Acquisition & Release
// ====================================================================

message AcquireRequest {
  MonitorId monitor = 1;
  ExecutionContext context = 2; 
  uint32 timeout_ms = 3;        // How long the client is willing to block waiting for the lock
  string idempotency_key = 4;   // Distinguishes retries from recursive reentrancy.
}

message AcquireResponse {
  uint64 lease_id = 1;          // Monotically increasing fencing token identifying the resource acquisition session
  uint32 ttl_ms = 2;            // Time-To-Live before the daemon auto-revokes the lock
  uint32 reentrancy_depth = 3;  // Returns > 1 if the thread already held the lock
}

message ReleaseRequest {
  MonitorId monitor = 1;
  ExecutionContext context = 2;
  uint64 lease_id = 3;
  string idempotency_key = 4;
}

message ReleaseResponse {
  bool success = 1;
  uint32 remaining_depth = 2; // Returns 0 when the lock is fully released
}

// ====================================================================
// 3. Lease Maintenance (Heartbeats)
// ====================================================================

message HeartbeatRequest {
  MonitorId monitor = 1;
  uint64 lease_id = 2;
}

message HeartbeatResponse {
  bool is_valid = 1;            // False if the network partitioned and the lease was revoked
  uint32 next_ttl_ms = 2;
}

// ====================================================================
// 4. Condition Variables (Mesa Semantics)
// ====================================================================

message WaitRequest {
  MonitorId monitor = 1;
  ExecutionContext context = 2;
  string condition_name = 3;    // Multiple conditions can exist per monitor
  uint64 lease_id = 4;          // Must prove lock ownership to wait
}

// Streaming response. The daemon only sends this once it has 
// successfully RE-ACQUIRED the lock for this context after a signal.
message WaitWakeup {
  uint64 new_lease_id = 1;
  uint32 new_ttl_ms = 2;
}

message SignalRequest {
  MonitorId monitor = 1;
  string condition_name = 2;
  bool signal_all = 3;          // True for broadcast(), False for signal()
  uint64 lease_id = 4;          // Must prove lock ownership to signal
  string idempotency_key = 5;   // Prevents double-signaling on retry
}

message SignalResponse {
  uint32 threads_woken = 1;
}

// ====================================================================
// 5. The RPC Service Definition
// ====================================================================

service LocalMonitorDaemon {
  // Attempts to acquire the lock. Blocks (via gRPC timeout) until available.
  rpc AcquireLock(AcquireRequest) returns (AcquireResponse);

  // Releases the lock or decrements the reentrancy counter.
  rpc ReleaseLock(ReleaseRequest) returns (ReleaseResponse);

  // Background stream kept alive by the Rust client to maintain the lease.
  // Using a bidirectional stream is highly efficient over UDS.
  rpc MaintainLease(stream HeartbeatRequest) returns (stream HeartbeatResponse);

  // Condition Synchronization. 
  // The client calls this, dropping the lock server-side.
  // The server holds the request open, returning a WaitWakeup ONLY when 
  // the thread has been signaled AND the server has re-acquired the lock for it.
  rpc WaitCondition(WaitRequest) returns (stream WaitWakeup);

  // Signals one or all waiting threads to move from the condition queue 
  // back to the lock entry queue (Mesa semantics).
  rpc SignalCondition(SignalRequest) returns (SignalResponse);
}

```

The gRPC traverses differently depending on the scenario, in the local context (client -> server) gRPC is handled by OS memory transfers and server context (server -> server), where gRPC is handled by the BEAM runtime (messages between lightweight actors).

### Rust client library

Interaction with the object is allowed by using custom structs that implement the `DistributedMonitor` trait. This trait abstracts the gRPC communication between client and server, hiding any non-standard Monitor interaction. 

#### Distributed Monitor Public structs


```rust
MonitorError {
    ConnectionFailed(String),
    RpcFailed(String),
    LockNotHeld,
}

MonitorGuard {
    lease_id: u64,
    ttl_ms: u32,
    reentrancy_depth: u32,
    monitor_id: MonitorId,
    client: DaemonClient,
    released: bool,
    heartbeat_handle: AbortHandle,
    invalidated: Arc<AtomicBool>,

    ::is_valid(&self) -> bool
    ::release(mut self) -> Result<(), MonitorError>
    ::wait(&mut self, condition_name: &str) -> Result<(), MonitorError>
    ::signal(&self, condition_name: &str) -> Result<u32, MonitorError>
    ::signal_all(&self, condition_name: &str) -> Result<u32, MonitorError>
} // implemets Drop trait -> automatic release after MonitorGuard goes out of scope


DistributedResource {
    monitor_id: MonitorId,
    client: DaemonClient,

    ::new(namespace: &str, name: &str) -> Result<Self, MonitorError>
    ::acquire(&self) -> Result<MonitorGuard, MonitorError>
    ::acquire_with_timeout(&self, timeout_ms: u32) -> Result<MonitorGuard, MonitorError>
}
```

### Elixir controller daemon

Elixir natively handles distribution across multiple hosts (Nodes), nodes can discover themselves automatically in the network using Gossip protocol. Server state integrity is guaranteed to be eventually consistent by delta-(Conditional Replicated Data Types). The specific implementation of this strategy by the `Horde` library guarantees a single global instance of the **MonitorWorker** Object in the whole cluster (`Horde.Registry` & `Horde.DynamicSupervisor`). Given that each actor that represents a Monitor works on individual memory stack it guarantees data integrity and lack of data races.

```txt
Server.Supervisor (:one_for_one)   # restart only failing processes
├── Cluster.Supervisor             # libcluster — node discovery
├── Horde.Registry                 # Distributed process registry (CRDT)
│   name: Server.MonitorRegistry
├── Horde.DynamicSupervisor        # Distributed process supervisor (CRDT)
│   name: Server.MonitorSupervisor
└── GRPC.Server.Supervisor         # Cowboy HTTP/2 on UDS
    └── Server.Endpoint
        └── Server.MonitorService  # gRPC controller
```

```elixir
defmodule Server.Application do

  # Control server configuration
  def start(_type, _args) do
    cleanup_socket()
    Server.TokenStore.setup() # Distributed real-time database (Mnesia) -> Fencing token persistance on node failure

    topologies = Application.get_env(:libcluster, :topologies, []) # Distributed discovery

    children = [
      {Cluster.Supervisor, [topologies, [name: Server.ClusterSupervisor]]},
      {Horde.Registry, name: Server.MonitorRegistry, keys: :unique, members: :auto},
      {Horde.DynamicSupervisor,
       name: Server.MonitorSupervisor, strategy: :one_for_one, members: :auto},
      {GRPC.Server.Supervisor,
       endpoint: Server.Endpoint,
       port: 0,
       start_server: true,
       adapter_opts: [ip: {:local, @socket_path}]}
    ]

    opts = [strategy: :one_for_one, name: Server.Supervisor]
    Supervisor.start_link(children, opts)
  end
end

defmodule Server.MonitorWorker do
  use GenServer

  # Protobug schema
  alias DistributedMonitor.V1.{
    AcquireRequest,
    AcquireResponse,
    HeartbeatResponse,
    ReleaseRequest,
    ReleaseResponse,
    SignalRequest,
    SignalResponse,
    WaitRequest,
    WaitWakeup
  }

  defmodule State do
    @moduledoc false
    defstruct [
      :monitor_id,
      current_owner: nil,
      fencing_token: 0,
      reentrancy_depth: 0,
      lease_timer_ref: nil,
      lock_queue: :queue.new(),
      condition_queues: %{},
      idempotency_cache: %{}
    ]
  end

  @idempotency_cache_max 100
  @default_ttl_ms 5000

  # --- Public API ---

  # GenServer -> MonitorWorker object
  # guaranteed cluster singleton

  def start_link({namespace, name}) do
    GenServer.start_link(__MODULE__, {namespace, name},
      name: via(namespace, name)
    )
  end

  def acquire(namespace, name, request) do
    pid = ensure_started(namespace, name)
    GenServer.call(pid, {:acquire, request}, :infinity)
  end

  def release(namespace, name, request) do
    case lookup(namespace, name) do
      nil -> %ReleaseResponse{success: false, remaining_depth: 0}
      pid -> GenServer.call(pid, {:release, request})
    end
  end

  def heartbeat(namespace, name, lease_id) do
    case lookup(namespace, name) do
      nil -> %HeartbeatResponse{is_valid: false, next_ttl_ms: 0}
      pid -> GenServer.call(pid, {:heartbeat, lease_id})
    end
  end

  def wait_condition(namespace, name, %WaitRequest{} = request) do
    pid = ensure_started(namespace, name)
    GenServer.call(pid, {:wait, request}, :infinity)
  end

  def signal_condition(namespace, name, %SignalRequest{} = request) do
    pid = ensure_started(namespace, name)
    GenServer.call(pid, {:signal, request})
  end
end
```

