defmodule DistributedMonitor.V1.ExecutionContext do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.ExecutionContext",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :host_id, 1, type: :string, json_name: "hostId"
  field :process_id, 2, type: :uint32, json_name: "processId"
  field :thread_id, 3, type: :uint64, json_name: "threadId"
end

defmodule DistributedMonitor.V1.MonitorId do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.MonitorId",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :namespace, 1, type: :string
  field :name, 2, type: :string
end

defmodule DistributedMonitor.V1.AcquireRequest do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.AcquireRequest",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :monitor, 1, type: DistributedMonitor.V1.MonitorId
  field :context, 2, type: DistributedMonitor.V1.ExecutionContext
  field :timeout_ms, 3, type: :uint32, json_name: "timeoutMs"
  field :idempotency_key, 4, type: :string, json_name: "idempotencyKey"
end

defmodule DistributedMonitor.V1.AcquireResponse do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.AcquireResponse",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :lease_id, 1, type: :uint64, json_name: "leaseId"
  field :ttl_ms, 2, type: :uint32, json_name: "ttlMs"
  field :reentrancy_depth, 3, type: :uint32, json_name: "reentrancyDepth"
end

defmodule DistributedMonitor.V1.ReleaseRequest do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.ReleaseRequest",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :monitor, 1, type: DistributedMonitor.V1.MonitorId
  field :context, 2, type: DistributedMonitor.V1.ExecutionContext
  field :lease_id, 3, type: :uint64, json_name: "leaseId"
  field :idempotency_key, 4, type: :string, json_name: "idempotencyKey"
end

defmodule DistributedMonitor.V1.ReleaseResponse do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.ReleaseResponse",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :success, 1, type: :bool
  field :remaining_depth, 2, type: :uint32, json_name: "remainingDepth"
end

defmodule DistributedMonitor.V1.HeartbeatRequest do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.HeartbeatRequest",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :monitor, 1, type: DistributedMonitor.V1.MonitorId
  field :lease_id, 2, type: :uint64, json_name: "leaseId"
end

defmodule DistributedMonitor.V1.HeartbeatResponse do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.HeartbeatResponse",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :is_valid, 1, type: :bool, json_name: "isValid"
  field :next_ttl_ms, 2, type: :uint32, json_name: "nextTtlMs"
end

defmodule DistributedMonitor.V1.WaitRequest do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.WaitRequest",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :monitor, 1, type: DistributedMonitor.V1.MonitorId
  field :context, 2, type: DistributedMonitor.V1.ExecutionContext
  field :condition_name, 3, type: :string, json_name: "conditionName"
  field :lease_id, 4, type: :uint64, json_name: "leaseId"
end

defmodule DistributedMonitor.V1.WaitWakeup do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.WaitWakeup",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :new_lease_id, 1, type: :uint64, json_name: "newLeaseId"
  field :new_ttl_ms, 2, type: :uint32, json_name: "newTtlMs"
end

defmodule DistributedMonitor.V1.SignalRequest do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.SignalRequest",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :monitor, 1, type: DistributedMonitor.V1.MonitorId
  field :condition_name, 2, type: :string, json_name: "conditionName"
  field :signal_all, 3, type: :bool, json_name: "signalAll"
  field :lease_id, 4, type: :uint64, json_name: "leaseId"
  field :idempotency_key, 5, type: :string, json_name: "idempotencyKey"
end

defmodule DistributedMonitor.V1.SignalResponse do
  @moduledoc false

  use Protobuf,
    full_name: "distributed_monitor.v1.SignalResponse",
    protoc_gen_elixir_version: "0.17.0",
    syntax: :proto3

  field :threads_woken, 1, type: :uint32, json_name: "threadsWoken"
end

defmodule DistributedMonitor.V1.LocalMonitorDaemon.Service do
  @moduledoc false

  use GRPC.Service,
    name: "distributed_monitor.v1.LocalMonitorDaemon",
    protoc_gen_elixir_version: "0.17.0"

  rpc :AcquireLock, DistributedMonitor.V1.AcquireRequest, DistributedMonitor.V1.AcquireResponse

  rpc :ReleaseLock, DistributedMonitor.V1.ReleaseRequest, DistributedMonitor.V1.ReleaseResponse

  rpc :MaintainLease,
      stream(DistributedMonitor.V1.HeartbeatRequest),
      stream(DistributedMonitor.V1.HeartbeatResponse)

  rpc :WaitCondition, DistributedMonitor.V1.WaitRequest, stream(DistributedMonitor.V1.WaitWakeup)

  rpc :SignalCondition, DistributedMonitor.V1.SignalRequest, DistributedMonitor.V1.SignalResponse
end

defmodule DistributedMonitor.V1.LocalMonitorDaemon.Stub do
  @moduledoc false

  use GRPC.Stub, service: DistributedMonitor.V1.LocalMonitorDaemon.Service
end
