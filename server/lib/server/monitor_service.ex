defmodule Server.MonitorService do
  use GRPC.Server, service: DistributedMonitor.V1.LocalMonitorDaemon.Service

  alias Server.MonitorWorker

  def acquire_lock(request, stream) do
    GRPC.Stream.unary(request, materializer: stream)
    |> GRPC.Stream.map(fn req ->
      {namespace, name} = extract_monitor_id(req.monitor)
      Server.MonitorWorker.acquire(namespace, name, req)
    end)
    |> GRPC.Stream.run()
  end

  def release_lock(request, stream) do
    GRPC.Stream.unary(request, materializer: stream)
    |> GRPC.Stream.map(fn req ->
      {namespace, name} = extract_monitor_id(req.monitor)
      Server.MonitorWorker.release(namespace, name, req)
    end)
    |> GRPC.Stream.run()
  end

  def maintain_lease(request_stream, stream) do
    Enum.reduce(request_stream, stream, fn req, stream ->
      {namespace, name} = extract_monitor_id(req.monitor)
      response = Server.MonitorWorker.heartbeat(namespace, name, req.lease_id)
      GRPC.Server.send_reply(stream, response)
    end)
  end

  def wait_condition(request, stream) do
    {namespace, name} = extract_monitor_id(request.monitor)

    case MonitorWorker.wait_condition(namespace, name, request) do
      {:ok, wakeup} ->
        GRPC.Server.send_reply(stream, wakeup)

      {:error, :not_owner} ->
        raise GRPC.RPCError,
          status: :failed_precondition,
          message: "caller does not own the lock"

      {:error, :stale_lease} ->
        raise GRPC.RPCError,
          status: :failed_precondition,
          message: "stale lease_id"
    end
  end

  def signal_condition(request, stream) do
    GRPC.Stream.unary(request, materializer: stream)
    |> GRPC.Stream.map(fn req ->
      {namespace, name} = extract_monitor_id(req.monitor)
      MonitorWorker.signal_condition(namespace, name, req)
    end)
    |> GRPC.Stream.run()
  end

  defp extract_monitor_id(nil), do: {"default", "default"}
  defp extract_monitor_id(monitor), do: {monitor.namespace, monitor.name}
end
