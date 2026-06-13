defmodule Server.MonitorWorker do
  use GenServer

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

  # --- Callbacks ---

  @impl true
  def init({namespace, name}) do
    token = Server.TokenStore.read_token({namespace, name})
    {:ok, %State{monitor_id: {namespace, name}, fencing_token: token}}
  end

  @impl true
  def handle_call({:acquire, %AcquireRequest{} = req}, from, state) do
    context_key = context_to_key(req.context)

    case check_idempotency(state, req.idempotency_key) do
      {:hit, response} ->
        {:reply, response, state}

      :miss ->
        state = do_acquire(state, context_key, req, from)
        {:noreply, state}
    end
  end

  @impl true
  def handle_call({:release, %ReleaseRequest{} = req}, _from, state) do
    context_key = context_to_key(req.context)

    case check_idempotency(state, req.idempotency_key) do
      {:hit, response} ->
        {:reply, response, state}

      :miss ->
        {response, state} = do_release(state, context_key, req)
        {:reply, response, state}
    end
  end

  @impl true
  def handle_call({:heartbeat, lease_id}, _from, state) do
    if state.fencing_token == lease_id and state.current_owner != nil do
      state = reset_lease_timer(state)
      {:reply, %HeartbeatResponse{is_valid: true, next_ttl_ms: @default_ttl_ms}, state}
    else
      {:reply, %HeartbeatResponse{is_valid: false, next_ttl_ms: 0}, state}
    end
  end

  @impl true
  def handle_call({:wait, %WaitRequest{} = req}, from, state) do
    context_key = context_to_key(req.context)
    state = do_wait(state, context_key, req.condition_name, req.lease_id, from)
    {:noreply, state}
  end

  @impl true
  def handle_call({:signal, %SignalRequest{} = req}, _from, state) do
    case check_idempotency(state, req.idempotency_key) do
      {:hit, response} ->
        {:reply, response, state}

      :miss ->
        {response, state} = do_signal(state, req.condition_name, req.signal_all, req.lease_id, req.idempotency_key)
        {:reply, response, state}
    end
  end

  @impl true
  def handle_info(:lease_expired, state) do
    if state.current_owner != nil do
      state =
        state
        |> Map.merge(%{current_owner: nil, reentrancy_depth: 0, lease_timer_ref: nil})
        |> grant_next_in_queue()

      {:noreply, state}
    else
      {:noreply, state}
    end
  end

  # --- Lock Logic ---

  defp do_acquire(state, context_key, req, from) do
    cond do
      # Lock is free — grant immediately
      state.current_owner == nil ->
        grant_lock(state, context_key, req.idempotency_key, from)

      # Reentrancy — same owner, new idempotency key
      state.current_owner == context_key ->
        grant_reentrant(state, req.idempotency_key, from)

      # Lock held by another — enqueue
      true ->
        enqueue(state, context_key, req, from)
    end
  end

  defp grant_lock(state, context_key, idempotency_key, from) do
    new_token = state.fencing_token + 1
    Server.TokenStore.persist_token(state.monitor_id, new_token)

    response = %AcquireResponse{
      lease_id: new_token,
      ttl_ms: @default_ttl_ms,
      reentrancy_depth: 1
    }

    GenServer.reply(from, response)

    state
    |> cancel_lease_timer()
    |> Map.merge(%{
      current_owner: context_key,
      fencing_token: new_token,
      reentrancy_depth: 1
    })
    |> reset_lease_timer()
    |> cache_idempotency(idempotency_key, response)
  end

  defp grant_reentrant(state, idempotency_key, from) do
    new_depth = state.reentrancy_depth + 1

    response = %AcquireResponse{
      lease_id: state.fencing_token,
      ttl_ms: @default_ttl_ms,
      reentrancy_depth: new_depth
    }

    GenServer.reply(from, response)

    state
    |> Map.put(:reentrancy_depth, new_depth)
    |> cache_idempotency(idempotency_key, response)
  end

  defp enqueue(state, context_key, req, from) do
    entry = {:acquire, context_key, req.idempotency_key, from}
    %{state | lock_queue: :queue.in(entry, state.lock_queue)}
  end

  defp do_release(state, context_key, req) do
    cond do
      state.current_owner != context_key ->
        {%ReleaseResponse{success: false, remaining_depth: 0}, state}

      state.reentrancy_depth > 1 ->
        new_depth = state.reentrancy_depth - 1

        response = %ReleaseResponse{
          success: true,
          remaining_depth: new_depth
        }

        state =
          state
          |> Map.put(:reentrancy_depth, new_depth)
          |> cache_idempotency(req.idempotency_key, response)

        {response, state}

      true ->
        # Full release — clear owner, cancel lease timer, grant to next in queue
        response = %ReleaseResponse{success: true, remaining_depth: 0}

        state =
          state
          |> cancel_lease_timer()
          |> Map.merge(%{current_owner: nil, reentrancy_depth: 0, lease_timer_ref: nil})
          |> cache_idempotency(req.idempotency_key, response)
          |> grant_next_in_queue()

        {response, state}
    end
  end

  defp grant_next_in_queue(state) do
    case :queue.out(state.lock_queue) do
      {:empty, _} ->
        state

      {{:value, {:acquire, context_key, idempotency_key, from}}, rest} ->
        state = %{state | lock_queue: rest}
        grant_lock(state, context_key, idempotency_key, from)

      {{:value, {:condwait, context_key, from}}, rest} ->
        state = %{state | lock_queue: rest}
        grant_lock_for_waiter(state, context_key, from)
    end
  end

  defp grant_lock_for_waiter(state, context_key, from) do
    new_token = state.fencing_token + 1
    Server.TokenStore.persist_token(state.monitor_id, new_token)

    wakeup = %WaitWakeup{
      new_lease_id: new_token,
      new_ttl_ms: @default_ttl_ms
    }

    GenServer.reply(from, {:ok, wakeup})

    state
    |> cancel_lease_timer()
    |> Map.merge(%{
      current_owner: context_key,
      fencing_token: new_token,
      reentrancy_depth: 1
    })
    |> reset_lease_timer()
  end

  # --- Condition Variables ---

  defp do_wait(state, context_key, condition_name, lease_id, from) do
    cond do
      state.current_owner != context_key ->
        GenServer.reply(from, {:error, :not_owner})
        state

      state.fencing_token != lease_id ->
        GenServer.reply(from, {:error, :stale_lease})
        state

      true ->
        # Atomically release the lock and enqueue on the condition queue.
        # The caller is held open (no reply yet) until signaled + re-granted.
        state
        |> cancel_lease_timer()
        |> Map.merge(%{current_owner: nil, reentrancy_depth: 0, lease_timer_ref: nil})
        |> add_to_condition_queue(condition_name, context_key, from)
        |> grant_next_in_queue()
    end
  end

  defp do_signal(state, condition_name, signal_all, lease_id, idempotency_key) do
    cond do
      state.current_owner == nil or state.fencing_token != lease_id ->
        response = %SignalResponse{threads_woken: 0}
        state = cache_idempotency(state, idempotency_key, response)
        {response, state}

      true ->
        {woken, state} = move_condition_to_lock(state, condition_name, signal_all)
        response = %SignalResponse{threads_woken: woken}
        state = cache_idempotency(state, idempotency_key, response)
        {response, state}
    end
  end

  defp add_to_condition_queue(state, condition_name, context_key, from) do
    queue = Map.get(state.condition_queues, condition_name, :queue.new())
    queue = :queue.in({context_key, from}, queue)
    %{state | condition_queues: Map.put(state.condition_queues, condition_name, queue)}
  end

  defp move_condition_to_lock(state, condition_name, signal_all) do
    queue = Map.get(state.condition_queues, condition_name, :queue.new())

    {woken, lock_queue, remaining} =
      if signal_all do
        move_all(queue, state.lock_queue)
      else
        move_one(queue, state.lock_queue)
      end

    condition_queues =
      if :queue.is_empty(remaining) do
        Map.delete(state.condition_queues, condition_name)
      else
        Map.put(state.condition_queues, condition_name, remaining)
      end

    {woken, %{state | lock_queue: lock_queue, condition_queues: condition_queues}}
  end

  defp move_one(cond_queue, lock_queue) do
    case :queue.out(cond_queue) do
      {:empty, _} ->
        {0, lock_queue, cond_queue}

      {{:value, {context_key, from}}, rest} ->
        lock_queue = :queue.in({:condwait, context_key, from}, lock_queue)
        {1, lock_queue, rest}
    end
  end

  defp move_all(cond_queue, lock_queue) do
    move_all(cond_queue, lock_queue, 0)
  end

  defp move_all(cond_queue, lock_queue, count) do
    case :queue.out(cond_queue) do
      {:empty, _} ->
        {count, lock_queue, cond_queue}

      {{:value, {context_key, from}}, rest} ->
        lock_queue = :queue.in({:condwait, context_key, from}, lock_queue)
        move_all(rest, lock_queue, count + 1)
    end
  end

  # --- Idempotency ---

  defp check_idempotency(state, key) do
    case Map.get(state.idempotency_cache, key) do
      nil -> :miss
      response -> {:hit, response}
    end
  end

  defp cache_idempotency(state, key, response) do
    cache = Map.put(state.idempotency_cache, key, response)

    cache =
      if map_size(cache) > @idempotency_cache_max do
        cache
        |> Map.keys()
        |> Enum.take(div(@idempotency_cache_max, 2))
        |> Enum.reduce(cache, &Map.delete(&2, &1))
      else
        cache
      end

    %{state | idempotency_cache: cache}
  end

  # --- Lease Timer ---

  defp reset_lease_timer(state) do
    state = cancel_lease_timer(state)
    ref = Process.send_after(self(), :lease_expired, @default_ttl_ms)
    %{state | lease_timer_ref: ref}
  end

  defp cancel_lease_timer(%{lease_timer_ref: nil} = state), do: state

  defp cancel_lease_timer(%{lease_timer_ref: ref} = state) do
    Process.cancel_timer(ref)
    %{state | lease_timer_ref: nil}
  end

  # --- Registry Helpers ---

  defp via(namespace, name) do
    {:via, Horde.Registry, {Server.MonitorRegistry, {namespace, name}}}
  end

  defp lookup(namespace, name) do
    case Horde.Registry.lookup(Server.MonitorRegistry, {namespace, name}) do
      [{pid, _}] -> pid
      [] -> nil
    end
  end

  defp ensure_started(namespace, name) do
    case lookup(namespace, name) do
      nil ->
        case Horde.DynamicSupervisor.start_child(
               Server.MonitorSupervisor,
               {__MODULE__, {namespace, name}}
             ) do
          {:ok, pid} -> pid
          {:error, {:already_started, pid}} -> pid
        end

      pid ->
        pid
    end
  end

  defp context_to_key(nil), do: nil

  defp context_to_key(context) do
    {context.host_id, context.process_id, context.thread_id}
  end
end
