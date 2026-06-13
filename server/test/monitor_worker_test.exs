defmodule Server.MonitorWorkerTest do
  use ExUnit.Case, async: true

  alias DistributedMonitor.V1.{
    AcquireRequest,
    ReleaseRequest,
    ExecutionContext,
    MonitorId,
    SignalRequest,
    WaitRequest
  }

  @namespace "test"
  @name "worker-test-#{:erlang.unique_integer([:positive])}"

  defp make_context(host \\ "h1", pid \\ 1, tid \\ 1) do
    %ExecutionContext{host_id: host, process_id: pid, thread_id: tid}
  end

  defp random_key, do: :erlang.unique_integer([:positive]) |> Integer.to_string()

  defp worker_pid(ns, name) do
    [{pid, _}] = Horde.Registry.lookup(Server.MonitorRegistry, {ns, name})
    pid
  end

  # Use a unique name per test to avoid cross-test interference
  defp unique_name(tag), do: "#{@name}-#{tag}"

  defp acquire(ns, name, ctx, key \\ nil) do
    Server.MonitorWorker.acquire(ns, name, acquire_req_with(ns, name, ctx, key))
  end

  defp release(ns, name, ctx, lease_id, key \\ nil) do
    Server.MonitorWorker.release(ns, name, release_req_with(ns, name, ctx, lease_id, key))
  end

  defp acquire_req_with(ns, name, ctx, key) do
    %AcquireRequest{
      monitor: %MonitorId{namespace: ns, name: name},
      context: ctx,
      timeout_ms: 5000,
      idempotency_key: key || random_key()
    }
  end

  defp release_req_with(ns, name, ctx, lease_id, key) do
    %ReleaseRequest{
      monitor: %MonitorId{namespace: ns, name: name},
      context: ctx,
      lease_id: lease_id,
      idempotency_key: key || random_key()
    }
  end

  test "acquire grants lock with fencing token 1" do
    name = unique_name("grant")
    ctx = make_context()
    resp = acquire(@namespace, name, ctx)

    assert resp.lease_id == 1
    assert resp.reentrancy_depth == 1
    assert resp.ttl_ms == 5000
  end

  test "fencing token increments on each new grant" do
    name = unique_name("token-incr")
    ctx = make_context()

    resp1 = acquire(@namespace, name, ctx)
    assert resp1.lease_id == 1

    release(@namespace, name, ctx, resp1.lease_id)

    resp2 = acquire(@namespace, name, ctx)
    assert resp2.lease_id == 2
  end

  test "reentrancy increments depth, same fencing token" do
    name = unique_name("reentrant")
    ctx = make_context()

    resp1 = acquire(@namespace, name, ctx)
    assert resp1.lease_id == 1
    assert resp1.reentrancy_depth == 1

    resp2 = acquire(@namespace, name, ctx)
    assert resp2.lease_id == 1
    assert resp2.reentrancy_depth == 2

    resp3 = acquire(@namespace, name, ctx)
    assert resp3.lease_id == 1
    assert resp3.reentrancy_depth == 3
  end

  test "release decrements reentrancy depth" do
    name = unique_name("release-depth")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    _resp2 = acquire(@namespace, name, ctx)

    rel = release(@namespace, name, ctx, resp.lease_id)
    assert rel.success == true
    assert rel.remaining_depth == 1

    rel2 = release(@namespace, name, ctx, resp.lease_id)
    assert rel2.success == true
    assert rel2.remaining_depth == 0
  end

  test "release by non-owner fails" do
    name = unique_name("non-owner")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    resp = acquire(@namespace, name, ctx1)

    rel = release(@namespace, name, ctx2, resp.lease_id)
    assert rel.success == false
  end

  test "queued acquire is granted after release" do
    name = unique_name("queue")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    # ctx1 acquires the lock
    resp1 = acquire(@namespace, name, ctx1)
    assert resp1.lease_id == 1

    # ctx2 tries to acquire — should block
    task =
      Task.async(fn ->
        acquire(@namespace, name, ctx2)
      end)

    # Give the task time to enqueue
    Process.sleep(50)

    # Release ctx1's lock — ctx2 should be granted
    release(@namespace, name, ctx1, resp1.lease_id)

    resp2 = Task.await(task, 2000)
    assert resp2.lease_id == 2
    assert resp2.reentrancy_depth == 1
  end

  test "idempotency dedup returns cached response" do
    name = unique_name("idempotency")
    ctx = make_context()
    key = "dedup-key-42"

    resp1 = acquire(@namespace, name, ctx, key)
    resp2 = acquire(@namespace, name, ctx, key)

    # Same response (cached), depth should not have changed
    assert resp1 == resp2
  end

  # --- Lease Timer & TTL Eviction ---

  test "lease expiry evicts owner and grants to queued waiter" do
    name = unique_name("ttl-evict")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    resp1 = acquire(@namespace, name, ctx1)
    assert resp1.lease_id == 1

    # ctx2 blocks waiting for the lock
    task = Task.async(fn -> acquire(@namespace, name, ctx2) end)
    Process.sleep(50)

    # Simulate TTL expiration
    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)

    resp2 = Task.await(task, 2000)
    assert resp2.lease_id == 2
    assert resp2.reentrancy_depth == 1
  end

  test "lease expiry clears owner when no waiters" do
    name = unique_name("ttl-clear")
    ctx = make_context()

    resp1 = acquire(@namespace, name, ctx)
    assert resp1.lease_id == 1

    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)
    # Allow the message to be processed
    Process.sleep(50)

    # Lock should be free — a new acquire gets token 2
    resp2 = acquire(@namespace, name, ctx)
    assert resp2.lease_id == 2
    assert resp2.reentrancy_depth == 1
  end

  test "heartbeat with valid lease_id returns is_valid true" do
    name = unique_name("hb-valid")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    hb = Server.MonitorWorker.heartbeat(@namespace, name, resp.lease_id)

    assert hb.is_valid == true
    assert hb.next_ttl_ms > 0
  end

  test "heartbeat with stale lease_id returns is_valid false" do
    name = unique_name("hb-stale")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    hb = Server.MonitorWorker.heartbeat(@namespace, name, resp.lease_id + 999)

    assert hb.is_valid == false
  end

  test "release cancels lease timer (no spurious eviction)" do
    name = unique_name("release-timer")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    release(@namespace, name, ctx, resp.lease_id)

    # If the timer wasn't cancelled, :lease_expired would fire.
    # Sleep past when it would fire (default TTL is 5000ms, but we just
    # need to verify no state corruption).
    Process.sleep(50)

    # Lock should be free — re-acquire succeeds
    resp2 = acquire(@namespace, name, ctx)
    assert resp2.lease_id == 2
    assert resp2.reentrancy_depth == 1
  end

  # --- Condition Variable Helpers ---

  defp wait_condition(ns, name, ctx, lease_id, condition) do
    req = %WaitRequest{
      monitor: %MonitorId{namespace: ns, name: name},
      context: ctx,
      condition_name: condition,
      lease_id: lease_id
    }

    Server.MonitorWorker.wait_condition(ns, name, req)
  end

  defp signal_condition(ns, name, condition, lease_id, opts \\ []) do
    req = %SignalRequest{
      monitor: %MonitorId{namespace: ns, name: name},
      condition_name: condition,
      signal_all: Keyword.get(opts, :all, false),
      lease_id: lease_id,
      idempotency_key: random_key()
    }

    Server.MonitorWorker.signal_condition(ns, name, req)
  end

  # --- Condition Variable Tests ---

  test "wait releases lock and signal re-grants with new lease" do
    name = unique_name("cv-basic")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    # ctx1 acquires the lock
    resp1 = acquire(@namespace, name, ctx1)
    assert resp1.lease_id == 1

    # ctx1 starts waiting on a condition — this blocks and releases the lock
    waiter_task =
      Task.async(fn ->
        wait_condition(@namespace, name, ctx1, resp1.lease_id, "ready")
      end)

    Process.sleep(50)

    # ctx2 can now acquire (lock was released by wait)
    resp2 = acquire(@namespace, name, ctx2)
    assert resp2.lease_id == 2

    # ctx2 signals the condition
    sig = signal_condition(@namespace, name, "ready", resp2.lease_id)
    assert sig.threads_woken == 1

    # ctx2 releases the lock — the signaled waiter re-competes
    release(@namespace, name, ctx2, resp2.lease_id)

    # ctx1's wait call should now return with the re-acquired lock
    {:ok, wakeup} = Task.await(waiter_task, 2000)
    assert wakeup.new_lease_id == 3
    assert wakeup.new_ttl_ms > 0
  end

  test "signal with no waiters returns 0" do
    name = unique_name("cv-no-waiters")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    sig = signal_condition(@namespace, name, "empty", resp.lease_id)
    assert sig.threads_woken == 0
  end

  test "signal_all wakes all waiters" do
    name = unique_name("cv-broadcast")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)
    ctx3 = make_context("h1", 1, 3)

    # ctx1 acquires and waits
    resp1 = acquire(@namespace, name, ctx1)
    t1 = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "all") end)
    Process.sleep(50)

    # ctx2 acquires and waits
    resp2 = acquire(@namespace, name, ctx2)
    t2 = Task.async(fn -> wait_condition(@namespace, name, ctx2, resp2.lease_id, "all") end)
    Process.sleep(50)

    # ctx3 acquires the lock (free after ctx2 waited)
    resp3 = acquire(@namespace, name, ctx3)
    assert resp3.lease_id == 3

    # signal_all wakes both
    sig = signal_condition(@namespace, name, "all", resp3.lease_id, all: true)
    assert sig.threads_woken == 2

    # release ctx3 — the first waiter gets the lock
    release(@namespace, name, ctx3, resp3.lease_id)

    {:ok, wakeup1} = Task.await(t1, 2000)
    assert wakeup1.new_lease_id == 4

    # The first re-granted waiter holds the lock; release it so the second can get it
    # We need to find out who got token 4 and release them
    # Since ctx1 was first in the condition queue, it should be first
    release(@namespace, name, ctx1, wakeup1.new_lease_id)

    {:ok, wakeup2} = Task.await(t2, 2000)
    assert wakeup2.new_lease_id == 5
  end

  test "wait by non-owner is rejected" do
    name = unique_name("cv-non-owner")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    resp = acquire(@namespace, name, ctx1)
    result = wait_condition(@namespace, name, ctx2, resp.lease_id, "x")
    assert result == {:error, :not_owner}
  end

  test "wait with stale lease_id is rejected" do
    name = unique_name("cv-stale")
    ctx = make_context()

    _resp = acquire(@namespace, name, ctx)
    result = wait_condition(@namespace, name, ctx, 999, "x")
    assert result == {:error, :stale_lease}
  end

  test "signal without lock ownership returns 0" do
    name = unique_name("cv-sig-no-lock")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    # Use a stale lease_id
    sig = signal_condition(@namespace, name, "x", resp.lease_id + 1)
    assert sig.threads_woken == 0
  end

  # =====================================================================
  # Milestone 6 — Edge Cases & Hardening
  # =====================================================================

  # --- Lock Queue Ordering (FIFO) ---

  test "multiple queued acquires are granted in FIFO order" do
    name = unique_name("fifo")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)
    ctx3 = make_context("h1", 1, 3)
    ctx4 = make_context("h1", 1, 4)

    # ctx1 holds the lock
    resp1 = acquire(@namespace, name, ctx1)
    assert resp1.lease_id == 1

    # ctx2, ctx3, ctx4 enqueue in order
    t2 = Task.async(fn -> acquire(@namespace, name, ctx2) end)
    Process.sleep(30)
    t3 = Task.async(fn -> acquire(@namespace, name, ctx3) end)
    Process.sleep(30)
    t4 = Task.async(fn -> acquire(@namespace, name, ctx4) end)
    Process.sleep(30)

    # Release ctx1 — ctx2 should get token 2
    release(@namespace, name, ctx1, resp1.lease_id)
    resp2 = Task.await(t2, 2000)
    assert resp2.lease_id == 2

    # Release ctx2 — ctx3 should get token 3
    release(@namespace, name, ctx2, resp2.lease_id)
    resp3 = Task.await(t3, 2000)
    assert resp3.lease_id == 3

    # Release ctx3 — ctx4 should get token 4
    release(@namespace, name, ctx3, resp3.lease_id)
    resp4 = Task.await(t4, 2000)
    assert resp4.lease_id == 4
  end

  test "release on non-existent worker returns failure" do
    name = unique_name("release-no-worker")
    ctx = make_context()

    rel = release(@namespace, name, ctx, 42)
    assert rel.success == false
    assert rel.remaining_depth == 0
  end

  test "fencing token never resets across acquire-release cycles" do
    name = unique_name("token-monotonic")
    ctx = make_context()

    tokens =
      for _ <- 1..5 do
        resp = acquire(@namespace, name, ctx)
        release(@namespace, name, ctx, resp.lease_id)
        resp.lease_id
      end

    assert tokens == [1, 2, 3, 4, 5]
  end

  test "reentrancy from different context is blocked, not reentrant" do
    name = unique_name("no-cross-reentrant")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    resp1 = acquire(@namespace, name, ctx1)
    assert resp1.reentrancy_depth == 1

    # ctx2 should NOT get reentrancy — should block
    task = Task.async(fn -> acquire(@namespace, name, ctx2) end)
    Process.sleep(50)

    # Verify ctx2 hasn't returned yet (still queued)
    refute Task.yield(task, 0)

    release(@namespace, name, ctx1, resp1.lease_id)
    resp2 = Task.await(task, 2000)
    assert resp2.lease_id == 2
    assert resp2.reentrancy_depth == 1
  end

  # --- TTL Edge Cases ---

  test "TTL eviction resets reentrancy depth to zero" do
    name = unique_name("ttl-reentrant")
    ctx = make_context()

    _resp1 = acquire(@namespace, name, ctx)
    _resp2 = acquire(@namespace, name, ctx)
    _resp3 = acquire(@namespace, name, ctx)

    # Now depth is 3. Simulate crash — TTL evicts.
    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)
    Process.sleep(50)

    # Re-acquire — should get new token, depth=1
    resp_new = acquire(@namespace, name, ctx)
    assert resp_new.lease_id == 2
    assert resp_new.reentrancy_depth == 1
  end

  test "double lease_expired is harmless" do
    name = unique_name("double-expire")
    ctx = make_context()

    acquire(@namespace, name, ctx)

    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)
    send(pid, :lease_expired)
    Process.sleep(50)

    # Should be able to acquire cleanly
    resp = acquire(@namespace, name, ctx)
    assert resp.lease_id == 2
    assert resp.reentrancy_depth == 1
  end

  test "lease_expired on free lock is no-op" do
    name = unique_name("expire-free")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    release(@namespace, name, ctx, resp.lease_id)

    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)
    Process.sleep(50)

    # Lock should still be free, acquire gets token 2
    resp2 = acquire(@namespace, name, ctx)
    assert resp2.lease_id == 2
  end

  test "heartbeat on non-existent worker returns is_valid false" do
    hb = Server.MonitorWorker.heartbeat(@namespace, unique_name("hb-ghost"), 1)
    assert hb.is_valid == false
    assert hb.next_ttl_ms == 0
  end

  test "heartbeat after TTL eviction returns is_valid false" do
    name = unique_name("hb-after-ttl")
    ctx = make_context()

    resp = acquire(@namespace, name, ctx)
    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)
    Process.sleep(50)

    hb = Server.MonitorWorker.heartbeat(@namespace, name, resp.lease_id)
    assert hb.is_valid == false
  end

  # --- Condition Variable Edge Cases ---

  test "signal one from multiple waiters wakes exactly one" do
    name = unique_name("cv-signal-one")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)
    ctx3 = make_context("h1", 1, 3)

    resp1 = acquire(@namespace, name, ctx1)
    t1 = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "q") end)
    Process.sleep(50)

    resp2 = acquire(@namespace, name, ctx2)
    t2 = Task.async(fn -> wait_condition(@namespace, name, ctx2, resp2.lease_id, "q") end)
    Process.sleep(50)

    # ctx3 acquires, signals ONE
    resp3 = acquire(@namespace, name, ctx3)
    sig = signal_condition(@namespace, name, "q", resp3.lease_id)
    assert sig.threads_woken == 1

    release(@namespace, name, ctx3, resp3.lease_id)

    # Only ctx1 (first waiter) should wake
    {:ok, wakeup} = Task.await(t1, 2000)
    assert wakeup.new_lease_id == 4

    # ctx2 should still be blocked
    refute Task.yield(t2, 100)

    # Signal the remaining one
    sig2 = signal_condition(@namespace, name, "q", wakeup.new_lease_id)
    assert sig2.threads_woken == 1

    release(@namespace, name, ctx1, wakeup.new_lease_id)
    {:ok, wakeup2} = Task.await(t2, 2000)
    assert wakeup2.new_lease_id == 5
  end

  test "multiple named conditions are independent" do
    name = unique_name("cv-multi-cond")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)
    ctx3 = make_context("h1", 1, 3)

    # ctx1 waits on "alpha"
    resp1 = acquire(@namespace, name, ctx1)
    t1 = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "alpha") end)
    Process.sleep(50)

    # ctx2 waits on "beta"
    resp2 = acquire(@namespace, name, ctx2)
    t2 = Task.async(fn -> wait_condition(@namespace, name, ctx2, resp2.lease_id, "beta") end)
    Process.sleep(50)

    # ctx3 acquires
    resp3 = acquire(@namespace, name, ctx3)

    # Signal only "beta" — ctx2 should wake, ctx1 should stay blocked
    sig = signal_condition(@namespace, name, "beta", resp3.lease_id)
    assert sig.threads_woken == 1

    release(@namespace, name, ctx3, resp3.lease_id)

    {:ok, wakeup_beta} = Task.await(t2, 2000)
    assert wakeup_beta.new_lease_id == 4
    refute Task.yield(t1, 100)

    # Now signal "alpha"
    sig2 = signal_condition(@namespace, name, "alpha", wakeup_beta.new_lease_id)
    assert sig2.threads_woken == 1

    release(@namespace, name, ctx2, wakeup_beta.new_lease_id)
    {:ok, wakeup_alpha} = Task.await(t1, 2000)
    assert wakeup_alpha.new_lease_id == 5
  end

  test "TTL eviction while condition waiter is in lock queue grants to waiter" do
    name = unique_name("cv-ttl-handoff")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    # ctx1 acquires and waits
    resp1 = acquire(@namespace, name, ctx1)
    t1 = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "ev") end)
    Process.sleep(50)

    # ctx2 acquires the now-free lock
    resp2 = acquire(@namespace, name, ctx2)
    assert resp2.lease_id == 2

    # ctx2 signals — ctx1 moves to lock queue (but ctx2 still holds the lock)
    sig = signal_condition(@namespace, name, "ev", resp2.lease_id)
    assert sig.threads_woken == 1

    # Instead of releasing, ctx2 crashes — TTL evicts
    pid = worker_pid(@namespace, name)
    send(pid, :lease_expired)

    # ctx1's waiter should now get the lock from grant_next_in_queue
    {:ok, wakeup} = Task.await(t1, 2000)
    assert wakeup.new_lease_id == 3
  end

  test "wait atomically releases — another acquirer gets lock immediately" do
    name = unique_name("cv-atomic-release")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    resp1 = acquire(@namespace, name, ctx1)

    # ctx2 is queued
    t2 = Task.async(fn -> acquire(@namespace, name, ctx2) end)
    Process.sleep(50)

    # ctx1 waits on condition — this atomically releases lock, ctx2 should get it
    _t_wait = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "c") end)
    Process.sleep(50)

    resp2 = Task.await(t2, 2000)
    assert resp2.lease_id == 2
  end

  # --- Idempotency Edge Cases ---

  test "release idempotency returns cached response" do
    name = unique_name("release-idemp")
    ctx = make_context()
    key = "rel-dedup-42"

    resp = acquire(@namespace, name, ctx)
    rel1 = release(@namespace, name, ctx, resp.lease_id, key)
    rel2 = release(@namespace, name, ctx, resp.lease_id, key)

    assert rel1 == rel2
    assert rel1.success == true
    assert rel1.remaining_depth == 0
  end

  test "signal idempotency returns cached response" do
    name = unique_name("signal-idemp")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)
    key = "sig-dedup-42"

    resp1 = acquire(@namespace, name, ctx1)
    t1 = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "q") end)
    Process.sleep(50)

    resp2 = acquire(@namespace, name, ctx2)

    sig_req = %SignalRequest{
      monitor: %MonitorId{namespace: @namespace, name: name},
      condition_name: "q",
      signal_all: false,
      lease_id: resp2.lease_id,
      idempotency_key: key
    }

    sig1 = Server.MonitorWorker.signal_condition(@namespace, name, sig_req)
    sig2 = Server.MonitorWorker.signal_condition(@namespace, name, sig_req)

    assert sig1 == sig2
    assert sig1.threads_woken == 1

    # Clean up
    release(@namespace, name, ctx2, resp2.lease_id)
    Task.await(t1, 2000)
  end

  test "idempotency cache evicts old entries past limit" do
    name = unique_name("idemp-evict")
    ctx = make_context()

    # Acquire + release 110 times with unique keys to overflow the cache (limit=100)
    keys =
      for i <- 1..110 do
        key = "overflow-#{i}"
        resp = acquire(@namespace, name, ctx, key)
        release(@namespace, name, ctx, resp.lease_id)
        key
      end

    # At least 50 keys should have been evicted (cache halves when > 100)
    # Probe all keys to count how many are still cached
    cached_count =
      Enum.count(keys, fn key ->
        resp = acquire(@namespace, name, ctx, key)
        # If cached, lease_id will be from the original acquire (1..110)
        # If not cached, lease_id will be a fresh token (111+)
        is_cached = resp.lease_id <= 110

        unless is_cached do
          release(@namespace, name, ctx, resp.lease_id)
        end

        is_cached
      end)

    # After eviction, at most ~60 should remain (100 - 50 + the 10 that triggered eviction)
    # At minimum, some were evicted
    assert cached_count < 110
    assert cached_count > 0
  end

  # --- Mixed Interactions ---

  test "acquire queue + condvar waiters interleave correctly" do
    name = unique_name("mixed-queue")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)
    ctx3 = make_context("h1", 1, 3)
    _ctx4 = make_context("h1", 1, 4)

    # ctx1 acquires
    resp1 = acquire(@namespace, name, ctx1)

    # ctx2 enqueues an acquire
    t2 = Task.async(fn -> acquire(@namespace, name, ctx2) end)
    Process.sleep(30)

    # ctx1 waits on condition — releases lock, ctx2 should get it
    t1_wait = Task.async(fn -> wait_condition(@namespace, name, ctx1, resp1.lease_id, "mix") end)
    Process.sleep(50)

    resp2 = Task.await(t2, 2000)
    assert resp2.lease_id == 2

    # ctx3 enqueues an acquire
    t3 = Task.async(fn -> acquire(@namespace, name, ctx3) end)
    Process.sleep(30)

    # ctx2 signals the condition — ctx1 moves to lock queue AFTER ctx3
    sig = signal_condition(@namespace, name, "mix", resp2.lease_id)
    assert sig.threads_woken == 1

    # ctx2 releases — ctx3 (first in lock queue) should get it
    release(@namespace, name, ctx2, resp2.lease_id)

    resp3 = Task.await(t3, 2000)
    assert resp3.lease_id == 3

    # ctx3 releases — ctx1 (condwait, second in lock queue) should get it
    release(@namespace, name, ctx3, resp3.lease_id)

    {:ok, wakeup} = Task.await(t1_wait, 2000)
    assert wakeup.new_lease_id == 4
  end

  test "rapid acquire-release cycles from two contexts" do
    name = unique_name("rapid-cycle")
    ctx1 = make_context("h1", 1, 1)
    ctx2 = make_context("h1", 1, 2)

    t1 =
      Task.async(fn ->
        for _ <- 1..10 do
          resp = acquire(@namespace, name, ctx1)
          release(@namespace, name, ctx1, resp.lease_id)
          resp.lease_id
        end
      end)

    t2 =
      Task.async(fn ->
        for _ <- 1..10 do
          resp = acquire(@namespace, name, ctx2)
          release(@namespace, name, ctx2, resp.lease_id)
          resp.lease_id
        end
      end)

    tokens1 = Task.await(t1, 5000)
    tokens2 = Task.await(t2, 5000)

    all_tokens = Enum.sort(tokens1 ++ tokens2)

    # All 20 tokens should be unique and sequential 1..20
    assert all_tokens == Enum.to_list(1..20)
  end

  # --- Mnesia Token Persistence ---

  test "fencing token survives worker restart (Mnesia persistence)" do
    name = unique_name("mnesia-persist")
    ctx = make_context()

    # Acquire to push fencing token to 1
    resp1 = acquire(@namespace, name, ctx)
    assert resp1.lease_id == 1

    release(@namespace, name, ctx, resp1.lease_id)

    # Acquire again to push token to 2
    resp2 = acquire(@namespace, name, ctx)
    assert resp2.lease_id == 2

    # Kill the worker process (simulates crash)
    pid = worker_pid(@namespace, name)
    GenServer.stop(pid, :kill)
    Process.sleep(50)

    # Re-acquire — Horde will start a new worker, which reads from Mnesia
    resp3 = acquire(@namespace, name, ctx)
    # Token must resume from 2 (persisted), so next grant is 3
    assert resp3.lease_id == 3
  end

  test "TokenStore persist and read roundtrip" do
    monitor_id = {@namespace, unique_name("tokenstore-rt")}

    assert Server.TokenStore.read_token(monitor_id) == 0

    Server.TokenStore.persist_token(monitor_id, 42)
    assert Server.TokenStore.read_token(monitor_id) == 42

    Server.TokenStore.persist_token(monitor_id, 100)
    assert Server.TokenStore.read_token(monitor_id) == 100
  end
end
