defmodule Server.TokenStore do
  @moduledoc """
  Mnesia-backed persistence for fencing tokens.

  Ensures that when a MonitorWorker respawns (e.g. after a node crash
  and Horde redistribution), it resumes from the last known fencing
  token rather than resetting to 0.
  """

  @table :monitor_tokens

  @doc """
  Initializes the Mnesia schema and token table.

  Must be called once during application startup, before any
  MonitorWorker processes are started.
  """
  def setup do
    nodes = [node() | Node.list()]

    # create_schema requires Mnesia stopped; handle already-running gracefully
    case :mnesia.create_schema(nodes) do
      :ok -> :ok
      {:error, {_, {:already_exists, _}}} -> :ok
    end

    :mnesia.start()

    # Use disc_copies when running as a named node (distributed),
    # ram_copies otherwise (tests, dev without --sname/--name).
    copy_type = if Node.alive?(), do: :disc_copies, else: :ram_copies

    table_opts = [
      {copy_type, nodes},
      attributes: [:monitor_id, :fencing_token],
      type: :set
    ]

    case :mnesia.create_table(@table, table_opts) do
      {:atomic, :ok} -> :ok
      {:aborted, {:already_exists, @table}} -> :ok
    end

    :mnesia.wait_for_tables([@table], 5_000)
  end

  @doc """
  Persists the fencing token for a monitor. Called after every token increment.
  """
  def persist_token(monitor_id, fencing_token) do
    :mnesia.activity(:sync_transaction, fn ->
      :mnesia.write({@table, monitor_id, fencing_token})
    end)
  end

  @doc """
  Reads the last persisted fencing token for a monitor.
  Returns 0 if no token has been persisted yet.
  """
  def read_token(monitor_id) do
    case :mnesia.activity(:sync_transaction, fn ->
           :mnesia.read(@table, monitor_id)
         end) do
      [{@table, ^monitor_id, token}] -> token
      [] -> 0
    end
  end
end
