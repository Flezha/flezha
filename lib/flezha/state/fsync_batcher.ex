defmodule Flezha.State.FsyncBatcher do
  @moduledoc """
  Single shared `GenServer` that has every dirty writer (`WalWriter`, input
  log) sync as soon as it can.

  Writers cast `mark_dirty/1` on the first append of a sync window, and the
  batcher casts `:fsync` to them at once, so they sync in their own processes
  and a writer behind a deep mailbox delays no one else's durability. Where a
  sync runs (a `Flezha.State.CellLog` stripe, an input log's syncer), every
  request that arrives while one is in progress joins the next: batches grow
  with load, and an idle record waits for one sync, never for a clock.

  `:agent_fsync_interval_ms` (default 0, legal range `[0, 1000]`, validated at
  `init/1`) is the least time between two rounds of asks, for disks that
  limit syncs per second: a mark inside it waits for the round at its end. At
  0 no timer is ever armed.

  A (re)started batcher asks every registered writer: a writer marks once per
  window, so a dirty set lost with a crashed batcher would otherwise never be
  rebuilt.
  """

  use GenServer
  use Flezha.Process.Timer, keys: [:tick]

  alias Flezha.Config.Durations
  alias Flezha.State.{CellLog, WalWriter, WriterRegistry}

  # `dirty_set`: writers marked and not yet asked, which only a floor or a
  # flush the writer did not confirm holds for longer than one message.
  defstruct [:dirty_set, :floor_ms, :last_round_at, timers: %{}]

  # ---------- Public API ----------

  def start_link(opts) when is_list(opts) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  # `server` defaults to the shared singleton; tests pass an isolated instance.
  @spec mark_dirty(tuple(), GenServer.server()) :: :ok
  def mark_dirty(cell_id, server \\ __MODULE__) do
    GenServer.cast(server, {:mark_dirty, cell_id})
  end

  @doc """
  Drop any pending dirty mark for `cell_id`. Called when a Cell
  is hard-deleted so no later round asks a writer that is being torn down.
  """
  @spec forget(tuple(), GenServer.server()) :: :ok
  def forget(cell_id, server \\ __MODULE__) do
    GenServer.cast(server, {:forget, cell_id})
  end

  @doc """
  Sync every dirty writer now and wait for each, primarily for tests.
  Idempotent and safe under load (a writer it could not reach is asked again).
  """
  @spec flush_now(GenServer.server()) :: :ok
  def flush_now(server \\ __MODULE__) do
    GenServer.call(server, :flush_now, Durations.get(:fsync_batcher_call_ms))
  end

  @doc """
  Synchronously flush every dirty `WalWriter`. Equivalent to
  `flush_now/0`; named separately so the node stop's flush row reads as
  what it is.
  """
  @spec flush_all(GenServer.server(), timeout()) :: :ok
  def flush_all(server \\ __MODULE__, timeout \\ Durations.get(:fsync_batcher_call_ms)) do
    GenServer.call(server, :flush_all, timeout)
  end

  @doc "The node stop's first finalise row: the writes synced before the hubs stop."
  def shutdown_steps,
    do: [%{scope: :node, order: 20, name: :fsync, run: &__MODULE__.flush_step/2}]

  @doc false
  def flush_step(_target, budget) do
    if Process.whereis(__MODULE__),
      do: flush_all(__MODULE__, min(budget, Durations.get(:shutdown_finalise_call_ms))),
      else: :ok
  end

  @spec dirty_set(GenServer.server()) :: MapSet.t()
  def dirty_set(server \\ __MODULE__),
    do: GenServer.call(server, :dirty_set, Durations.get(:fsync_batcher_call_ms))

  # ---------- GenServer ----------

  @impl true
  def init(opts) do
    interval = Keyword.get(opts, :interval_ms, configured_interval_ms())

    cond do
      not is_integer(interval) ->
        {:stop, {:invalid_interval, interval}}

      interval < Durations.get(:agent_fsync_min_interval_ms) or
          interval > Durations.get(:agent_fsync_max_interval_ms) ->
        {:stop,
         {:interval_out_of_range, interval,
          [
            Durations.get(:agent_fsync_min_interval_ms),
            Durations.get(:agent_fsync_max_interval_ms)
          ]}}

      true ->
        {:ok,
         schedule(%__MODULE__{
           dirty_set: MapSet.new(WriterRegistry.registered_ids()),
           floor_ms: interval
         })}
    end
  end

  @impl true
  def handle_cast({:mark_dirty, cell_id}, state) do
    {:noreply,
     schedule(%{state | dirty_set: collect_marks(MapSet.put(state.dirty_set, cell_id))})}
  end

  def handle_cast({:forget, cell_id}, state) do
    {:noreply, schedule(%{state | dirty_set: MapSet.delete(state.dirty_set, cell_id)})}
  end

  @impl true
  # A timed round's syncs may still be in flight once their writers have left
  # the dirty set, so the stripes are synced too before the caller hears back.
  def handle_call(flush, _from, state) when flush in [:flush_now, :flush_all] do
    state = state |> drain(:call) |> schedule()
    _ = CellLog.sync_all()
    {:reply, :ok, state}
  end

  def handle_call(:dirty_set, _from, state) do
    {:reply, state.dirty_set, state}
  end

  @impl true
  def handle_info(:tick, state), do: {:noreply, state |> timer_fired(:tick) |> drain(:cast)}

  # Marks already queued join this round: one round per wake-up, not per mark.
  defp collect_marks(dirty) do
    receive do
      {:"$gen_cast", {:mark_dirty, cell_id}} -> collect_marks(MapSet.put(dirty, cell_id))
    after
      0 -> dirty
    end
  end

  # A mark on an armed batcher leaves the timer alone: re-arming cancels, so a
  # steady stream of marks would push the round back for ever.
  defp schedule(state) do
    cond do
      MapSet.size(state.dirty_set) == 0 -> cancel_timer(state, :tick)
      timer_armed?(state, :tick) -> state
      (wait = until_floor(state)) > 0 -> arm_timer(state, :tick, wait, :tick)
      true -> drain(state, :cast)
    end
  end

  defp until_floor(%{floor_ms: 0}), do: 0
  defp until_floor(%{last_round_at: nil}), do: 0
  defp until_floor(%{floor_ms: floor, last_round_at: last}), do: max(last + floor - now_ms(), 0)

  defp now_ms(), do: System.monotonic_time(:millisecond)

  # A round casts; `flush_now`/`flush_all` call, because their callers need
  # every sync done when they return.
  defp drain(state, mode) do
    count = MapSet.size(state.dirty_set)

    # A writer that did not confirm its sync stays dirty for the next round.
    still_dirty = unsynced(state.dirty_set, mode)

    # Only emit when work happened: a flush that found nothing carries no signal.
    if count > 0 do
      :telemetry.execute(
        [:flezha, :state, :fsync, :tick],
        %{count: count},
        %{}
      )
    end

    %{state | dirty_set: MapSet.new(still_dirty), last_round_at: now_ms()}
  end

  # The cells whose sync was not confirmed. A call-mode drain syncs its
  # writers side by side: one stuck writer then costs the drain its own call
  # limit once rather than once per writer queued behind it, which would
  # outlast the caller's `fsync_batcher_call_ms`.
  defp unsynced(cells, :cast), do: Enum.filter(cells, &unsynced?(&1, :cast))

  defp unsynced(cells, :call) do
    cells
    |> Flezha.Parallel.map(&{&1, unsynced?(&1, :call)})
    |> Enum.flat_map(fn {cell_id, unsynced?} -> if unsynced?, do: [cell_id], else: [] end)
  end

  defp unsynced?(cell_id, mode) do
    case WriterRegistry.lookup(cell_id) do
      {:ok, pid} -> fsync(pid, mode) == :unreachable
      :error -> false
    end
  end

  # A cast reports nothing, so a round can never observe a failed sync; a
  # call-mode drain is what re-marks one.
  defp fsync(pid, :cast) do
    :ok = WalWriter.fsync_async(pid)
    :synced
  end

  # `WalWriter.fsync/1` declares its refusal rather than exiting, so there is no
  # exit to catch and the answer says which of two things happened.
  defp fsync(pid, :call) do
    case WalWriter.fsync(pid) do
      :ok ->
        :synced

      # The writer could not be reached: gone, wedged or mid-restart, all of
      # which the next round may find healthy.
      {:error, {:wal_writer_unavailable, _reason}} ->
        :unreachable

      # The writer refused its own file, and answers every write with that
      # refusal for the rest of its life. Re-marking it is a sync that can never
      # happen; the refusal is what leaves its relay unbound.
      {:error, {_reason, _last_seq, _offset}} ->
        :refused

      # A shape neither of the two above: keep the cell rather than drop a
      # sync on an answer nobody has read yet.
      _other ->
        :unreachable
    end
  end

  defp configured_interval_ms() do
    Durations.get(:agent_fsync_interval_ms)
  end
end
