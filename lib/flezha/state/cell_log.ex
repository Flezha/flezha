defmodule Flezha.State.CellLog do
  @moduledoc """
  The node's shared Cell log: every Cell's records in `FLEZHA_STATE_LOG_STRIPES`
  append-only stripes under `<state_root>/_log/`, written and synced by
  `flz_nif` on one thread per stripe, so a sync costs one `fdatasync` per
  stripe however many Cells it covers.

  A Cell's records leave and enter the log as the `RecordFrame` bytes a
  per-Cell `.wal` held (`read/3`, `replace/2`). A cut, a rewind, a delete and a
  rename are entries, never file rewrites. The index of where each Cell's live
  records lie is the log's own, built at open from the segments' footers and a
  scan of the segments a crash left unsealed.

  New because no existing module holds a node-wide record store; this process
  only opens the log for the current state root and runs its reclaim.
  """

  use GenServer
  use Flezha.Process.Timer, keys: [:reclaim]

  require Logger

  alias Flezha.Config
  alias Flezha.Config.Durations
  alias Flezha.State.Frame
  alias Flezha.Transport.Native

  @open {__MODULE__, :open}
  @paths {__MODULE__, :paths}
  @first -0x8000000000000000
  @last 0x7FFFFFFFFFFFFFFF

  @type cell_id :: {relay_class :: binary(), tasklet_id :: binary(), cell_key :: binary()}
  @type pos :: {non_neg_integer(), non_neg_integer()}

  @doc "`:state_root` answers the current state root (`Flezha.State.Paths.state_root/0`)."
  def start_link(opts),
    do: GenServer.start_link(__MODULE__, Keyword.take(opts, [:state_root]), name: __MODULE__)

  @doc "The stripe `cell_id` appends to."
  @spec stripe_of(cell_id()) :: non_neg_integer()
  def stripe_of(cell_id), do: Native.cell_log_stripe_of(log(), cell_id)

  @doc "Append one or more `RecordFrame`s; the stripe position after them."
  @spec append(cell_id(), binary()) :: {:ok, pos()} | {:error, term()}
  def append(cell_id, frames), do: Native.cell_log_append(log(), cell_id, frames)

  @doc "Drop `cell_id`'s records at or below `seq`."
  def cut(cell_id, seq), do: control(cell_id, {:cut, seq})

  @doc "Drop `cell_id`'s records above `seq` written so far."
  def rewind(cell_id, seq), do: control(cell_id, {:rewind, seq})

  @doc "Drop every record of `cell_id`."
  def drop(cell_id), do: control(cell_id, :drop)

  @doc "Make `cell_id`'s records `to`'s, dropping `to`'s own, synced."
  def rename(cell_id, to),
    do: with(:ok <- control(cell_id, {:rename, to}), do: synced(log(), [cell_id, to]))

  defp control(cell_id, op), do: done(Native.cell_log_control(log(), cell_id, op))

  defp done({:ok, _pos}), do: :ok
  defp done(refused), do: refused

  @doc """
  Sync `stripe`; `pid` is sent `{tag, {:ok, pos}}` with how far it is durable,
  or `{tag, {:error, reason}}`. `{:error, reason}` at once from a refusing stripe.
  """
  @spec sync(non_neg_integer(), pid(), term()) :: :ok | {:error, term()}
  def sync(stripe, pid, tag), do: done(Native.cell_log_sync(log(), stripe, pid, tag))

  @doc "Sync `stripe` and wait for it."
  @spec sync_wait(non_neg_integer()) :: {:ok, pos()} | {:error, term()}
  def sync_wait(stripe), do: Native.cell_log_sync_wait(log(), stripe)

  @doc "Sync every stripe a Cell's records lie in, and wait for them."
  @spec sync_all() :: :ok | {:error, term()}
  def sync_all() do
    log = log()
    synced(log, Native.cell_log_cells(log, nil))
  end

  @doc "`cell_id`'s records with seqs in `from..to`, as a `.wal` would hold them."
  @spec read(cell_id(), integer(), integer() | :latest) :: {:ok, binary()} | {:error, term()}
  def read(cell_id, from \\ @first, to \\ :latest)
  def read(cell_id, from, :latest), do: read(cell_id, from, @last)

  def read(cell_id, from, to),
    do: refusal(Native.cell_log_read(log(), cell_id, from, to), cell_id)

  @doc """
  `cell_id`'s lowest and highest live seq, the bytes its records span, and
  where its newest record ends in the log, which every append, cut and rewind
  moves; `nil` with no record.
  """
  @spec tail(cell_id()) ::
          {:ok, {integer(), integer(), non_neg_integer(), pos()} | nil} | {:error, term()}
  def tail(cell_id), do: refusal(Native.cell_log_tail(log(), cell_id), cell_id)

  @doc """
  Reduce over `cell_id`'s records from seq `from` on, oldest first:
  `fun.({seq, header, body}, acc)` answers `{:cont, acc}` or `{:halt, acc}`.
  A refused record answers its refusal.
  """
  @spec fold(
          cell_id(),
          acc,
          ({integer(), binary(), binary()}, acc -> {:cont, acc} | {:halt, acc}),
          integer()
        ) :: {:ok, acc} | {:error, term()}
        when acc: term()
  def fold(cell_id, acc, fun, from \\ @first) do
    with {:ok, bytes} <- read(cell_id, from) do
      Frame.fold_bytes(bytes, {:payload, inspect(cell_id)}, acc, fn {seq, header, body, _raw},
                                                                    acc ->
        fun.({seq, header, body}, acc)
      end)
    end
  end

  @doc "`fold/4` that raises on a refused record."
  def fold!(cell_id, acc, fun) do
    case fold(cell_id, acc, fun) do
      {:ok, acc} -> acc
      {:error, refusal} -> raise Frame.refusal_message(inspect(cell_id), refusal)
    end
  end

  @doc "The bytes `cell_id`'s live records span."
  def bytes(cell_id) do
    case tail(cell_id) do
      {:ok, {_low, _high, bytes, _end}} -> bytes
      _none -> 0
    end
  end

  @doc "Whether `cell_id` has a live record."
  def any?(cell_id), do: match?({:ok, {_, _, _, _}}, tail(cell_id))

  @doc "Every Cell with a live record, or those of `relay_class`."
  @spec cells(binary() | nil) :: [cell_id()]
  def cells(relay_class \\ nil), do: Native.cell_log_cells(log(), relay_class)

  @doc "Make `frames` all of `cell_id`'s records, `\"\"` none, and answer once that is synced."
  @spec replace(cell_id(), binary()) :: :ok | {:error, term()}
  def replace(cell_id, frames), do: replace_all([{cell_id, frames}])

  @doc "`replace/2` for each `{cell_id, frames}`, synced once for all of them."
  @spec replace_all([{cell_id(), binary()}]) :: :ok | {:error, term()}
  def replace_all(records), do: put_all(log(), records)

  @doc "Drop every Cell of `relay_class`, or every Cell with `nil`, synced."
  @spec drop_class(binary() | nil) :: :ok | {:error, term()}
  def drop_class(relay_class),
    do: put_all(log(), for(cell_id <- cells(relay_class), do: {cell_id, ""}))

  # Make each `{cell_id, frames}` all of its Cell's records, then sync them.
  defp put_all(log, records) do
    written =
      Enum.find_value(records, :ok, fn {cell_id, frames} ->
        with {:ok, _pos} <- Native.cell_log_control(log, cell_id, :drop),
             {:ok, _pos} <-
               if(frames == "",
                 do: {:ok, nil},
                 else: Native.cell_log_append(log, cell_id, frames)
               ),
             do: nil
      end)

    with :ok <- written, do: synced(log, Enum.map(records, &elem(&1, 0)))
  end

  defp synced(log, cells) do
    cells
    |> Enum.map(&Native.cell_log_stripe_of(log, &1))
    |> Enum.uniq()
    |> Enum.find_value(:ok, fn stripe ->
      with {:ok, _pos} <- Native.cell_log_sync_wait(log, stripe), do: nil
    end)
  end

  # A refused record, reported and named as `Flezha.State.Frame` names one.
  defp refusal({:error, {:refused, seq, segment, offset}}, cell_id),
    do:
      Frame.refuse(
        "#{inspect(cell_id)} in log segment #{segment}",
        :crc_mismatch,
        seq - 1,
        offset
      )

  defp refusal(answer, _cell_id), do: answer

  # The log of the current state root, opened on first use.
  defp log() do
    root = state_root()

    case :persistent_term.get(@open, nil) do
      {^root, log} -> log
      _other -> GenServer.call(__MODULE__, {:open, root}, :infinity)
    end
  end

  @impl true
  def init(paths) do
    :persistent_term.put(@paths, Map.new(paths))
    {:ok, arm_reclaim(%{timers: Flezha.Process.Timer.new()}), {:continue, :open}}
  end

  @impl true
  def handle_continue(:open, state) do
    _ = open(state_root())
    {:noreply, state}
  end

  defp state_root(), do: :persistent_term.get(@paths).state_root.()

  @impl true
  def handle_call({:open, root}, _from, state), do: {:reply, open(root), state}

  @impl true
  def handle_info(:reclaim, state) do
    state = timer_fired(state, :reclaim)

    with {_root, log} <- :persistent_term.get(@open, nil),
         {:error, reason} <-
           Native.cell_log_reclaim(log, Durations.get(:state_log_reclaim_age_ms)) do
      Logger.warning("[cell_log] reclaim refused: #{inspect(reason)}")
    end

    {:noreply, arm_reclaim(state)}
  end

  defp arm_reclaim(state),
    do: arm_timer(state, :reclaim, Durations.get(:state_log_reclaim_age_ms), :reclaim)

  # One root's log at a time: a test that moves the root leaves the old one
  # sealed and closed.
  defp open(root) do
    case :persistent_term.get(@open, nil) do
      {^root, log} ->
        log

      previous ->
        with {_root, old} <- previous, do: Native.cell_log_close(old)
        {:ok, log, repaired, refused} = Native.cell_log_open(root, stripes(), segment_bytes())
        report(repaired, refused)
        :persistent_term.put(@open, {root, log})
        log
    end
  end

  defp stripes(), do: Config.get(:state_log_stripes) || min(System.schedulers_online(), 16)
  defp segment_bytes(), do: Config.get(:state_log_segment_bytes)

  defp report(repaired, refused) do
    for {path, offset} <- repaired do
      :telemetry.execute(
        [:flezha, :state, :record_frame, :repaired],
        %{bytes: 0},
        %{path: path, reason: :torn_tail, last_seq: nil, offset: offset}
      )
    end

    for {cell_id, seq, path, offset} <- refused do
      Logger.error(
        "[cell_log] #{path} offset #{offset}: the record of #{inspect(cell_id)} at seq #{seq} " <>
          "fails its crc with records behind it; the Cell is refused and the bytes are kept"
      )
    end
  end
end
