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
  alias Flezha.State.{Frame, Paths}
  alias Flezha.Transport.Native

  @open {__MODULE__, :open}
  @first -0x8000000000000000
  @last 0x7FFFFFFFFFFFFFFF

  @type cell_id :: Paths.cell_id()
  @type pos :: {non_neg_integer(), non_neg_integer()}

  def start_link(_opts), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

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

  @doc "Make `cell_id`'s records `to`'s, dropping `to`'s own."
  def rename(cell_id, to), do: control(cell_id, {:rename, to})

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

  @doc "Make `frames` all of `cell_id`'s records, and answer once that is synced."
  @spec replace(cell_id(), binary()) :: :ok | {:error, term()}
  def replace(cell_id, frames) do
    with :ok <- drop(cell_id),
         {:ok, _pos} <- if(frames == "", do: {:ok, nil}, else: append(cell_id, frames)),
         do: synced([stripe_of(cell_id)])
  end

  @doc "`drop/1`, synced."
  @spec drop_synced(cell_id()) :: :ok | {:error, term()}
  def drop_synced(cell_id), do: with(:ok <- drop(cell_id), do: synced([stripe_of(cell_id)]))

  @doc "Drop every Cell of `relay_class`, or every Cell with `nil`, synced."
  @spec drop_class(binary() | nil) :: :ok | {:error, term()}
  def drop_class(relay_class), do: each_cell(relay_class, &drop/1)

  @doc "Move every Cell of `from` to class `to` (a journal to `to`'s journal), synced."
  @spec rename_class(binary(), binary()) :: :ok | {:error, term()}
  def rename_class(from, to) do
    each_cell(from, fn {_class, tasklet, key} = cell_id ->
      if key == Paths.journal_cell_key(),
        do: rename(cell_id, Paths.journal_id(to)),
        else: rename(cell_id, {to, tasklet, key})
    end)
  end

  defp each_cell(relay_class, write) do
    cells = cells(relay_class)

    case Enum.find(Enum.map(cells, write), &match?({:error, _}, &1)) do
      nil -> synced(Enum.uniq(Enum.map(cells, &stripe_of/1)))
      refused -> refused
    end
  end

  defp synced(stripes) do
    Enum.find_value(stripes, :ok, fn stripe ->
      with {:ok, _pos} <- sync_wait(stripe), do: nil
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
    root = Paths.state_root()

    case :persistent_term.get(@open, nil) do
      {^root, log} -> log
      _other -> GenServer.call(__MODULE__, {:open, root}, :infinity)
    end
  end

  @impl true
  def init(nil) do
    {:ok, arm_reclaim(%{timers: Flezha.Process.Timer.new()}), {:continue, :open}}
  end

  @impl true
  def handle_continue(:open, state) do
    _ = open(Paths.state_root())
    {:noreply, state}
  end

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
        _refused = import_files(log, Paths.legacy_wals())
        :persistent_term.put(@open, {root, log})
        log
    end
  end

  @doc """
  Import the per-Cell `.wal` files in `relay_class`'s directory: a copy kept
  aside that went live (`Flezha.State.Adoption`, `Flezha.State.Replica`).
  """
  @spec import_class(binary()) :: :ok
  def import_class(relay_class) do
    _refused = import_files(log(), Paths.legacy_wals(relay_class))
    :ok
  end

  @doc """
  Import the per-Cell `.wal` left beside the log for `cell_id`, if any: `:ok`,
  or the refusal of a record in it that fails its crc with records behind it.
  """
  @spec import_cell(cell_id()) :: :ok | {:error, term()}
  def import_cell(cell_id) do
    path = Paths.wal_path(cell_id)

    case File.exists?(path) and import_files(log(), [{cell_id, path}]) do
      [{_path, refusal}] -> {:error, refusal}
      _imported_or_absent -> :ok
    end
  end

  @doc """
  Keep `relay_class`'s records in per-Cell `.wal` files in its directory, and
  drop them from the log: a copy about to be set aside whole.
  """
  @spec export_class(binary()) :: :ok
  def export_class(relay_class) do
    for {_, _, key} = cell_id <- cells(relay_class) do
      path =
        if key == Paths.journal_cell_key(),
          do: Paths.journal_path(relay_class),
          else: Paths.wal_path(cell_id)

      {:ok, bytes} = read(cell_id)
      :ok = Flezha.State.Ref.install_wal(path, bytes)
    end

    drop_class(relay_class)
  end

  # Each file's records replace its Cell's and are synced before the file
  # goes, so a crash in between imports it again. A file holding a record that
  # fails its crc with records behind it stays, and refuses its Cell's writer:
  # answered as `{path, refusal}`.
  defp import_files(log, files) do
    # A file gone since it was listed was imported by an open meanwhile.
    {imported, refused} =
      files
      |> Enum.map(fn {cell_id, path} -> {cell_id, path, read_legacy(path)} end)
      |> Enum.reject(&match?({_, _, {:error, :enoent}}, &1))
      |> Enum.split_with(&match?({_, _, {:ok, _}}, &1))

    for {cell_id, _path, {:ok, bytes}} <- imported do
      {:ok, _pos} = Native.cell_log_control(log, cell_id, :drop)
      if bytes != "", do: {:ok, _pos} = Native.cell_log_append(log, cell_id, bytes)
    end

    for stripe <-
          Enum.uniq(for {cell_id, _, _} <- imported, do: Native.cell_log_stripe_of(log, cell_id)),
        do: {:ok, _pos} = Native.cell_log_sync_wait(log, stripe)

    Enum.each(imported, fn {_cell_id, path, _bytes} -> File.rm!(path) end)
    for {_cell_id, path, {:error, refusal}} <- refused, do: {path, refusal}
  end

  defp read_legacy(path),
    do: with({:ok, bytes} <- File.read(path), do: legacy_records(bytes, path))

  # The records of a per-Cell `.wal` an older build left, up to a torn tail, or
  # the refusal of a record that fails its crc with records behind it.
  defp legacy_records(bytes, path) do
    with {:ok, size} <-
           Frame.fold_bytes(bytes, {:log, path}, 0, fn {_, _, _, raw}, size ->
             {:cont, size + byte_size(raw)}
           end),
         do: {:ok, binary_part(bytes, 0, size)}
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
