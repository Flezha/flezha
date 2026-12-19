defmodule Flezha.State.Replica do
  @moduledoc """
  A persistent relay's live copy on one other controller, with
  `FLEZHA_STATE_REPLICAS=1`.

  The replica is the second node the placement ring gives for the relay, so it
  is the node ProcessHub moves the relay to when its controller leaves. The
  owner streams the bytes its writers synced (`Flezha.State.Replica.Sender`), the replica
  writes them at their offsets (`Flezha.State.Replica.Receiver`), and a takeover promotes the
  copy with one rename (`Flezha.State.Adoption`). The copy of class `C` is kept
  under the class name `C.replica` (`Paths.aside_class/2`), beside the class
  directory and skipped by every scan of owned state, so the readers of owned
  state read it unchanged and nothing ships or sweeps it as this node's own.

  Writers publish here, after each successful sync, how far their file is
  synced and the handle it was synced through: one ETS write per sync. A new
  handle is a rewritten file (a prefix cut, a rewind, a reopen), which the
  replica pulls whole.
  """

  alias Flezha.Config
  alias Flezha.Config.Durations
  alias Flezha.Identificator
  alias Flezha.Process.Hub
  alias Flezha.State.{CellLog, Paths, RecordFrame, Ref}

  @table __MODULE__

  @doc "Whether this controller replicates (`FLEZHA_STATE_REPLICAS=1`)."
  @spec enabled?() :: boolean()
  def enabled?(), do: Config.get(:state_replicas) == 1

  @doc "Delete every replica copy this node keeps."
  @spec drop_all() :: :ok
  def drop_all(),
    do: Enum.each(Paths.aside_classes(:replica), fn {class, _namespace} -> drop(class) end)

  @doc "Create the publication table, owned by the caller (the application, at boot)."
  @spec ensure_table() :: :ok
  def ensure_table() do
    if :ets.whereis(@table) == :undefined,
      do: :ets.new(@table, [:named_table, :public, :set, write_concurrency: true])

    :ok
  rescue
    ArgumentError -> :ok
  end

  # ---------- publication ----------

  @doc "`ref`'s file is synced through `length` bytes, written through `handle`."
  @spec publish(Ref.t(), non_neg_integer(), term()) :: :ok
  def publish(ref, length, handle) do
    :ets.insert(@table, {ref, length, handle})
    :ok
  end

  @doc "`ref`'s writer closed."
  @spec unpublish(Ref.t()) :: :ok
  def unpublish(ref) do
    :ets.delete(@table, ref)
    :ok
  end

  @doc "What `publish/3` last recorded for `ref`, `nil` for nothing."
  @spec synced(Ref.t()) :: {non_neg_integer(), term()} | nil
  def synced(ref) do
    case :ets.lookup(@table, ref) do
      [{_ref, length, handle}] -> {length, handle}
      [] -> nil
    end
  end

  @doc "Record since when `node` has left a delta unconfirmed, `nil` when none."
  @spec put_lag(node(), integer() | nil) :: :ok
  def put_lag(node, nil) do
    :ets.delete(@table, {:lag_since, node})
    :ok
  end

  def put_lag(node, since) do
    :ets.insert(@table, {{:lag_since, node}, since})
    :ok
  end

  @doc "Per replica node, how old the oldest delta it has not confirmed is, in ms."
  @spec lag() :: %{node() => non_neg_integer()}
  def lag() do
    now = System.monotonic_time(:millisecond)

    Map.new(:ets.match(@table, {{:lag_since, :"$1"}, :"$2"}), fn [node, at] ->
      {node, now - at}
    end)
  end

  @doc "The replica nodes whose lag is past `FLEZHA_REPLICA_LAG_ALARM_MS`."
  @spec lagging() :: [node()]
  def lagging() do
    if :ets.whereis(@table) == :undefined do
      []
    else
      alarm = Durations.get(:replica_lag_alarm_ms)
      for {node, ms} <- lag(), ms > alarm, do: node
    end
  end

  # ---------- placement ----------

  @doc """
  The ring's first two nodes for `relay_class` among the controllers serving
  its factory in `namespace`: its owner, then its replica. One node, or none,
  when one controller, or none, serves it.
  """
  @spec placement(binary(), binary()) :: [node()]
  def placement(relay_class, namespace),
    do: Hub.placement(Identificator.hub(namespace), relay_class, 2)

  @doc "Where `relay_class`, run here, is replicated: the first other node of its placement."
  @spec replica_of(binary(), binary()) :: node() | nil
  def replica_of(relay_class, namespace),
    do: relay_class |> placement(namespace) |> List.delete(node()) |> List.first()

  # ---------- the copy on disk ----------

  @doc "`ref` under `class`, the same tasklet and key; a journal becomes `class`'s journal."
  @spec rename(Ref.t(), binary()) :: Ref.t()
  def rename({:cell, {_class, tasklet, key}}, class) do
    if key == Paths.journal_cell_key(),
      do: {:cell, Paths.journal_id(class)},
      else: {:cell, {class, tasklet, key}}
  end

  def rename({kind, _class}, class), do: {kind, class}

  @doc "The file of `ref` its writer appends to: a Cell's WAL, or the log itself."
  @spec log_path(Ref.t()) :: binary()
  def log_path(ref), do: ref |> Ref.files() |> hd()

  @doc "`count` bytes of what `ref`'s writer appends to, from `offset`: a Cell's records or the log."
  @spec read_at(Ref.t(), non_neg_integer(), pos_integer()) :: {:ok, binary()} | term()
  def read_at({:cell, _} = ref, offset, count) do
    with {:ok, bytes} when byte_size(bytes) > offset <- Ref.records(ref),
         do: {:ok, binary_part(bytes, offset, min(count, byte_size(bytes) - offset))}
  end

  def read_at(ref, offset, count), do: RecordFrame.read_at(log_path(ref), offset, count)

  @doc "How many bytes `read_at/3` reads from."
  @spec size(Ref.t()) :: non_neg_integer()
  def size({:cell, {class, _, _} = cell_id} = ref),
    do: if(Paths.aside?(class), do: RecordFrame.file_size(log_path(ref)), else: CellLog.bytes(cell_id))

  def size(ref), do: RecordFrame.file_size(log_path(ref))

  @doc "`ref` as its `which` copy (`Paths.aside_class/2`) holds it."
  @spec as(Ref.t(), :replica | :replica_pull) :: Ref.t()
  def as(ref, which), do: rename(ref, Paths.aside_class(Ref.state_key(ref), which))

  @doc "Move this node's replica of `relay_class` into its class directory, which is absent."
  @spec promote(binary()) :: :ok | {:error, term()}
  def promote(relay_class) do
    replica = Paths.aside_class(relay_class, :replica)

    with :ok <- File.rename(Paths.class_dir(replica), Paths.class_dir(relay_class)) do
      :ok = CellLog.import_class(relay_class)
      drop(relay_class)
    end
  end

  @doc "Delete this node's replica of `relay_class`, and its namespace claim."
  @spec drop(binary()) :: :ok
  def drop(relay_class) do
    Enum.each(
      [:replica, :replica_pull],
      &Paths.delete_class_dir(Paths.aside_class(relay_class, &1))
    )
  end
end
