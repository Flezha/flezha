defmodule Flezha.State.Ref do
  @moduledoc """
  A durable reference kind: what one shippable unit of state is on disk, and
  what its landing from elsewhere writes and seeds. A kind is the module named
  after it (`:effects_log` is `Ref.EffectsLog`) plus one row of the table below;
  `use Flezha.State.Ref` supplies the answers of a kind with nothing, and the
  kind overrides what it has.
  """

  @type t ::
          {:cell, {binary(), binary(), binary()}}
          | {:input_log, binary()}
          | {:effects_log, binary()}
          | {:cspec, {binary(), binary()}}
          | {:dlq, {binary(), binary()}}
          | {:control, {binary(), binary()}}

  # `kind => {tag, identity segments}`. The tag starts every storage key the
  # kind owns, so it is durable. The cspec and the control stores carry their
  # writer in the identity (per-node replicas); a Cell's state and parked
  # failures are arbitrated by the claim counter instead.
  @kinds %{
    cell: {"e", 3},
    input_log: {"i", 1},
    effects_log: {"f", 1},
    cspec: {"c", 2},
    dlq: {"d", 2},
    control: {"p", 2}
  }

  # Named, not aliased: the kind modules call the modules that call this one.
  @modules Map.new(@kinds, fn {kind, _} ->
             {kind, Module.concat(__MODULE__, Macro.camelize(Atom.to_string(kind)))}
           end)

  @doc "Local WAL path of a reference read as a seq range, `nil` for a packed one."
  @callback wal_path(t()) :: binary() | nil
  @doc "A seq-addressed reference's records as its WAL frames them, `\"\"` for none."
  @callback records(t()) :: {:ok, binary()} | {:error, term()}
  @doc "Make `bytes`, WAL frames, a seq-addressed reference's records, synced."
  @callback put_records(t(), binary()) :: :ok | {:error, term()}
  @doc "What changes whenever records kept outside `files/1` change, `nil` for none."
  @callback records_mark(t()) :: term()
  @doc "A packed reference's files holding bytes now, as `{root, names}`; `nil` for a WAL kind."
  @callback payload_files(t()) :: {binary(), [binary()]} | nil
  @doc "Every path a node-to-node transfer moves for `ref` (its WAL by default), present or not."
  @callback files(t()) :: [binary()]
  @doc "A basename off the wire resolved to one of `ref`'s paths, `nil` for any other name."
  @callback file_path(t(), binary()) :: binary() | nil
  @doc "Local snapshot files, oldest first."
  @callback snapshots(t()) :: [{non_neg_integer(), binary()}]
  @doc "Where a fetched snapshot at `seq` is written, `nil` for a kind without snapshots."
  @callback snapshot_path(t(), non_neg_integer()) :: binary() | nil
  @doc "The WAL-owner epoch a manifest write is fenced on, read without a writer; `0` unfenced."
  @callback epoch(t()) :: non_neg_integer()
  @doc "The saga compensation markers, which travel on the manifest rather than as blobs."
  @callback markers(t()) :: %{intent: boolean(), done: boolean()}
  @doc "The lineage (`%{id, trail}`), `nil` for none: only a Cell's writer mints one."
  @callback lineage(t()) :: %{id: binary(), trail: list()} | nil
  @doc "Whether `ref` has anything durable on disk right now."
  @callback has_local_state?(t()) :: boolean()
  @doc "`fetch` lands `ref`'s files from elsewhere; `arrival` is `:pulled` or hydration facts."
  @callback land(t(), :pulled | map(), (-> term())) :: term()
  @doc "Seed the in-memory input floor a bind reads from `ref`'s landed files."
  @callback seed_floor(t()) :: term()

  defmacro __using__(_opts) do
    quote do
      @behaviour Flezha.State.Ref

      def wal_path(_ref), do: nil

      def records(ref), do: Flezha.State.Ref.read_wal(wal_path(ref))

      def put_records(ref, bytes),
        do: Flezha.State.CellLog.Files.install_wal(wal_path(ref), bytes)

      def records_mark(_ref), do: nil

      def payload_files(_ref), do: nil
      def files(ref), do: List.wrap(wal_path(ref))
      def file_path(ref, name), do: Enum.find(files(ref), &(Path.basename(&1) == name))
      def snapshots(_ref), do: []
      def snapshot_path(_ref, _seq), do: nil
      def epoch(_ref), do: 0
      def markers(_ref), do: %{intent: false, done: false}
      def lineage(_ref), do: nil
      # A landed copy replaces this node's, so no live instance continues it.
      def land({kind, _} = ref, _arrival, fetch) when kind in [:cell, :input_log, :effects_log] do
        relay_class = Flezha.State.Ref.state_key(ref)
        with :ok <- Flezha.Relay.ClassRegistry.put_seat(relay_class, ""), do: fetch.()
      end

      def land(_ref, _arrival, fetch), do: fetch.()
      def seed_floor(_ref), do: :ok

      def has_local_state?(ref), do: Flezha.State.Ref.holds?(payload_files(ref), wal_path(ref))

      defoverridable Flezha.State.Ref
    end
  end

  @doc "Every kind as `kind => {tag, identity segments}`."
  @spec kinds() :: %{atom() => {binary(), pos_integer()}}
  def kinds(), do: @kinds

  @doc "The module of `ref`'s kind."
  @spec module(t()) :: module()
  def module({kind, _identity}), do: Map.fetch!(@modules, kind)

  @doc "The state key `ref` lives under (its identity's first segment), the unit adopted."
  @spec state_key(t()) :: binary()
  def state_key({_kind, identity}) when is_tuple(identity), do: elem(identity, 0)
  def state_key({_kind, identity}), do: identity

  def wal_path(ref), do: module(ref).wal_path(ref)
  def records(ref), do: module(ref).records(ref)
  def put_records(ref, bytes), do: module(ref).put_records(ref, bytes)
  def payload_files(ref), do: module(ref).payload_files(ref)
  def files(ref), do: module(ref).files(ref)
  def file_path(ref, name), do: module(ref).file_path(ref, name)
  def snapshots(ref), do: module(ref).snapshots(ref)
  def snapshot_path(ref, seq), do: module(ref).snapshot_path(ref, seq)
  def epoch(ref), do: module(ref).epoch(ref)
  def markers(ref), do: module(ref).markers(ref)
  def lineage(ref), do: module(ref).lineage(ref)
  def has_local_state?(ref), do: module(ref).has_local_state?(ref)
  def land(ref, arrival, fetch), do: module(ref).land(ref, arrival, fetch)
  def seed_floor(ref), do: module(ref).seed_floor(ref)

  @doc "A WAL file's bytes, `\"\"` for none; what `records/1` reads for a kind kept in one."
  @spec read_wal(binary() | nil) :: {:ok, binary()} | {:error, term()}
  def read_wal(nil), do: {:error, :not_seq_addressed}

  def read_wal(path) do
    case File.read(path) do
      {:error, :enoent} -> {:ok, ""}
      read -> read
    end
  end

  @doc "Up to `count` bytes of `ref`'s records from `offset`, as `:file.pread/3` answers."
  @spec records_at(t(), non_neg_integer(), pos_integer()) ::
          {:ok, binary()} | :eof | {:error, term()}
  def records_at(ref, offset, count) do
    case records(ref) do
      {:ok, bytes} when offset >= byte_size(bytes) -> :eof
      {:ok, bytes} -> {:ok, binary_part(bytes, offset, min(count, byte_size(bytes) - offset))}
      refused -> refused
    end
  end

  @doc "`{root, names}` keeping only the names under `root` that hold bytes."
  @spec present(binary(), [binary()]) :: {binary(), [binary()]}
  def present(root, names), do: {root, Enum.filter(names, &non_empty?(Path.join(root, &1)))}

  @doc "Whether a kind's packed files, else its WAL, hold bytes."
  @spec holds?({binary(), [binary()]} | nil, binary() | nil) :: boolean()
  def holds?({_root, names}, _wal_path), do: names != []
  def holds?(nil, wal_path), do: non_empty?(wal_path)

  @doc """
  A digest of the identity, size and times of every local file of `ref`, from
  stats alone, and of where records kept outside them stand (`records_mark/1`):
  it changes whenever one of them is written, replaced, added or removed.
  """
  @spec fingerprint(t()) :: binary()
  def fingerprint(ref) do
    paths =
      case payload_files(ref) do
        {root, names} -> Enum.map(names, &Path.join(root, &1))
        nil -> files(ref)
      end

    [module(ref).records_mark(ref) | Enum.map(paths, &file_stat/1)]
    |> :erlang.term_to_binary()
    |> :erlang.md5()
  end

  defp file_stat(path) do
    case File.stat(path, time: :posix) do
      {:ok, %File.Stat{inode: inode, size: size, mtime: mtime, ctime: ctime}} ->
        {path, inode, size, mtime, ctime}

      {:error, reason} ->
        {path, reason}
    end
  end

  defp non_empty?(nil), do: false
  defp non_empty?(path), do: match?({:ok, %{size: size}} when size > 0, File.stat(path))
end
