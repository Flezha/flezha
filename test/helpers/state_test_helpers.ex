defmodule Flezha.State.TestHelpers do
  @moduledoc """
  Fixtures shared across the persistence-module test suite, plus
  `override_env/2` — the one app-env override every test overriding a
  `:flezha` key goes through.

  Lives under `test/helpers/`, which `elixirc_paths` compiles in `:dev` and
  `:test` but not `:prod`: `reset_all_cells/0` wipes the state root, and
  that must not be reachable from a release.
  """

  import FlezhaTest.Helper.MessageTestHelper, only: [collect: 1]

  alias Flezha.State.Frame
  alias Flezha.State.{CellLog, FsyncBatcher, Outbox, Paths, Supervisor, WalWriter}
  alias FlezhaTest.Helper.NodeTestHelper
  alias FlezhaTest.Helper.WireEncoders

  # The outputs of a received dispatch batch not yet asserted on.
  @dispatched {__MODULE__, :dispatched}

  @doc """
  Start the state subsystem's process tree under the test supervisor — the
  writer registry, `Flezha.State.Supervisor`, the `FsyncBatcher` and any
  `extra` children — tolerating those the application already runs, after
  creating the tables the application would own. Call from a `setup` block.
  """
  @spec start_state_tree([Elixir.Supervisor.child_spec() | module()]) :: :ok
  def start_state_tree(extra \\ []) do
    :ok = Supervisor.ensure_tables()

    children = [
      {Elixir.Registry, keys: :unique, name: Supervisor.registry_name()},
      Supervisor,
      FsyncBatcher | extra
    ]

    for child <- children do
      case ExUnit.Callbacks.start_supervised(child) do
        {:ok, _} -> :ok
        {:error, {:already_started, _}} -> :ok
      end
    end

    :ok
  end

  @doc """
  Close `class`'s input log if one is running, so its queued truncation is done
  before the state root under it goes away.
  """
  def close_input_log(class) do
    case Supervisor.lookup({class, :input_log}) do
      {:ok, pid} -> NodeTestHelper.ensure_stopped(pid)
      _ -> :ok
    end
  end

  @doc """
  Allocates a per-test temporary directory under `System.tmp_dir!/0`, registers
  it as the controller's `:state_root`, and registers the `on_exit` that drops
  both again — the call that creates the root is the one that removes it, so a
  caller writes a cleanup of its own only when it has extra work to do.

  The directory is one this call created (`NodeTestHelper.claim_tmp_dir/1`):
  sharing a re-minted one would hand a test a WAL a previous run wrote, and
  `WalWriter.append/4` answers `:duplicate` for a seq it has already persisted.

  The root the claim replaces is put back, not deleted. `config/runtime.exs`
  sets `:state_root` for every test run; deleting the key drops the rest of the
  run onto the declared default, which is the checkout's `storage/app/state`, and
  a live relay's WAL then lands in the working tree.
  """
  @spec tmp_app_data_dir() :: binary()
  def tmp_app_data_dir() do
    base = NodeTestHelper.claim_tmp_dir("flezha_state_test")
    restore = override_env(:state_root, base)

    # The claim is also driven from a bare BEAM with no ExUnit running, where
    # there is no test process to register against and the root is the
    # caller's to remove.
    if Process.whereis(ExUnit.Server) do
      ExUnit.Callbacks.on_exit(fn ->
        restore.()
        File.rm_rf!(base)
      end)
    end

    base
  end

  @doc """
  The next durable output the chain was handed.

  The dispatcher hands a whole pass to the chain in ONE `{:io_out_batch,
  outputs}` cast, so a test standing in for the Overwatch buffers the outputs
  of that batch it has not asserted on yet. What one fsync window happened to
  gather into a batch is timing, never contract — a test about anything but the
  batching itself asserts on the outputs, in order. The output is due, so the
  default wait is long enough for a loaded machine.
  """
  def next_output(timeout \\ 2_000) do
    case Process.get(@dispatched, []) do
      [output | rest] ->
        Process.put(@dispatched, rest)
        output

      [] ->
        receive do
          {:"$gen_cast", {:io_out_batch, outputs}} ->
            Process.put(@dispatched, outputs)
            next_output(timeout)
        after
          timeout -> ExUnit.Assertions.flunk("no output reached the chain in #{timeout}ms")
        end
    end
  end

  @doc """
  The whole batch one dispatch pass handed over — what a test about the batching
  itself asserts on, rather than `next_output/1`'s stream.
  """
  def assert_batch(timeout) do
    receive do
      {:"$gen_cast", {:io_out_batch, outputs}} -> outputs
    after
      timeout -> ExUnit.Assertions.flunk("no dispatch batch reached the chain in #{timeout}ms")
    end
  end

  @doc """
  Stand in for the Overwatch's `:io_out_batch` handler: run the batch's chains
  exactly as the dispatcher does, so its entries settle in ONE report.
  """
  def run_batch(outputs, chain \\ fn _payload, _metadata -> :ok end),
    do:
      Outbox.run(outputs, :ok, fn payload, metadata, :ok ->
        chain.(payload, metadata)
        :ok
      end)

  @doc "The metadata a stamped output carries — what a sink confirms against."
  def metadata_of({_payload, metadata, _ack}), do: metadata

  @doc """
  Run `fun` with the shared 5 ms fsync batcher frozen, so a run of appends lands
  in ONE durable window and the dispatch pass under test is exactly one batch.
  """
  def in_one_window(fun) do
    :ok = :sys.suspend(FsyncBatcher)

    try do
      fun.()
    after
      :ok = :sys.resume(FsyncBatcher)
    end
  end

  @doc """
  No output reached the chain: nothing buffered and no batch in the mailbox.

  Every dispatch is sent from inside `writer`, so a call into it first is the
  barrier: whatever it was going to send for what it has already handled is
  here by the time the call returns.
  """
  def refute_dispatched(writer) do
    _ = WalWriter.last_persisted_seq(writer)

    case Process.get(@dispatched, []) do
      [] ->
        receive do
          {:"$gen_cast", {:io_out_batch, outputs}} ->
            ExUnit.Assertions.flunk("unexpected dispatch: #{inspect(outputs)}")
        after
          0 -> :ok
        end

      buffered ->
        ExUnit.Assertions.flunk("output queued from an earlier batch: #{inspect(buffered)}")
    end
  end

  @doc """
  Override one `:flezha` application env key, returning a zero-arity restore
  closure for the caller's `on_exit` (mirrors `tmp_app_data_dir/0`'s
  caller-owned cleanup convention).
  """
  @spec override_env(atom(), term()) :: (-> :ok)
  def override_env(key, value) do
    previous = Application.fetch_env(:flezha, key)
    Application.put_env(:flezha, key, value)

    fn ->
      case previous do
        {:ok, old} -> Application.put_env(:flezha, key, old)
        :error -> Application.delete_env(:flezha, key)
      end
    end
  end

  @doc """
  Reset all per-Cell state: terminate every live `WalWriter` and wipe
  the on-disk `state_root`. Integration tests reuse relay ids across cases;
  now that restore actually rehydrates a relay from its WAL on (re)bind,
  leftover state from a prior test would leak into the next one. Call from a
  `setup` block so each test starts from empty cells.

  The root comes from `Paths.state_root/0` — the one resolver the writers, the
  bind-time restore and the relay teardown all use. Deriving it here from
  the application env alone would empty a different directory the moment a
  teardown deleted `:state_root`, because the resolver's fall-back is the
  checkout-relative default. (`FLEZHA_STATE_DIR` does not separate the two
  reads: nothing consults it after boot.)

  **This empties the live run root**, and for three callers that is the point:
  `flezha_test.exs`, `flezha_handover_test.exs` and `overwatch_test.exs` reset
  in a `setup` while driving the boot-time controller and fleet, and declare no
  root of their own. `Environment.per_run/2` derives that root from the OS
  process, so it is one run's disposable tree and no other suite shares it.
  What goes with it: `.instance.lock`, whose holder keeps its record lock on
  the now-unlinked inode while a claimant in another OS process would create a
  fresh file at the path and not be refused; `.layout`, read at boot only; and
  `<state_root>/process_hub`, which is where `per_run/2` nests
  `:process_hub_registry_root` in `:test`. None of that separates two suites —
  the per-run derivation does — and this helper never runs in `:prod`.

  Giving those three a root of their own is NOT the fix: `tmp_app_data_dir/0`
  repoints `:state_root` and nothing else, so the hub registry would stay on
  the boot-time root while the reset emptied a different one. That is a fleet
  lifecycle change, not a fixture declaration.
  """
  @spec reset_all_cells() :: :ok
  def reset_all_cells() do
    sup = Flezha.State.Supervisor

    for {_, pid, _, _} <- DynamicSupervisor.which_children(sup), is_pid(pid) do
      DynamicSupervisor.terminate_child(sup, pid)
    end

    # The open log keeps its directory; its records go by a drop.
    :ok = CellLog.drop_class(nil)
    state_root = Paths.state_root()
    for name <- File.ls!(state_root), name != "_log", do: File.rm_rf(Path.join(state_root, name))
    :ok
  end

  @doc """
  Move a live writer's clocks `ms` into the past — its advance window, its
  last-seen Change and its oldest un-snapshotted record — so a check judging
  age sees the window lapsed without the test waiting it out.
  """
  def age_writer(writer, ms) do
    :sys.replace_state(writer, fn state ->
      [:last_advance_at, :last_change_seen_at, :oldest_unsnapshotted_at]
      |> Enum.reduce(state, fn key, acc -> age_field(acc, key, ms) end)
    end)

    :ok
  end

  defp age_field(state, key, ms) do
    case Map.get(state, key) do
      at when is_integer(at) -> Map.put(state, key, at - ms)
      _ -> state
    end
  end

  @doc """
  Build a 16-byte WAL header. The controller treats the header as opaque
  bytes; tests only need a stable shape to round-trip records through
  `Frame.encode_record/3` and back.
  """
  @spec stub_header() :: binary()
  def stub_header() do
    <<1::8, 0::8, 0::16, 0::32, 0::64>>
  end

  @doc """
  Build a fully-framed record from `seq` and `change_bytes` using a
  stub header. Returns the bytes that would land on disk.
  """
  @spec build_wal_record(non_neg_integer(), binary()) :: binary()
  def build_wal_record(seq, change_bytes) do
    Frame.encode_record(seq, stub_header(), change_bytes)
  end

  @doc """
  A compaction's two steps: `Flezha.State.Snapshot.write_snapshot/4`, then the
  Cell's live writer, if any, cut up to `seq`.
  """
  @spec compact(Paths.cell_id(), non_neg_integer(), binary(), binary()) ::
          {:ok, binary()} | {:error, term()}
  def compact(cell_id, seq, header, bytes) do
    with {:ok, path} <- Flezha.State.Snapshot.write_snapshot(cell_id, seq, header, bytes) do
      with {:ok, pid} <- Flezha.State.WriterRegistry.lookup(cell_id),
           do: :ok = WalWriter.truncate_up_to(pid, seq)

      {:ok, path}
    end
  end

  @doc """
  The byte offset every record in the record log at `path` starts at, read out
  of the file's own framing rather than rebuilt from what a test appended.
  """
  @spec record_offsets(Path.t()) :: [non_neg_integer()]
  def record_offsets(path) do
    data = File.read!(path)

    Stream.unfold(0, fn
      offset when offset + 12 > byte_size(data) ->
        nil

      offset ->
        {:ok, _seq, _header, _body, _raw, consumed} =
          Frame.decode_bytes(binary_part(data, offset, byte_size(data) - offset))

        {offset, offset + consumed}
    end)
    |> Enum.to_list()
  end

  @doc """
  The seqs of the record log at `path` in file order, walked as the controller
  walks it, or the walk's refusal.
  """
  @spec record_seqs(Path.t()) :: {:ok, [non_neg_integer()]} | {:error, Frame.refusal()}
  def record_seqs(path) do
    {:ok, device} = :file.open(path, [:raw, :read, :binary])

    try do
      with {:ok, seqs} <-
             Flezha.State.RecordFrame.fold_records(device, path, [], fn {seq, _h, _b}, acc ->
               {:cont, [seq | acc]}
             end),
           do: {:ok, Enum.reverse(seqs)}
    after
      :file.close(device)
    end
  end

  @doc """
  Flip one bit in the body of the record starting at `offset` in the record log
  at `path`.

  The canonical corruption: the framing is left intact, so the record's crc32
  fails while its length still locates the record after it — which is what
  separates a corrupt record from the torn tail a crash mid-append leaves.
  """
  @spec corrupt_record_body(Path.t(), non_neg_integer()) :: :ok
  def corrupt_record_body(path, offset) do
    at = offset + 12 + Frame.header_size()
    <<prefix::binary-size(^at), byte, rest::binary>> = File.read!(path)
    File.write!(path, <<prefix::binary, Bitwise.bxor(byte, 1), rest::binary>>)
  end

  @doc """
  Make one Cell's records a single record stamped by `sdk_lang`.

  The fixture behind every "what language wrote this state" assertion: the
  placement guard resolves a factory's established language from byte 0 of a
  record header, so a test needs a real persisted record rather than a stub.
  """
  @spec write_wal_of_lang(Paths.cell_id(), byte()) :: :ok
  def write_wal_of_lang(cell_id, sdk_lang) do
    body = "state-bytes"
    header = WireEncoders.encode_header(sdk_lang, 0, 1, Frame.format_id(:postcard), body)
    put_records(cell_id, build_wal_record(0, header, body))
  end

  @doc """
  Build a record with a caller-supplied header.
  """
  @spec build_wal_record(non_neg_integer(), binary(), binary()) :: binary()
  def build_wal_record(seq, header, change_bytes) do
    Frame.encode_record(seq, header, change_bytes)
  end

  @doc """
  Make `seqs` a Cell's records, creating its directory. `tag` distinguishes
  two writers' records for the same seq range, which is what a cross-writer
  collision case needs.
  """
  def write_wal(cell_id, seqs, tag \\ "change"), do: put_records(cell_id, wal_records(seqs, tag))

  @doc "Append `seqs` to a Cell's records, synced."
  def append_wal(cell_id, seqs, tag \\ "change"),
    do: append_records(cell_id, wal_records(seqs, tag))

  @doc """
  Leave `frames` in the per-Cell `.wal` an older build kept, for the writer's
  boot to import; answers its path.
  """
  def write_legacy_wal(cell_id, frames) do
    path = Paths.wal_path(cell_id)
    File.mkdir_p!(Path.dirname(path))
    File.write!(path, frames)
    path
  end

  @doc """
  Flip the last body byte of `frame`, one of `cell_id`'s synced records, in the
  log's segment: its newest copy, which a replaced Cell's live one is.
  """
  def corrupt_logged(cell_id, frame) do
    dir = Path.join([Paths.state_root(), "_log", Integer.to_string(CellLog.stripe_of(cell_id))])

    {path, at} =
      dir
      |> Path.join("*.seg")
      |> Path.wildcard()
      |> Enum.sort(:desc)
      |> Enum.find_value(fn path ->
        case :binary.matches(File.read!(path), frame) do
          [] -> nil
          found -> with({at, size} <- List.last(found), do: {path, at + size - 1})
        end
      end)

    {:ok, file} = :file.open(path, [:raw, :read, :write, :binary])
    {:ok, <<byte>>} = :file.pread(file, at, 1)
    :ok = :file.pwrite(file, at, <<Bitwise.bxor(byte, 0xFF)>>)
    :ok = :file.close(file)
  end

  @doc "Append framed records to a Cell's records, synced."
  def append_records(cell_id, frames) do
    {:ok, _pos} = CellLog.append(cell_id, frames)
    {:ok, _pos} = CellLog.sync_wait(CellLog.stripe_of(cell_id))
    :ok
  end

  @doc "Make `frames` a Cell's records, synced, as a landing does (`Ref.put_records/2`)."
  def put_records(cell_id, frames) do
    File.mkdir_p!(Paths.state_dir(cell_id))
    :ok = Flezha.State.Ref.put_records({:cell, cell_id}, frames)
  end

  @doc "The seqs of a Cell's records, oldest first."
  def cell_seqs(cell_id) do
    {:ok, seqs} = CellLog.fold(cell_id, [], fn {seq, _h, _b}, acc -> {:cont, [seq | acc]} end)
    Enum.reverse(seqs)
  end

  @doc "A Cell's records, as its WAL would hold them (`Ref.records/1`)."
  def records!(cell_id) do
    {:ok, bytes} = Flezha.State.Ref.records({:cell, cell_id})
    bytes
  end

  @doc "The framed bytes of `seqs`, as they land on disk."
  def wal_records(seqs, tag \\ "change") do
    Enum.map_join(seqs, fn seq -> build_wal_record(seq, "#{tag}-#{seq}") end)
  end

  @doc "Lose a class's state as a lost disk would: its records and its directory."
  def lose_class(relay_class) do
    :ok = CellLog.drop_class(relay_class)
    File.rm_rf!(Paths.class_dir(relay_class))
  end

  @doc "Remove every record and durable file one Cell owns."
  def wipe_cell(cell_id) do
    :ok = CellLog.replace(cell_id, "")
    Enum.each(Paths.cell_files(cell_id), &File.rm/1)
  end

  @doc """
  A short decimal string no other caller in this BEAM has been handed, for the
  cell- and class-name prefixes a per-test fixture needs.

  The stream is node-global and per-scheduler striped, and it restarts low in
  every BEAM, so a name built from it is unique within a run and not across
  runs — a fixture that has to survive a restart claims its name instead
  (`NodeTestHelper.claim_tmp_dir/1`).
  """
  @spec uniq() :: binary()
  def uniq(), do: Integer.to_string(System.unique_integer([:positive]))

  @doc """
  Point an input log's process at `device`:
  `/dev/full`, a disk that is always full (every write answers
  `{:error, :enospc}` and a datasync fails), or `/dev/null`, one that takes
  every write and fails every datasync. Opened inside it, since a raw handle
  belongs to its opener.
  """
  @spec fill_disk(pid(), Path.t()) :: term()
  def fill_disk(pid, device \\ "/dev/full") do
    :sys.replace_state(pid, fn state ->
      {:ok, full} = :file.open(device, [:raw, :write, :binary])
      %{state | file_handle: full}
    end)
  end

  @doc """
  Make the shared log refuse `writer`'s next `op` as a full disk does: `:append`
  answers `{:error, :enospc}`, `:sync` sends the writer `{:error, :einval}`.
  Other writers are untouched. Needs Mimic's global mode.
  """
  @spec refuse_log(pid(), :append | :sync) :: module()
  def refuse_log(writer, op \\ :append) do
    armed = :atomics.new(1, [])
    :ok = :atomics.put(armed, 1, 1)
    # Both calls run in the writer itself.
    fire? = fn -> self() == writer and :atomics.exchange(armed, 1, 0) == 1 end

    case op do
      :append ->
        Mimic.stub(CellLog, :append, fn cell_id, frames ->
          if fire?.(),
            do: {:error, :enospc},
            else: Mimic.call_original(CellLog, :append, [cell_id, frames])
        end)

      :sync ->
        Mimic.stub(CellLog, :sync, fn stripe, pid, tag ->
          if fire?.() do
            send(pid, {tag, {:error, :einval}})
            :ok
          else
            Mimic.call_original(CellLog, :sync, [stripe, pid, tag])
          end
        end)
    end
  end

  @doc """
  Construct a deterministic `cell_id` tuple usable as a fixture.
  """
  @spec sample_cell_id(binary()) :: Paths.cell_id()
  def sample_cell_id(suffix \\ "p1") do
    {"TestRelay", "TestTasklet", suffix}
  end

  @doc """
  Close a writer and wait until its registry entry is gone.

  `WalWriter.close/1` is a `GenServer.stop/2`, so it returns once the process
  has exited — but `Elixir.Registry` drops the entry only when it processes the
  monitor's `:DOWN`, which happens after. A re-open in that window gets the
  dead pid back from `Flezha.State.Supervisor.lookup/1` and the next call exits
  `:noproc`.
  """
  @spec close_and_await(pid(), Paths.cell_id(), timeout()) :: :ok
  def close_and_await(server, cell_id, timeout_ms \\ 2_000) do
    WalWriter.close(server)

    deregistered? =
      NodeTestHelper.wait_until(
        fn -> Supervisor.lookup(cell_id) == :error end,
        timeout_ms,
        5
      )

    if deregistered?,
      do: :ok,
      else: raise("writer for #{inspect(cell_id)} still registered after close")
  end

  @doc """
  Run `fun` in a fresh process and answer `{result, calls}`: every call it made
  into `:file`, or into the `:prim_file` operations the state layer makes in
  the caller, in order, as `{function, args}`. What a walk asks of the file
  system, including the `get_cwd` a relative path's expansion costs. The trace
  patterns are node-global while `fun` runs, so another process traced for
  calls at the same time sees those calls too.
  """
  # Not all of `:prim_file`: its exports call each other, and `:file` reaches
  # its raw-file ones for every raw handle.
  @traced [{:file, :_, :_}] ++
            for(f <- [:list_dir, :read_file, :make_dir, :rename], do: {:prim_file, f, :_})

  @spec file_calls((-> result)) :: {result, [{atom(), list()}]} when result: term()
  def file_calls(fun) do
    parent = self()

    {pid, ref} =
      spawn_monitor(fn ->
        receive do
          :go -> send(parent, {:done, self(), fun.()})
        end
      end)

    for mfa <- @traced, do: :erlang.trace_pattern(mfa, true, [:global])
    1 = :erlang.trace(pid, true, [:call, {:tracer, parent}])
    send(pid, :go)

    result =
      try do
        receive do
          {:done, ^pid, result} -> result
          {:DOWN, ^ref, :process, ^pid, reason} -> exit(reason)
        end
      after
        for mfa <- @traced, do: :erlang.trace_pattern(mfa, false, [:global])
      end

    trace_ref = :erlang.trace_delivered(pid)

    receive do
      {:trace_delivered, ^pid, ^trace_ref} -> :ok
    end

    {result, traced_file_calls(pid)}
  end

  defp traced_file_calls(pid) do
    collect do
      {:trace, ^pid, :call, {module, function, args}} when module in [:file, :prim_file] ->
        {function, args}
    end
  end
end
