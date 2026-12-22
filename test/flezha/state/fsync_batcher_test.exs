defmodule Flezha.State.FsyncBatcherTest do
  # async: false: writes Application env; a shared on-disk root; the primary Logger.
  use FlezhaTest.Case, fixtures: [:tmp_app_data], async: false
  use Mimic

  import ExUnit.CaptureLog
  import FlezhaTest.Helper.MimicGlobal
  import FlezhaTest.Helper.NodeTestHelper, only: [wait_until: 2]

  alias Flezha.Process.Timer
  alias Flezha.State.{CellLog, FsyncBatcher, InputLog, Paths, Supervisor, TestHelpers}
  alias Flezha.State.{WalWriter, WriterRegistry}
  alias FlezhaTest.Helper.Telemetry

  setup do
    case start_supervised({Elixir.Registry, keys: :unique, name: Supervisor.registry_name()}) do
      {:ok, _} -> :ok
      {:error, {:already_started, _}} -> :ok
    end

    case start_supervised(Supervisor) do
      {:ok, _} -> :ok
      {:error, {:already_started, _}} -> :ok
    end

    :ok
  end

  describe "init validation" do
    test "rejects an out-of-range floor" do
      Process.flag(:trap_exit, true)

      # capture_log suppresses the proc_lib crash report emitted when init/1
      # returns {:stop, ...} — these tests assert that exact path.
      capture_log(fn ->
        assert {:error, {:interval_out_of_range, -1, [0, 1000]}} =
                 start_unnamed_init(interval_ms: -1)

        assert {:error, {:interval_out_of_range, 1001, [0, 1000]}} =
                 start_unnamed_init(interval_ms: 1001)
      end)
    end

    test "rejects non-integer interval" do
      Process.flag(:trap_exit, true)

      capture_log(fn ->
        assert {:error, {:invalid_interval, "5"}} = start_unnamed_init(interval_ms: "5")
      end)
    end
  end

  describe "mark_dirty + flush under a floor" do
    # Isolated batchers with a 1 s floor: the round at their start uses it up,
    # so a mark stays dirty until the explicit flush.

    test "10 marks of the same writer fan out to 1 fsync per round" do
      pid = TestHelpers.sample_cell_id("batcher_one")
      {:ok, _} = Supervisor.find_or_start(pid)

      # The application's singleton would ask at each mark and split the batch;
      # it also stays idle here, so the handler only sees this instance's round.
      {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: 1000)
      # A fresh batcher starts with every writer registered on the NODE dirty.
      # The drain clears the ones that sync; a neighbouring module's writer whose
      # state root is already gone cannot sync and stays dirty by design, so what
      # the drain leaves is counted rather than assumed to be nothing.
      :ok = FsyncBatcher.flush_now(batcher)
      residue = MapSet.size(FsyncBatcher.dirty_set(batcher))

      {:ok, fakelog} = Agent.start_link(fn -> 0 end)

      :telemetry.attach(
        "fsync-tick-counter",
        [:flezha, :state, :fsync, :tick],
        fn _, %{count: n}, _, _ -> Agent.update(fakelog, &(&1 + n)) end,
        nil
      )

      on_exit(fn -> :telemetry.detach("fsync-tick-counter") end)

      for _ <- 1..10, do: FsyncBatcher.mark_dirty(pid, batcher)
      :ok = FsyncBatcher.flush_now(batcher)

      :telemetry.detach("fsync-tick-counter")
      assert Agent.get(fakelog, & &1) == 1 + residue
    end

    test "a round coalesces the dirty set" do
      a = TestHelpers.sample_cell_id("a")
      b = TestHelpers.sample_cell_id("b")
      {:ok, _} = Supervisor.find_or_start(a)
      {:ok, _} = Supervisor.find_or_start(b)

      # Its own batcher, as the test above: the application's singleton seeds
      # itself from every writer registered in the NODE and is flushed by
      # whatever else is running, so `==` against it asserts a neighbouring
      # module's live writers as well as these two.
      {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: 1000)
      :ok = FsyncBatcher.flush_now(batcher)
      residue = FsyncBatcher.dirty_set(batcher)

      FsyncBatcher.mark_dirty(a, batcher)
      FsyncBatcher.mark_dirty(b, batcher)
      FsyncBatcher.mark_dirty(a, batcher)

      assert MapSet.new([a, b]) ==
               MapSet.difference(FsyncBatcher.dirty_set(batcher), residue)

      :ok = FsyncBatcher.flush_now(batcher)
      assert FsyncBatcher.dirty_set(batcher) == residue
    end

    test "actual fsync runs against live writer" do
      pid = TestHelpers.sample_cell_id("real")
      {:ok, _} = Supervisor.find_or_start(pid)
      {:ok, srv} = Supervisor.lookup(pid)
      :ok = WalWriter.append(srv, 0, TestHelpers.stub_header(), "x")

      FsyncBatcher.mark_dirty(pid)
      :ok = FsyncBatcher.flush_now()

      # No exception means the fsync path executed cleanly.
      assert WalWriter.last_persisted_seq(srv) == 0
    end

    test "a writer that refused its own file is not re-marked dirty" do
      pid = TestHelpers.sample_cell_id("refuser")
      header = TestHelpers.stub_header()
      records = for n <- 0..5, do: TestHelpers.build_wal_record(n, header, "x#{n}")
      path = TestHelpers.write_legacy_wal(pid, records)
      [_first, second | _] = TestHelpers.record_offsets(path)
      TestHelpers.corrupt_record_body(path, second)

      # A writer that refused its own file stays alive answering every write
      # with that refusal for the rest of its life, `:fsync` included.
      capture_log(fn ->
        {:ok, srv} = Supervisor.find_or_start(pid)
        assert {:error, {:crc_mismatch, 0, ^second}} = WalWriter.truncate_up_to(srv, 3)
      end)

      {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: 1000)
      FsyncBatcher.mark_dirty(pid, batcher)
      :ok = FsyncBatcher.flush_now(batcher)

      refute MapSet.member?(FsyncBatcher.dirty_set(batcher), pid),
             "a sync that can never happen was kept for the next drain"
    end

    test "a writer that refuses its fsync stays dirty for the next round" do
      pid = TestHelpers.sample_cell_id("refused")
      {:ok, _} = Supervisor.find_or_start(pid)
      {:ok, srv} = Supervisor.lookup(pid)
      :ok = WalWriter.append(srv, 0, TestHelpers.stub_header(), "x")

      # Its own batcher, as the two tests above: the application's singleton
      # seeds itself from every writer on the node.
      {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: 1000)
      :ok = FsyncBatcher.flush_now(batcher)
      FsyncBatcher.mark_dirty(pid, batcher)

      # The Registry clears an entry from the exit it is linked by, and a
      # suspended partition handles none, so the drain provably still finds this
      # writer after it is gone. `WalWriter.fsync/1` then answers its declared
      # refusal: a value, and no exit for anyone to catch.
      partition =
        Process.whereis(Module.concat(Supervisor.registry_name(), "PIDPartition0"))

      :sys.suspend(partition)
      on_exit(fn -> :sys.resume(partition) end)

      ref = Process.monitor(srv)
      :ok = WalWriter.close(srv)
      assert_receive {:DOWN, ^ref, :process, ^srv, _}, 1_000

      :ok = FsyncBatcher.flush_now(batcher)

      assert MapSet.member?(FsyncBatcher.dirty_set(batcher), pid),
             "a sync that never happened was dropped from the dirty set"
    end

    # fails when: a drain waits out each stuck writer in turn, so a few of them
    # outlast the caller's `fsync_batcher_call_ms` and `flush_now` exits.
    test "stuck writers cost a drain one writer's call limit, not one each" do
      set_mimic_global_until_exit()
      cells = for i <- 1..16, do: TestHelpers.sample_cell_id("stuck_#{i}")
      test_pid = self()
      stub(WriterRegistry, :lookup, fn _cell_id -> {:ok, test_pid} end)

      stub(WalWriter, :fsync, fn _pid ->
        Process.sleep(400)
        {:error, {:wal_writer_unavailable, :timeout}}
      end)

      {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: 1000)
      Enum.each(cells, &FsyncBatcher.mark_dirty(&1, batcher))

      assert :ok = FsyncBatcher.flush_now(batcher)
    end
  end

  describe "asking as soon as the disk is free" do
    # fails when: a mark waits for a timer instead of asking at once, or an
    # asked batcher keeps a timer that would wake it with nothing to do.
    test "an idle batcher asks a marked writer at once and arms nothing" do
      id = fake_writer("at_once")
      batcher = start_batcher(0)
      assert_receive {:"$gen_cast", :fsync}, 1_000

      FsyncBatcher.mark_dirty(id, batcher)
      assert_receive {:"$gen_cast", :fsync}, 1_000

      assert %{dirty_set: dirty, timers: timers} = :sys.get_state(batcher)
      assert dirty == MapSet.new() and timers == %{}
    end

    # fails when: each queued mark becomes its own round of asks.
    test "marks queued while the batcher is busy join one round" do
      batcher = start_batcher(0)

      Telemetry.capture([:flezha, :state, :fsync, :tick],
        as: :round,
        filter: fn _ -> self() == batcher end
      )

      :sys.suspend(batcher)

      for i <- 1..500,
          do: FsyncBatcher.mark_dirty(TestHelpers.sample_cell_id("burst_#{i}"), batcher)

      :sys.resume(batcher)

      assert FsyncBatcher.dirty_set(batcher) == MapSet.new()
      assert_received {:round, %{count: 500}, _}
      refute_received {:round, _, _}
    end

    # fails when: a round starts inside the floor, or the marks made inside it
    # are asked more than once at its end.
    test "a floor spaces rounds; marks inside it join the round at its end" do
      id = fake_writer("floor")
      batcher = start_batcher(300)
      assert_receive {:"$gen_cast", :fsync}, 1_000
      %{last_round_at: started} = :sys.get_state(batcher)

      FsyncBatcher.mark_dirty(id, batcher)
      FsyncBatcher.mark_dirty(id, batcher)
      assert tick_armed?(batcher)

      assert_receive {:"$gen_cast", :fsync}, 1_000
      assert System.monotonic_time(:millisecond) - started >= 300
      refute_receive {:"$gen_cast", :fsync}, 20
      refute tick_armed?(batcher), "the timer re-armed with nothing dirty"
    end

    # fails when: a flush answers while a sync a round asked by cast is still
    # in flight, so another node opening the log finds none of its records.
    test "a flush answers once a cast round's records are on disk" do
      set_mimic_global_until_exit()
      cell_id = TestHelpers.sample_cell_id("in_flight")
      {:ok, srv} = Supervisor.find_or_start(cell_id)
      on_exit(fn -> Supervisor.delete_cell(cell_id) end)
      # The writer's ask never reaches its stripe, so it stays in flight.
      stub(CellLog, :sync, fn _stripe, _pid, _tag -> :ok end)

      :ok = WalWriter.append(srv, 0, TestHelpers.stub_header(), "in-flight")
      send(FsyncBatcher, :tick)
      :ok = FsyncBatcher.flush_now()

      segments = Path.wildcard(Path.join([Paths.state_root(), "_log", "*", "*.seg"]))
      assert Enum.map_join(segments, &File.read!/1) =~ "in-flight"
    end

    # fails when: a writer a flush could not reach is dropped instead of
    # being asked again.
    test "a writer a flush could not reach is asked again" do
      set_mimic_global_until_exit()
      id = fake_writer("retry")
      stub(WalWriter, :fsync, fn _pid -> {:error, {:wal_writer_unavailable, :timeout}} end)
      batcher = start_batcher(300)
      assert_receive {:"$gen_cast", :fsync}, 1_000

      FsyncBatcher.mark_dirty(id, batcher)
      :ok = FsyncBatcher.flush_now(batcher)
      assert MapSet.member?(FsyncBatcher.dirty_set(batcher), id)

      assert_receive {:"$gen_cast", :fsync}, 1_000
      refute MapSet.member?(FsyncBatcher.dirty_set(batcher), id)
    end

    # fails when: a writer whose mailbox is stuck delays another's ask.
    test "a stuck writer does not hold the others' asks" do
      stuck = TestHelpers.sample_cell_id("stuck_writer")
      test_pid = self()

      spawn_link(fn ->
        {:ok, _} = Elixir.Registry.register(WriterRegistry.name(), stuck, nil)
        send(test_pid, :registered)
        Process.sleep(:infinity)
      end)

      assert_receive :registered
      id = fake_writer("beside_stuck")
      batcher = start_batcher(0)
      assert_receive {:"$gen_cast", :fsync}, 1_000

      FsyncBatcher.mark_dirty(stuck, batcher)
      FsyncBatcher.mark_dirty(id, batcher)
      assert_receive {:"$gen_cast", :fsync}, 1_000
    end

    # fails when: a restarted batcher waits for a writer's next append.
    test "a starting batcher asks every registered writer at once" do
      _id = fake_writer("seeded")
      _batcher = start_batcher(0)
      assert_receive {:"$gen_cast", :fsync}, 1_000
    end

    # fails when: a writer marks on every append of a window, not on its first.
    test "a writer marks once per sync window" do
      id = TestHelpers.sample_cell_id("one_mark")
      {:ok, srv} = Supervisor.find_or_start(id)
      batcher = Process.whereis(FsyncBatcher)
      :sys.suspend(batcher)
      on_exit(fn -> if Process.alive?(batcher), do: :sys.resume(batcher) end)

      for seq <- 0..9, do: :ok = WalWriter.append(srv, seq, TestHelpers.stub_header(), "x")

      {:messages, queued} = Process.info(batcher, :messages)
      assert Enum.count(queued, &(&1 == {:"$gen_cast", {:mark_dirty, id}})) == 1
      :sys.resume(batcher)
    end

    # fails when: an input log marks on every write of a window, not on its first.
    test "an input log marks once per sync window" do
      class = "one_mark_il_" <> Integer.to_string(System.unique_integer([:positive]))
      {:ok, 0} = InputLog.append(class, "first", %{"flz.msg_id" => "m-0"})
      batcher = Process.whereis(FsyncBatcher)
      :ok = FsyncBatcher.flush_now()
      :sys.suspend(batcher)

      on_exit(fn ->
        if Process.alive?(batcher), do: :sys.resume(batcher)
        TestHelpers.close_input_log(class)
      end)

      {:ok, log} = Supervisor.lookup({class, :input_log})

      # One write per append: the log merges appends already queued.
      requests =
        Enum.reduce(1..10, :gen_server.reqids_new(), fn n, reqs ->
          reqs = InputLog.append_async(class, "body", %{"flz.msg_id" => "m-#{n}"}, reqs, n)
          _ = :sys.get_state(log)
          reqs
        end)

      mark = {:"$gen_cast", {:mark_dirty, {class, :input_log}}}

      assert wait_until(
               fn ->
                 {:messages, queued} = Process.info(batcher, :messages)
                 mark in queued
               end,
               2_000
             )

      {:messages, queued} = Process.info(batcher, :messages)
      assert Enum.count(queued, &(&1 == mark)) == 1
      :sys.resume(batcher)

      Enum.each(1..10, fn _ ->
        assert {{:reply, {:ok, _}}, _label, _} =
                 :gen_server.receive_response(requests, 5_000, true)
      end)
    end
  end

  # fails when: the batcher seeds its dirty set from every registered id, so a
  # Cell's file lock enters it and its tick asks the lock's holder to sync.
  test "a held Cell file lock never enters a starting batcher's dirty set" do
    cell_id = TestHelpers.sample_cell_id("lock_" <> TestHelpers.uniq())
    test_pid = self()

    spawn_link(fn ->
      WriterRegistry.with_files(cell_id, fn ->
        send(test_pid, :holding)
        receive do: (:release -> :ok)
      end)
    end)

    assert_receive :holding
    assert {:ok, _holder} = WriterRegistry.lookup({:cell_files, cell_id})
    {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: 1000)
    refute {:cell_files, cell_id} in FsyncBatcher.dirty_set(batcher)
    GenServer.stop(batcher)
  end

  # An isolated batcher whose rounds are at least `floor` ms apart.
  defp start_batcher(floor) do
    {:ok, batcher} = GenServer.start_link(FsyncBatcher, interval_ms: floor)
    batcher
  end

  # The test process stands in for a writer: each ask arrives as a cast.
  defp fake_writer(suffix) do
    id = TestHelpers.sample_cell_id(suffix)
    {:ok, _} = Elixir.Registry.register(WriterRegistry.name(), id, nil)
    id
  end

  defp tick_armed?(batcher), do: Timer.armed?(:sys.get_state(batcher).timers, :tick)

  # init/1 returns its validation error before name registration, so we can
  # exercise it without contending with the application-started instance.
  defp start_unnamed_init(opts) do
    Process.flag(:trap_exit, true)
    GenServer.start(FsyncBatcher, opts)
  end
end
