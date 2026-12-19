defmodule FlezhaTest.State.ReplicaTest do
  @moduledoc """
  Peer replicas (`Flezha.State.Replica`) on one node: the ring's choice of
  replica, the sender's stream of synced bytes, the receiver's copy, the
  adoption of a copy on takeover, and the lag alarm.
  """
  # async: false: global Mimic stubs reach the sender and receiver processes;
  # registered names; a shared on-disk root.
  use FlezhaTest.Case, fixtures: [:tmp_app_data], async: false
  use Mimic

  import FlezhaTest.Helper.MimicGlobal

  alias Flezha.Config.Durations
  alias Flezha.Config.Environment
  alias Flezha.Convergence.Verdict
  alias Flezha.Identificator
  alias Flezha.Relay.ClassRegistry
  alias Flezha.State.{Adoption, DurabilityTier, Paths, Ref, Replica, TestHelpers, WalTransfer}
  alias Flezha.State.Replica.{Receiver, Sender}
  alias FlezhaTest.Helper.GroupedHubTestHelper
  alias ProcessHub.Constant.StorageKey
  alias ProcessHub.Service.Storage

  setup :set_mimic_global_until_exit

  setup do
    class = "replicated_#{System.unique_integer([:positive])}"
    cell = {class, "task", "k"}
    %{class: class, cell: cell, ref: {:cell, cell}}
  end

  test "a value other than 0 or 1 refuses the boot, naming the variable" do
    assert Environment.parse(:state_replicas, "1") == {:ok, 1}
    assert Environment.parse(:state_replicas, "2") == :error

    assert_raise ArgumentError, ~r/FLEZHA_STATE_REPLICAS="2"/, fn ->
      Environment.runtime_config(%{"FLEZHA_STATE_REPLICAS" => "2"}, :prod)
    end
  end

  # fails when: a steps relay's journal is copied under a name its class's
  # adoption never reads back.
  test "a journal reference names the journal of the class it is renamed to" do
    journal = {:cell, Paths.journal_id("steps_class")}

    assert Replica.as(journal, :replica) == {:cell, Paths.journal_id("steps_class.replica")}
    assert Replica.rename(Replica.as(journal, :replica), "steps_class") == journal
  end

  describe "the replica the ring chooses" do
    setup do
      namespace = "replicas_#{System.unique_integer([:positive])}"
      hub_id = Identificator.hub(namespace)
      {:ok, _} = GroupedHubTestHelper.start_hub(hub_id)
      on_exit(fn -> GroupedHubTestHelper.stop_hub(hub_id) end)
      %{namespace: namespace, misc: ProcessHub.Hub.get(hub_id).storage.misc}
    end

    # fails when: the replica can be the owner, or is not the node the relay
    # moves to once its owner leaves the ring.
    test "is never the owner and takes the relay over when the owner leaves", ctx do
      Storage.insert(ctx.misc, StorageKey.hn(), [node(), :"a@replica.test", :"b@replica.test"])

      for i <- 1..20 do
        class = "relay_#{i}"
        assert [owner, replica] = Replica.placement(class, ctx.namespace)
        assert owner != replica
        assert Replica.replica_of(class, ctx.namespace) != node()
      end

      class =
        Enum.find(
          Enum.map(1..50, &"relay_#{&1}"),
          &(hd(Replica.placement(&1, ctx.namespace)) != node())
        )

      [owner, replica] = Replica.placement(class, ctx.namespace)

      Storage.insert(
        ctx.misc,
        StorageKey.hn(),
        [node(), :"a@replica.test", :"b@replica.test"] -- [owner]
      )

      assert hd(Replica.placement(class, ctx.namespace)) == replica
    end

    test "is none when one controller serves the relay", ctx do
      Storage.insert(ctx.misc, StorageKey.hn(), [node()])

      assert Replica.replica_of("alone", ctx.namespace) == nil
    end
  end

  describe "the sender" do
    setup ctx do
      TestHelpers.write_wal(ctx.cell, 0..3)
      Process.register(self(), Receiver)
      stub(Replica, :replica_of, fn _class, _namespace -> node() end)
      sender = start_supervised!(Sender)
      # The stand-in receiver never confirms, so the lag it leaves would read
      # as a lagging replica in every later health verdict.
      on_exit(fn ->
        Replica.unpublish(ctx.ref)
        Replica.put_lag(node(), nil)
      end)

      %{sender: sender, wal: TestHelpers.records!(ctx.cell)}
    end

    # fails when: bytes past the published synced length leave the owner, or
    # a repeat does not continue from the offset already sent.
    test "sends only synced bytes, a new reference whole and then from its offset", ctx do
      synced = byte_size(TestHelpers.wal_records(0..1))
      Replica.publish(ctx.ref, synced, :handle)
      Sender.synced([ctx.cell])

      assert_receive {:replica_batch, _, _, [{:pull, "_system", ref, ^synced}]}, 5_000
      assert ref == ctx.ref

      Replica.publish(ctx.ref, byte_size(ctx.wal), :handle)
      Sender.synced([ctx.cell])

      assert_receive {:replica_batch, _, _, [{:append, "_system", _ref, ^synced, bytes}]}, 5_000
      assert bytes == binary_part(ctx.wal, synced, byte_size(ctx.wal) - synced)
      refute_receive {:replica_batch, _, _, _}, 50
    end

    # fails when: a rewritten file is streamed at offsets that named the old one.
    test "pulls a rewritten reference whole", ctx do
      Replica.publish(ctx.ref, 10, :before)
      Sender.synced([ctx.cell])
      assert_receive {:replica_batch, _, _, [{:pull, _, _, 10}]}, 5_000

      Replica.publish(ctx.ref, 20, :after_a_cut)
      Sender.synced([ctx.cell])
      assert_receive {:replica_batch, _, _, [{:pull, _, _, 20}]}, 5_000
    end

    # fails when: a replica that cannot be reached makes the owner buffer bytes,
    # or hides its lag.
    test "keeps only an offset for an unreachable replica, whose lag grows", ctx do
      down = :"down@replica.test"
      stub(Replica, :replica_of, fn _class, _namespace -> down end)
      Replica.publish(ctx.ref, byte_size(ctx.wal), :handle)
      Sender.synced([ctx.cell])

      refute_receive {:replica_batch, _, _, _}, 50
      state = :sys.get_state(ctx.sender)
      assert MapSet.member?(state.behind, ctx.ref)
      assert state.refs == %{}
      assert Map.has_key?(Replica.lag(), down)

      stop_supervised!(Sender)
      Replica.put_lag(down, nil)
    end

    # fails when: a node nothing replicates to any more reads as lagging until
    # a restart, or a node still replicated to loses its lag at the sweep.
    test "a sweep forgets the lag of a node no running class replicates to", ctx do
      down = :"down@replica.test"
      on_exit(fn -> Replica.put_lag(down, nil) end)
      stub(Replica, :replica_of, fn _class, _namespace -> down end)
      stub(ClassRegistry, :persistent?, fn _class -> true end)
      stub(ClassRegistry, :running, fn -> [ctx.class] end)
      Replica.publish(ctx.ref, byte_size(ctx.wal), :handle)

      send(ctx.sender, :sweep)
      assert Map.has_key?(:sys.get_state(ctx.sender).nodes, down)
      assert Map.has_key?(Replica.lag(), down)

      stub(ClassRegistry, :running, fn -> [] end)
      send(ctx.sender, :sweep)
      assert :sys.get_state(ctx.sender).nodes == %{}
      refute Map.has_key?(Replica.lag(), down)
    end
  end

  describe "the receiver" do
    setup ctx do
      TestHelpers.write_wal(ctx.cell, 0..3)

      %{
        receiver: start_supervised!(Receiver),
        path: Replica.log_path(Replica.as(ctx.ref, :replica))
      }
    end

    # fails when: a repeated delta is applied twice, or one past the copy's
    # end is written over a hole instead of asking for the whole reference.
    test "writes a delta at its offset once and asks for a pull past a gap", ctx do
      bytes = TestHelpers.wal_records(0..1)

      for tick <- [1, 2] do
        send(
          ctx.receiver,
          {:replica_batch, self(), tick, [{:append, "_system", ctx.ref, 0, bytes}]}
        )

        assert_receive {:replica_confirm, _, ^tick}, 5_000
        assert File.read!(ctx.path) == bytes
      end

      send(ctx.receiver, {:replica_batch, self(), 3, [{:append, "_system", ctx.ref, 999, "x"}]})
      assert_receive {:replica_resync, ref}, 5_000
      assert ref == ctx.ref
      assert File.read!(ctx.path) == bytes
    end

    # fails when: a whole pull keeps bytes the owner had not synced, or one that
    # did not land replaces the old copy.
    test "a pull keeps the synced length and a failed one keeps the old copy", ctx do
      stub(WalTransfer, :pull_cell, fn _owner, ref, as: copy -> copy_files(ref, copy) end)
      synced = byte_size(TestHelpers.wal_records(0..1))
      pull = {:pull, "_system", ctx.ref, synced}

      send(ctx.receiver, {:replica_batch, self(), 1, [pull]})
      assert_receive {:replica_confirm, _, 1}, 5_000
      assert File.read!(ctx.path) == TestHelpers.wal_records(0..1)

      stub(WalTransfer, :pull_cell, fn _owner, _ref, _opts -> {:error, :unreachable} end)
      send(ctx.receiver, {:replica_batch, self(), 2, [put_elem(pull, 3, 1)]})
      assert_receive {:replica_resync, _ref}, 5_000
      assert File.read!(ctx.path) == TestHelpers.wal_records(0..1)
    end
  end

  describe "adopting on takeover" do
    setup ctx do
      replica = {ctx.class <> ".replica", "task", "k"}
      TestHelpers.write_wal(replica, 0..5, "replica")
      %{replica: Flezha.State.TestHelpers.records!(replica)}
    end

    # fails when: a copy of another controller's relay reads as a class this
    # node runs, so the tier ships it or retention sweeps it.
    test "a replica is no class of this node's, and booting with replicas off drops it", ctx do
      refute (ctx.class <> ".replica") in Paths.relay_classes()

      refute Receiver in Flezha.State.Supervisor.application_children()
      assert Paths.aside_classes(:replica) == []
    end

    # fails when: a takeover with no backend copy, or an older one, starts
    # empty or from the backend while a newer replica sits on this node.
    test "a newer replica wins over an older backend copy", ctx do
      stub(DurabilityTier, :shipped, fn _class -> {%{ctx.ref => {0, 2}}, %{}} end)

      assert :ok = Adoption.adopt_newest(ctx.class, :backend)

      # Promoted: the records are in the shared logs, not in a `.wal` left behind.
      assert Flezha.State.CellLog.read(ctx.cell) == {:ok, ctx.replica}
      refute File.exists?(Paths.wal_path(ctx.cell))
      refute File.dir?(Paths.class_dir(ctx.class <> ".replica"))
    end

    test "a newer backend copy wins over a stale replica, which is dropped", ctx do
      stub(DurabilityTier, :shipped, fn _class -> {%{ctx.ref => {0, 9}}, %{}} end)

      stub(DurabilityTier, :hydrate_relay, fn _class ->
        TestHelpers.write_wal(ctx.cell, 0..9, "backend")
      end)

      assert :ok = Adoption.adopt_newest(ctx.class, :backend)

      assert Flezha.State.TestHelpers.records!(ctx.cell) ==
               TestHelpers.wal_records(0..9, "backend")

      refute File.dir?(Paths.class_dir(ctx.class <> ".replica"))
    end

    # fails when: a crash between the replica's rename and the landing leaves a
    # mix, or neither copy.
    test "a crash during the promotion leaves the old copy at the next arrival", ctx do
      TestHelpers.write_wal(ctx.cell, 0..1, "old")
      stub(DurabilityTier, :shipped, fn _class -> {%{}, %{}} end)

      stub(Replica, :promote, fn class ->
        File.rename!(Paths.class_dir(class <> ".replica"), Paths.class_dir(class))
        raise "crashed mid-promotion"
      end)

      assert_raise RuntimeError, fn -> Adoption.adopt_newest(ctx.class, :backend) end
      assert :ok = Adoption.adopt_newest(ctx.class, :backend)

      assert Flezha.State.TestHelpers.records!(ctx.cell) == TestHelpers.wal_records(0..1, "old")
    end
  end

  # fails when: a replica past the alarm leaves `/healthz` healthy, or one that
  # caught up keeps it degraded.
  test "a replica lagging past the alarm degrades health until it confirms" do
    slow = :"slow@replica.test"
    on_exit(fn -> Replica.put_lag(slow, nil) end)

    Replica.put_lag(
      slow,
      System.monotonic_time(:millisecond) - Durations.get(:replica_lag_alarm_ms) - 1
    )

    assert {:degraded, %{reason: "replica_lag_exceeded", lagging_replicas: 1}} =
             Verdict.fold(%{}, %{lagging_replicas: Replica.lagging()})

    Replica.put_lag(slow, nil)
    assert {:healthy, _} = Verdict.fold(%{}, %{lagging_replicas: Replica.lagging()})
  end

  defp copy_files(ref, copy) do
    {:ok, records} = Ref.records(ref)
    :ok = Ref.put_records(copy, records)
    present = Enum.filter(Ref.files(ref), &File.exists?/1)

    for path <- present, to = Ref.file_path(copy, Path.basename(path)) do
      File.mkdir_p!(Path.dirname(to))
      File.cp!(path, to)
    end

    {:ok, length(present) + 1}
  end
end
