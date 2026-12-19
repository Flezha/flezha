defmodule FlezhaTest.System.PeerReplicaE2ETest do
  @moduledoc """
  Peer replicas (`Flezha.State.Replica`) across real controllers, with no
  durability backend: a relay's synced state streams to the ring's second
  node, a joining controller that becomes the replica pulls it whole while the
  one it replaces lets its copy go, and a hard-killed owner's relay resumes on
  its replica from that copy. With replicas off nothing of it exists.
  """

  use FlezhaTest.SystemCase, capability: :state_persistence

  import FlezhaTest.Helper.NodeTestHelper, only: [wait_until: 2]

  alias Flezha.Identificator
  alias Flezha.State.{Paths, Replica, TestHelpers}
  alias Flezha.State.Replica.{Receiver, Sender}
  alias FlezhaTest.Fixtures.RelayFixture
  alias FlezhaTest.Helper.NodeTestHelper
  alias FlezhaTest.Helper.RelayTestHelper
  alias ProcessHub.Service.Ring

  # Controller mechanics: the reference runner only drives the relay.
  @moduletag reference_runtime: true
  @moduletag transport: :uds
  @moduletag :multi_node
  @moduletag timeout: 180_000
  # Runs in the `:multi_node` tier, not in every `--include system` pass.
  @moduletag skip:
               FlezhaTest.Tiers.skip_unless_included(:multi_node) ||
                 FlezhaTest.SystemCase.deferral(:state_persistence)

  @factory "store_input"
  @replicas [app_env: [state_replicas: 1]]

  setup do
    namespace = "replica_e2e_#{System.unique_integer([:positive])}"
    NodeTestHelper.start_runner(namespace)
    %{namespace: namespace}
  end

  # fails when: the owner's synced state never reaches its replica, a joining
  # replica is not filled whole, the replaced one keeps its copy, or a relay
  # whose controller died starts on its replica without the state it synced.
  test "a relay streams to its replica, follows a join, and resumes there after its owner dies",
       %{namespace: ns} do
    Process.flag(:trap_exit, true)
    on_exit(TestHelpers.override_env(:replica_release_grace_ms, 500))
    start_supervised!(Receiver)
    {a_pid, a} = NodeTestHelper.start_peer_node(:replica_owner, @replicas)
    {b_pid, b} = NodeTestHelper.start_peer_node(:replica_joiner, @replicas)
    on_exit(fn -> NodeTestHelper.stop_peers_and_namespace([{a_pid, a}, {b_pid, b}], ns) end)
    NodeTestHelper.start_runner_remote(a, ns)
    NodeTestHelper.await_serving(a, ns, @factory)

    # Placed on A, replicated here, and replicated on B once B serves the factory.
    id =
      Enum.find(
        Enum.map(1..500, &"replicated_#{&1}"),
        &(placement(&1, [a, node()]) == [a, node()] and placement(&1, [a, b, node()]) == [a, b])
      )

    {:ok, %{node: ^a}} = id |> RelayFixture.get(@factory) |> RelayFixture.start(ns)
    RelayFixture.attach_output_msg({:ok, %{relay_id: id}}, ns)

    for text <- ~w(one two), do: RelayTestHelper.send_sync_io(id, ns, text, %{})
    assert wait_until(fn -> caught_up?(a, node(), id) end, 10_000)

    NodeTestHelper.start_runner_remote(b, ns)
    NodeTestHelper.await_serving(b, ns, @factory)
    RelayTestHelper.send_sync_io(id, ns, "three", %{})

    assert wait_until(fn -> caught_up?(a, b, id) end, 15_000)
    assert wait_until(fn -> not holds_replica?(node(), id) end, 10_000)

    :erpc.cast(a, :erlang, :halt, [])
    assert wait_until(fn -> a not in Node.list() end, 10_000)

    assert wait_until(fn -> runs_on(ns, id) == b end, 30_000)
    assert wait_until(fn -> RelayTestHelper.text_inputs(id, ns) == ~w(one two three) end, 30_000)
    refute holds_replica?(b, id)
    # Promoted into the shared log: no per-Cell file is left behind.
    assert :erpc.call(b, Flezha.State.CellLog.Files, :wal_files, [id]) == []
  end

  # fails when: a controller left at the default replicates anything.
  test "with replicas off no copy is written and nothing is sent", %{namespace: ns} do
    {pid, peer} = NodeTestHelper.start_peer_node(:replica_off)
    on_exit(fn -> NodeTestHelper.stop_peers_and_namespace([{pid, peer}], ns) end)
    NodeTestHelper.start_runner_remote(peer, ns)
    id = RelayFixture.start_on(peer, "unreplicated", @factory, namespace: ns)
    RelayFixture.attach_output_msg({:ok, %{relay_id: id}}, ns)
    RelayTestHelper.send_sync_io(id, ns, "one", %{})

    for node <- [node(), peer] do
      assert :erpc.call(node, Paths, :aside_classes, [:replica]) == []
      assert :erpc.call(node, Process, :whereis, [Sender]) == nil
      assert :erpc.call(node, Process, :whereis, [Receiver]) == nil
    end
  end

  # The ring every node builds over the controllers serving the factory.
  defp placement(id, members),
    do: members |> Enum.sort() |> Ring.create_ring() |> Ring.key_to_nodes(id, 2)

  defp caught_up?(owner, replica, id) do
    refs = :erpc.call(owner, Paths, :durable_refs, [id])

    refs != [] and
      Enum.all?(refs, &(read(owner, &1) == read(replica, Replica.as(&1, :replica))))
  end

  defp holds_replica?(node, id),
    do: Enum.any?(:erpc.call(node, Paths, :aside_classes, [:replica]), &(elem(&1, 0) == id))

  # A Cell's records come from the owner's shared log and the replica's file.
  defp read(node, {:cell, _} = ref), do: :erpc.call(node, Flezha.State.Ref, :records, [ref])

  defp read(node, ref),
    do: :erpc.call(node, File, :read, [:erpc.call(node, Replica, :log_path, [ref])])

  defp runs_on(ns, id) do
    case ProcessHub.child_lookup(Identificator.hub(ns), id) do
      {_spec, [{node, _pid}]} -> node
      _none -> nil
    end
  end
end
