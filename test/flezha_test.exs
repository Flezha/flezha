defmodule FlezhaTest do
  @moduledoc """
  The `Flezha` module's public functions, one `describe` each, called through
  `Flezha` itself against the runners the suite starts in the default namespace.
  """

  use ExUnit.Case

  alias Flezha.Payloader
  alias Flezha.Runner.FleetManager
  alias Flezha.State.TestHelpers
  alias FlezhaTest.Helper.NodeTestHelper
  alias FlezhaTest.Helper.RelayTestHelper

  @namespace "default"
  @unknown_namespace "flezha_api_no_such_namespace"
  @factory "store_input"

  setup do
    # A relay restored from its WAL would carry an earlier test's Cells.
    TestHelpers.reset_all_cells()
    on_exit(fn -> Flezha.Service.RelayManager.stop_all_relays(@namespace) end)
    :ok
  end

  defp builder(id, factory \\ @factory), do: %Flezha.Relay.Builder{id: id, factory_id: factory}

  defp start!(id) do
    {:ok, info} = Flezha.start_relay(@namespace, builder(id))
    info
  end

  defp output_sink(name, relay_id) do
    on_exit(fn -> Flezha.disable_plugin(@namespace, name) end)

    %Flezha.Plugin{
      id: name,
      namespace: @namespace,
      relay_id: relay_id,
      provider: Flezha.Plugin.Provider.BeamMsgForward,
      opts: %{recv_pid: self()},
      hooks: [{:on_output, []}]
    }
  end

  defp relay_ids(namespace) do
    {:ok, ids} = Flezha.list_relays(namespace)
    ids
  end

  describe "start_relay/2" do
    test "answers where the relay runs" do
      info = start!("api_start")

      assert info.relay_id == "api_start"
      assert info.node == NodeTestHelper.node_name()
      assert is_pid(info.pid)
      assert is_binary(info.runner_id)
    end

    test "gives a relay without an id one of its own" do
      assert {:ok, %{relay_id: id}} = Flezha.start_relay(@namespace, builder(nil))
      assert is_binary(id) and id != ""
      assert id in relay_ids(@namespace)
    end

    test "refuses a factory no runner serves" do
      assert {:error, {:factory_unknown, @namespace, "no_such_factory"}} =
               Flezha.start_relay(@namespace, builder("api_unknown", "no_such_factory"))

      refute "api_unknown" in relay_ids(@namespace)
    end
  end

  describe "stop_relay/2" do
    test "stops a running relay and takes it off the list" do
      start!("api_stop")

      assert :ok = Flezha.stop_relay(@namespace, "api_stop")

      assert NodeTestHelper.wait_until(
               fn -> "api_stop" not in relay_ids(@namespace) end,
               5_000
             ),
             "the stopped relay is still listed"
    end

    test "refuses a relay that is not running" do
      assert {:error, {:relay_not_found, @namespace, "api_never_started"}} =
               Flezha.stop_relay(@namespace, "api_never_started")
    end
  end

  describe "list_relays/1" do
    test "lists every running relay of the namespace" do
      start!("api_list_a")
      start!("api_list_b")

      assert ["api_list_a", "api_list_b"] -- relay_ids(@namespace) == []
    end

    test "is empty for a namespace nothing runs in" do
      assert {:ok, []} = Flezha.list_relays(@unknown_namespace)
    end
  end

  describe "list_namespaces/0" do
    test "names the namespace the runners serve and no other" do
      namespaces = Flezha.list_namespaces()

      assert @namespace in namespaces
      refute @unknown_namespace in namespaces
    end
  end

  describe "list_runners/1" do
    test "names the runners connected to the namespace" do
      assert {:ok, ids} = Flezha.list_runners(@namespace)

      assert ids != []
      assert Enum.sort(ids) == Enum.sort(FleetManager.active_runners(@namespace))
    end

    test "is empty for a namespace no runner serves" do
      assert {:ok, []} = Flezha.list_runners(@unknown_namespace)
    end
  end

  describe "list_factories/1" do
    test "names each factory the runners announced, with the runners that serve it" do
      assert {:ok, factories} = Flezha.list_factories(@namespace)
      assert %{runners: [_ | _]} = Enum.find(factories, &(&1.id == @factory))
    end

    test "is empty for a namespace no runner serves" do
      assert {:ok, []} = Flezha.list_factories(@unknown_namespace)
    end
  end

  describe "cell_state/2" do
    test "reads every Tasklet's state as JSON" do
      start!("api_state")
      {:ok, _} = Flezha.enable_plugin("api_state_out", output_sink("api_state_out", "api_state"))

      RelayTestHelper.send_sync_io("api_state", @namespace, "first")
      RelayTestHelper.send_sync_io("api_state", @namespace, "second")

      assert {:ok, json} = Flezha.cell_state(@namespace, "api_state")

      assert Payloader.json_to_map(json) == %{
               "store_input_tasklet" => %{
                 "binary_inputs" => [],
                 "text_inputs" => ["first", "second"]
               }
             }
    end

    test "refuses a relay that is not running" do
      assert {:error, {:relay_not_found, @namespace, "api_no_state"}} =
               Flezha.cell_state(@namespace, "api_no_state")
    end
  end

  describe "enable_plugin/2" do
    test "binds the plugin to the relay it names, so the relay's outputs reach it" do
      start!("api_enable")
      plugin = output_sink("api_enable_out", "api_enable")

      assert {:ok, "plugin enabled"} = Flezha.enable_plugin("api_enable_out", plugin)
      assert RelayTestHelper.send_sync_io("api_enable", @namespace, "hello")
    end

    test "answers already_enabled when the same plugin is enabled again" do
      start!("api_enable_twice")
      plugin = output_sink("api_enable_twice_out", "api_enable_twice")
      {:ok, _} = Flezha.enable_plugin("api_enable_twice_out", plugin)

      assert {:ok, :already_enabled} = Flezha.enable_plugin("api_enable_twice_out", plugin)
    end
  end

  describe "disable_plugin/2" do
    test "disables an enabled plugin" do
      start!("api_disable")

      {:ok, _} =
        Flezha.enable_plugin("api_disable_out", output_sink("api_disable_out", "api_disable"))

      assert {:ok, "plugin disabled"} = Flezha.disable_plugin(@namespace, "api_disable_out")
    end

    test "refuses a plugin that is not enabled" do
      assert {:error, {:plugin_not_found, "api_never_enabled"}} =
               Flezha.disable_plugin(@namespace, "api_never_enabled")
    end
  end
end
