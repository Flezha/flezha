defmodule FlezhaTest.Runner.FleetManager.CallableTest do
  @moduledoc """
  The callable list a runner keeps for a factory with a routed end: sent
  again when a factory it lists announces a different API, and never for an
  announcement that leaves every API as it was.
  """
  # async: false: Mimic global mode, since the push runs in a Task.
  use ExUnit.Case, async: false
  use Mimic
  import FlezhaTest.Helper.MimicGlobal

  alias Flezha.Runner.ControlUnit
  alias Flezha.Runner.FleetManager.{Cluster, Factories}
  alias FlezhaTest.Helper.FleetStateHelper

  @ns "callable-test"

  setup :set_mimic_global_until_exit

  setup do
    test_pid = self()

    stub(ControlUnit, :send_control_await, fn runner, {:callable_channels, frame} ->
      send(test_pid, {:pushed, runner, frame})
      :ok
    end)

    stub(Cluster, :global_factories, fn @ns ->
      row = %{id: "pricing", description: "Prices", api: [quote_channel()]}
      %{rows: [row]}
    end)

    :ok
  end

  defp quote_channel(description \\ "Quotes a pair"),
    do: FleetStateHelper.api_channel("quote", "json", %{"description" => description})

  # A namespace whose `caller` lists `pricing` on a routed end, announced by
  # `runner-1`, and whose `pricing` announces `api`.
  defp fleet(api) do
    caller = %{
      api: [],
      graph: %{channels: [%{name: "ask", call_target: "routed", call_only: ["pricing"]}]}
    }

    %{
      namespace_factories: %{
        @ns => %{
          "caller" => %{adverts: %{"runner-1" => caller}},
          "pricing" => %{adverts: %{"runner-2" => %{api: api}}}
        }
      }
    }
  end

  test "an API change sends one update to the caller's runners; an unchanged one sends none" do
    was = fleet([quote_channel()])
    now = fleet([quote_channel("Quotes a pair, now with fees")])

    assert Factories.announce_callable(was, now, @ns) == now
    assert_receive {:pushed, "runner-1", frame}
    assert frame.factory_id == "caller"

    assert [%{"name" => "pricing_quote", "argument" => "input"}] =
             Jason.decode!(frame.entries_json)

    refute_receive {:pushed, _, _}, 50

    Factories.announce_callable(now, now, @ns)
    refute_receive {:pushed, _, _}, 50
  end
end
