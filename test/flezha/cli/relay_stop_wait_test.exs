defmodule Flezha.Service.Cli.RelayStopWaitTest do
  @moduledoc """
  `flz relay stop`'s wait: a steps relay's cooperative stop answers before the
  relay has ended, so the verb's driver reads the relay's registry row through
  the door until none is left, for at most `timeout_ms`, unless `no_wait` asks
  it not to.
  """
  # async: true: the stubs are this test's own (Mimic's private mode), and the
  # driver reads them in this test's process.
  use ExUnit.Case, async: true
  use Mimic

  import ExUnit.CaptureIO

  alias Flezha.Service.{Admin, Cli}

  @args ~s(["ns", "s"])
  @live {:ok, %{rows: [%{id: "s"}], total: 1}}
  @gone {:ok, %{rows: [], total: 0}}

  # The stop answers `stopped`; each read of the relay's row answers the next
  # of `reads`, the last one again once they run out.
  defp door(stopped, reads) do
    {:ok, left} = Agent.start_link(fn -> reads end)

    stub(Admin, :run, fn
      "Relay.stop", @args, _ctx, :given ->
        {:ok, stopped}

      "Relay.list", page, _ctx, :given ->
        assert ["ns", %{"limit" => 1, "filter" => %{"ids" => ["s"]}}] = Jason.decode!(page)

        Agent.get_and_update(left, fn
          [last] -> {last, [last]}
          [next | rest] -> {next, rest}
        end)
    end)
  end

  defp stop(opts), do: capture_io(fn -> Cli.call("Relay.stop", @args, opts) end)

  test "a cooperative stop is waited for until the relay's row is gone" do
    door(%{stopped: :cooperative, id: "s"}, [@live, @live, @gone])
    started = System.monotonic_time(:millisecond)
    assert stop(style: "rich") =~ "Relay s has stopped."
    assert System.monotonic_time(:millisecond) - started >= 1000
  end

  test "a read that failed is not taken for an end" do
    door(%{stopped: :cooperative, id: "s"}, [{:error, :hub_down}, @gone])
    assert stop(style: "rich") =~ "Relay s has stopped."
  end

  test "a stop that outlasts the timeout exits 7 with relay.stop_pending" do
    door(%{stopped: :cooperative, id: "s"}, [@live])

    err =
      capture_io(:stderr, fn ->
        assert catch_exit(stop(timeout_ms: 600)) == {:shutdown, 7}
      end)

    assert err =~ "(relay.stop_pending)"
  end

  test "no_wait and a final answer read nothing more" do
    door(%{stopped: :cooperative, id: "s"}, [])
    assert stop(no_wait: "true") =~ "Cooperative stop requested"
    door(%{stopped: :stopped, id: "s"}, [])
    assert stop([]) == "Relay has been stopped\n"
  end
end
