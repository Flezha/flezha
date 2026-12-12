defmodule Flezha.Transport.QuicAnnouncementTest do
  @moduledoc """
  What a process on the QUIC transport says of it. The controller's listener and
  a runner that selects QUIC say nothing about the transport itself. A runner
  that switched its check of the controller off says so once per start, however
  often it reconnects.
  """
  # async: false: restarts the controller's transport listeners; the primary Logger.
  use FlezhaTest.Case, async: false

  import ExUnit.CaptureLog

  alias Flezha.Runner.FleetManager
  alias FlezhaTest.Helper.{NodeTestHelper, Telemetry}

  @auth_off "FLEZHA_TRANSPORT_AUTH=off"

  setup do
    ns = "quic_notice_#{System.unique_integer([:positive])}"
    on_exit(fn -> FleetManager.stop_namespace(ns) end)
    # The suite's primary level is `:error`, which drops a warning before any
    # capture sees it.
    on_exit(NodeTestHelper.override_log_level(:warning))
    {:ok, ns: ns}
  end

  defp restart_listener(transport) do
    NodeTestHelper.stop_listener(node(), transport)
    NodeTestHelper.start_listener(node(), transport)
  end

  defp start_runner(ns, opts) do
    {port, _runner_id} = NodeTestHelper.start_runner_port(ns, opts)
    on_exit(fn -> NodeTestHelper.ensure_port_dead(port) end)
    port
  end

  # Everything a runner printed, up to its exit. The port delivers its data
  # before the monitor's DOWN, so a line written at any point is in here.
  defp output_until_exit(port, seen \\ "") do
    receive do
      {^port, {:data, data}} -> output_until_exit(port, seen <> data)
      {:DOWN, _, :port, ^port, _} -> seen
    after
      60_000 -> flunk("the runner never exited; it printed:\n" <> seen)
    end
  end

  defp stop_and_read(port) do
    {:os_pid, os_pid} = Port.info(port, :os_pid)
    System.cmd("kill", ["-TERM", "#{os_pid}"])
    output_until_exit(port)
  end

  test "a QUIC listener and a QUIC runner say nothing about the transport", %{ns: ns} do
    {port, log} =
      with_log(fn ->
        restart_listener(:quic)
        start_runner(ns, transport: :quic, runtime: :rust)
      end)

    out = stop_and_read(port)
    refute log =~ ~r/experimental/i
    refute out =~ ~r/experimental/i
  end

  test "a runner with controller checks off warns once across a reconnect", %{ns: ns} do
    port =
      start_runner(ns,
        transport: :quic,
        runtime: :elixir,
        env: [{"FLEZHA_RECONNECT_MAX_BACKOFF_MS", "5"}, {"FLEZHA_TRANSPORT_AUTH", "off"}]
      )

    Telemetry.capture([:flezha, :runner, :connected],
      as: :connected,
      filter: &(&1.namespace == ns)
    )

    # The listener's shutdown closes every connection it holds.
    restart_listener(:quic)
    assert_receive {:connected, _, _}, 60_000

    out = stop_and_read(port)
    assert NodeTestHelper.occurrences(out, @auth_off) == 1
  end
end
