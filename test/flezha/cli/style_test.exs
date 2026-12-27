defmodule Flezha.Service.Cli.StyleTest do
  @moduledoc """
  The rich style `flz` asks for on a terminal, and the plain text every other
  caller keeps: each renderer has one body, so without the style its bytes are
  what they were before the style existed.
  """
  use ExUnit.Case, async: true

  import ExUnit.CaptureIO

  alias Flezha.Service.Cli.{Context, Info, Listing, Plugin, Relay}

  @rich [style: "rich"]

  @relays [
    %{id: "my_echo", health: :healthy, node: :"flezha@127.0.0.1", runner: "default_1"},
    %{id: "ingest", health: :failed, node: nil, runner: nil, partitions: 4}
  ]

  defp visible(text), do: String.replace(text, ~r/\e\[[0-9;]*m/, "")

  # Fails when: a listing's plain bytes move, which every script reads.
  test "a plain listing is today's padded table" do
    assert capture_io(fn -> Listing.relays(@relays, ["default"], []) end) == """
           Relays in namespace 'default':

             RELAY                             HEALTH      PARTS   NODE                  RUNNER
             my_echo                           healthy     -       flezha@127.0.0.1      default_1
             ingest                            failed      4       (unplaced)            (none)
           """
  end

  test "a rich listing is one bordered table of the same cells, health in its tone" do
    out = capture_io(fn -> Listing.relays(@relays, ["default"], @rich) end)
    lines = out |> visible() |> String.split("\n", trim: true)

    assert hd(lines) == "  Relays in namespace 'default'"
    assert Enum.at(lines, 1) =~ "╭"
    assert List.last(lines) =~ "╰"
    assert out =~ IO.ANSI.green() <> "● healthy"
    assert out =~ IO.ANSI.red() <> "● failed"

    for cell <- ["my_echo", "flezha@127.0.0.1", "default_1", "(unplaced)", "(none)"],
        do: assert(out =~ cell)

    widths = lines |> tl() |> Enum.map(&String.length/1) |> Enum.uniq()
    assert length(widths) == 1, "ragged table: #{inspect(widths)}"
  end

  # Fails when: the activity table's plain bytes move now that it is drawn by
  # the shared table: a name column as wide as its widest cell, figures right.
  test "the activity table keeps its bytes plain and is boxed rich" do
    read = %{
      relay: "r",
      runner: "r1",
      instance_seq: 7,
      tasklets: [%{tasklet: "ohlc", cells: 1, queued: 4}]
    }

    assert capture_io(fn -> Info.activity(read, [], []) end) == """
           Activity of relay 'r' on runner 'r1', instance 7:
             TASKLET     CELLS    QUEUED       MAX  ADMITTED   BLOCKED  DROP_NEW  DROP_OLD    CAPPED   CREATED   EVICTED
             ohlc            1         4         -         -         -         -         -         -         -         -
           """

    rich = capture_io(fn -> Info.activity(read, [], @rich) end) |> visible()
    assert rich =~ ~r/│ TASKLET │ +CELLS │/
    assert rich =~ ~r/│ ohlc +│ +1 │ +4 │/
  end

  test "a rich table fits the caller's terminal, cutting its widest cells" do
    wide = [%{id: "g", health: :healthy, node: :n, runner: String.duplicate("p0→runner, ", 12)}]
    out = capture_io(fn -> Listing.relays(wide, ["d"], style: "rich", width: 80) end) |> visible()
    assert out |> String.split("\n", trim: true) |> tl() |> Enum.all?(&(String.length(&1) <= 80))
    assert out =~ "…"

    assert capture_io(fn -> Listing.relays(wide, ["d"], []) end) =~
             String.trim(String.duplicate("p0→runner, ", 12))
  end

  test "an empty listing says so in both styles" do
    for opts <- [[], @rich] do
      assert capture_io(fn -> Listing.relays([], ["n"], opts) end) ==
               "No relays found for namespace 'n'.\n"
    end
  end

  test "a group start is today's lines plain, and marked lines, a panel and a hint rich" do
    group = %{id: "g", members: ["g/0", "g/1"], already_running: []}

    assert capture_io(fn -> Relay.start(group, ["n"], []) end) ==
             "Relay g started with 2 partitions:\n  g/0\n  g/1\n"

    rich = capture_io(fn -> Relay.start(group, ["n"], @rich) end) |> visible()
    assert rich =~ "  ✔ g/0\n  ✔ g/1\n"
    assert rich =~ "╭─ Running"
    assert rich =~ "→ Watch it: flz relay listen g -n n"
  end

  test "a cooperative stop's answer keeps its sentence in both styles" do
    answer = %{stopped: :cooperative, id: "s"}
    plain = capture_io(fn -> Relay.stopped(answer, [], []) end)
    assert plain =~ ~r/^Cooperative stop requested for steps relay 's'\./
    assert capture_io(fn -> Relay.stopped(answer, [], @rich) end) |> visible() =~ "● Cooperative"
  end

  test "the plugin list keeps its own line plain and is a table rich" do
    row = %{
      name: "writer",
      provider: "file_sink",
      single: false,
      relays: ["my_echo"],
      controllers: ["flezha@127.0.0.1"],
      hooks: []
    }

    assert capture_io(fn -> Plugin.enabled([row], [], []) end) ==
             "writer  file_sink  bound: my_echo  runs on: flezha@127.0.0.1\n"

    rich = capture_io(fn -> Plugin.enabled([row], [], @rich) end) |> visible()
    assert rich =~ "Enabled plugins"
    assert rich =~ ~r/│ writer +│ file_sink +│ my_echo +│ flezha@127\.0\.0\.1 +│ - +│/
  end

  test "a hint and a panel print nothing plain" do
    assert capture_io(fn ->
             Context.hint("x", [])
             Context.panel("T", ["y"], :ok, [])
           end) == ""

    assert capture_io(fn -> Context.next_step("Restart it.", []) end) == "Restart it.\n"

    assert capture_io(fn -> Context.next_step("Restart it.", @rich) end) |> visible() ==
             "  → Restart it.\n"
  end

  test "several outcomes are one line plain and one marked line each rich" do
    outcomes = [{:ok, "placed a 1"}, {:kept, "kept b"}, {:warn, "removed c"}]
    assert capture_io(fn -> Context.items("Synced.", outcomes, []) end) == "Synced.\n"

    assert capture_io(fn -> Context.items("Synced.", outcomes, @rich) end) |> visible() ==
             "  ✔ placed a 1\n  ✔ kept b\n  ● removed c\n"
  end

  # Fails when: a terminal's `flz` gets the text form it cannot draw as a panel.
  test "a failure asked for as a panel is sent in its JSON form" do
    error = Flezha.Error.new("relay.stop_pending", relay: "s", timeout_ms: 1000)
    sent = capture_io(:stderr, fn -> assert Context.report(error, errors: "panel") == 7 end)
    assert Jason.decode!(sent)["error"]["code"] == "relay.stop_pending"

    assert capture_io(:stderr, fn -> Context.report(error, []) end) =~
             "error: relay 's' is still stopping"
  end
end
