defmodule FlezhaTest.System.DurableFrameE2ETest do
  @moduledoc """
  The durable record frame, over the records a real runner wrote.

  Every other test of the frame hands it bytes a test built. This one boots a
  runner subprocess, drives real inputs through it, and folds the Cell's
  records in the shared log — which is the only place the encoder, the wire,
  the writer and the restore are all the live ones. The rows are what a
  restore meets on disk:

    * **clean** — the two walks over the same records agree, record for
      record, and the seqs are the ones the run produced;
    * **corrupt record** — a flipped bit in a middle record is refused by name
      and counted, and the log's bytes are left as they were.

  A torn tail is the log's own crash rule, scanned at its open
  (`crates/flz_nif/src/cell_log`).

  Two rows are covered end to end elsewhere and are not repeated here: a
  restore across a schema migration is `schema_evolution_e2e_test.exs`, and a
  foreign `sdk_lang` on disk is `cross_sdk_placement_e2e_test.exs`.

  Both runtimes run this drill; which one is `FLEZHA_E2E_RUNTIME`. Tagged
  `:system` — boots a real subprocess. Run via:

      mix test --include system test/system/durable_frame_e2e_test.exs
  """

  use FlezhaTest.SystemCase, capability: :state_persistence

  import ExUnit.CaptureLog

  alias Flezha.Relay.Builder
  alias Flezha.Runner.FleetManager
  alias Flezha.State.Frame
  alias Flezha.Service.RelayManager
  alias FlezhaTest.Helper.RelayTestHelper
  alias Flezha.State.CellLog
  alias Flezha.State.Restore
  alias Flezha.State.TestHelpers
  alias FlezhaTest.Helper.NodeTestHelper
  alias FlezhaTest.Helper.Telemetry

  @namespace "durable_frame_e2e"
  @factory "store_input"
  @tasklet "store_input_tasklet"

  setup do
    on_exit(fn ->
      try do
        RelayManager.stop_all_relays(@namespace)
      catch
        _, _ -> :ok
      end

      try do
        FleetManager.stop_namespace(@namespace)
      catch
        _, _ -> :ok
      end
    end)

    :ok
  end

  @tag timeout: 300_000
  test "the frame a runner writes is the frame every reader folds" do
    cell_id = drive_cell(10)

    # Row: clean. The byte walk over the Cell's records and the log's own fold
    # over the same Cell, which is the substitutability the seam exists to make
    # testable.
    bytes = TestHelpers.records!(cell_id)

    assert {:ok, from_bytes} =
             Frame.fold_bytes(bytes, {:payload, inspect(cell_id)}, [], &collect/2)

    assert {:ok, from_log} =
             CellLog.fold(cell_id, [], fn {seq, header, body}, acc ->
               {:cont, [{seq, header, body} | acc]}
             end)

    assert from_bytes != [], "the runner wrote no records"
    assert Enum.reverse(from_bytes) == Enum.reverse(from_log)

    seqs = from_bytes |> Enum.map(&elem(&1, 0)) |> Enum.reverse()
    assert seqs == Enum.sort(seqs), "the records are not in seq order in the log"
    assert seqs == Enum.uniq(seqs), "a seq was written twice"

    # The record-before-output rule: `flz.seq` is the causal link, so the
    # assertion is on the sequence, never on arrival order
    # (`pin-change-before-output-ordering`).
    assert hd(seqs) == 0, "the first durable record is not seq 0"

    # Every header in the log decodes through the one header decoder, and every
    # one of them names an allocated language.
    for {_seq, header, _body} <- from_bytes do
      assert {:ok, decoded} = Frame.decode_header(header)
      assert Frame.sdk_lang_name(decoded.sdk_lang) != "unallocated"
    end

    assert {:ok, payload} = Restore.payload(cell_id, :latest)
    assert byte_size(payload.change_log_bytes) > 0
    assert payload.terminal_seq == List.last(seqs)
  end

  @tag timeout: 300_000
  test "a corrupt record is refused, with its bytes left in the log" do
    cell_id = drive_cell(10)

    {:ok, records} =
      CellLog.fold(cell_id, [], fn {seq, header, body}, acc ->
        {:cont, [Frame.encode_record(seq, header, body) | acc]}
      end)

    assert length(records) >= 4, "the drill needs several records to corrupt a middle one"

    # The stop deletes the Cell's state; everything after it is the test's own.
    :ok = RelayManager.stop_all_relays(@namespace)
    TestHelpers.put_records(cell_id, records |> Enum.reverse() |> IO.iodata_to_binary())

    # One flipped bit in a MIDDLE record's body: the framing still locates every
    # record after it, so the Cell cannot be passed off as one that ended there.
    middle = Enum.at(Enum.reverse(records), div(length(records), 2))
    TestHelpers.corrupt_logged(cell_id, middle)
    tail = CellLog.tail(cell_id)

    Telemetry.capture([:flezha, :state, :record_frame, :refused],
      as: :refused
    )

    log =
      capture_log(fn ->
        assert {:error, reason} = Restore.payload(cell_id, :latest)
        assert reason =~ "durable record refused (crc_mismatch)"
        assert reason =~ inspect(cell_id)
      end)

    assert log =~ ~r/record_frame_refused .*reason=crc_mismatch/
    assert_receive {:refused, %{count: 1}, %{reason: :crc_mismatch}}, 5_000

    # The bytes are still there: a refusal leaves the log alone, which is the
    # whole difference between refusing and repairing.
    assert CellLog.tail(cell_id) == tail
  end

  defp collect({seq, header, body, _raw}, acc), do: {:cont, [{seq, header, body} | acc]}

  # Boot a runner, register a changeful relay, push `n` inputs and wait for
  # its Cell to hold all `n` records, so no reader races the writer's appends.
  defp drive_cell(n) do
    {port, ce_id} = NodeTestHelper.start_runner_port(@namespace)
    on_exit(fn -> NodeTestHelper.ensure_port_dead(port) end)

    relay_id = "durable_frame_e2e_#{System.unique_integer([:positive])}"
    cell_id = {relay_id, @tasklet, ""}

    builder = %Builder{
      id: relay_id,
      factory_id: @factory,
      init_values: %{}
    }

    assert {:ok, info} = RelayManager.start_relay(@namespace, builder)
    assert info.runner_id == ce_id

    for i <- 1..n do
      RelayTestHelper.cast_io(relay_id, @namespace, "line-#{i}-#{relay_id}", %{
        "input_type" => "2"
      })
    end

    assert NodeTestHelper.wait_until(
             fn -> length(TestHelpers.cell_seqs(cell_id)) == n end,
             10_000
           ),
           "the Cell never held all #{n} records"

    cell_id
  end
end
