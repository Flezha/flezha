defmodule Flezha.State.CellLogTest do
  @moduledoc """
  The shared record log seen from Elixir: its reads against a per-Cell model
  across appends, cuts, rewinds, drops and reopens; the reclaim it runs on its
  timer; the one-time import of the `.wal` files an older build kept; and a
  controller killed with `kill -9` mid-load keeping every synced record.
  """
  # async: false: the log is node-global and follows the configured state root.
  use FlezhaTest.StateCase, async: false

  import FlezhaTest.Helper.NodeTestHelper, only: [claim_tmp_dir: 1, wait_until: 2]

  alias Flezha.State.{CellLog, Paths, TestHelpers, WalWriter}
  alias FlezhaTest.Helper.NodeTestHelper

  @cells for k <- 1..3, do: {"model_class", "task", "k#{k}"}

  describe "reads against a per-Cell model" do
    # fails when: a control entry, a reopen's scan or the index answers a read
    # with records the Cell no longer holds, or without ones it does.
    for seed <- 1..4 do
      test "seed #{seed}" do
        :rand.seed(:exsss, {unquote(seed), 17, 29})
        model = Map.new(@cells, &{&1, %{seqs: [], next: 0}})
        Enum.reduce(1..60, model, fn _step, model -> model |> step() |> tap(&check/1) end)
      end
    end
  end

  describe "the reclaim timer" do
    # fails when: the log's timer never reclaims, or deletes a segment before
    # its cold record is copied forward.
    test "copies a cold record forward and deletes the segment it sat in" do
      on_exit(TestHelpers.override_env(:state_log_reclaim_age_ms, 1))
      # Set before this test's root opens the log: 300 records of 4 KiB then
      # fill more than one segment.
      on_exit(TestHelpers.override_env(:state_log_segment_bytes, 1_048_576))
      cold = {"reclaim_class", "task", "cold"}
      busy = same_stripe(cold)
      TestHelpers.write_wal(cold, 0..0, "cold")
      # Found by its bytes: a stripe makes its spare segment ahead, so numbers
      # do not follow the order it writes them.
      assert first = Enum.find(segments(cold), &(File.read!(&1) =~ "cold-0"))

      # Past one segment, then all cut: the first segment holds only the cold record.
      for seqs <- Enum.chunk_every(0..299, 75) do
        frames = Enum.map_join(seqs, &TestHelpers.build_wal_record(&1, :binary.copy("b", 4096)))
        :ok = TestHelpers.append_records(busy, frames)
      end

      :ok = CellLog.cut(busy, 299)
      {:ok, _pos} = CellLog.sync_wait(CellLog.stripe_of(busy))

      send(CellLog, :reclaim)

      assert wait_until(fn -> first not in segments(cold) end, 5_000)
      assert TestHelpers.records!(cold) == TestHelpers.wal_records(0..0, "cold")
      refute CellLog.any?(busy)
    end
  end

  describe "the upgrade from per-Cell files" do
    # fails when: the boot leaves an older build's `.wal` unread, imports it
    # twice after a crash between its sync and its removal, or drops a journal.
    test "imports each `.wal` once, a crash before its removal included" do
      root = claim_tmp_dir("flezha_upgrade")
      on_exit(fn -> File.rm_rf!(root) end)
      on_exit(TestHelpers.override_env(:state_root, root))

      cell = {"upgrade_class", "task", "k1"}
      journal = Paths.journal_id("upgrade_steps")

      legacy = %{
        cell => TestHelpers.wal_records(0..2),
        journal => TestHelpers.wal_records(0..1, "entry")
      }

      Enum.each(legacy, fn {cell_id, records} -> write_legacy(cell_id, records) end)
      reopen()

      for {cell_id, records} <- legacy do
        assert TestHelpers.records!(cell_id) == records
        refute File.exists?(Paths.wal_path(cell_id))
      end

      # The crash: the records are synced into the log and the file is still there.
      write_legacy(cell, legacy[cell])
      reopen()

      assert TestHelpers.records!(cell) == legacy[cell]
      refute File.exists?(Paths.wal_path(cell))
    end
  end

  describe "a controller killed mid-load" do
    # fails when: a record its writer answered as synced is gone after the
    # controller's OS process is killed, or a Cell restarts with a hole.
    @tag :multi_node
    test "restarts with every Cell at or past its last synced seq" do
      Process.flag(:trap_exit, true)
      root = claim_tmp_dir("flezha_killed_controller")
      on_exit(fn -> File.rm_rf(root) end)
      {_pid, peer} = NodeTestHelper.start_peer_node(:killed, state_root: root)
      synced = :ets.new(:synced, [:public])
      cells = for k <- 1..64, do: {"killed_class", "task", "k#{k}"}

      for cell <- cells do
        {:ok, writer} = :erpc.call(peer, Flezha.State.Supervisor, :find_or_start, [cell])
        spawn(fn -> drive(writer, cell, 0, synced) end)
      end

      assert wait_until(fn -> Enum.all?(cells, &(synced_seq(synced, &1) >= 10)) end, 30_000)
      os_pid = :erpc.call(peer, :os, :getpid, [])
      {_, 0} = System.cmd("kill", ["-KILL", List.to_string(os_pid)])
      assert wait_until(fn -> peer not in Node.list() end, 10_000)

      {_pid, peer} = NodeTestHelper.start_peer_node(:restarted, state_root: root)

      for cell <- cells do
        seqs = :erpc.call(peer, TestHelpers, :cell_seqs, [cell])
        assert seqs == Enum.to_list(0..List.last(seqs))
        assert List.last(seqs) >= synced_seq(synced, cell)
      end
    end
  end

  # Appends and syncs one record at a time until the controller is gone.
  defp drive(writer, cell, seq, synced) do
    with :ok <- WalWriter.append(writer, seq, TestHelpers.stub_header(), "change"),
         :ok <- WalWriter.fsync(writer) do
      :ets.insert(synced, {cell, seq})
      drive(writer, cell, seq + 1, synced)
    end
  catch
    :exit, _controller_gone -> :ok
  end

  defp synced_seq(synced, cell) do
    case :ets.lookup(synced, cell) do
      [{_cell, seq}] -> seq
      [] -> -1
    end
  end

  defp step(model) do
    cell = Enum.random(@cells)
    %{seqs: seqs, next: next} = model[cell]

    cell_model =
      case :rand.uniform(10) do
        6 ->
          at = Enum.random(-1..next)
          :ok = CellLog.cut(cell, at)
          %{seqs: Enum.filter(seqs, &(&1 > at)), next: next}

        7 ->
          at = Enum.random(-1..next)
          :ok = CellLog.rewind(cell, at)
          %{seqs: Enum.filter(seqs, &(&1 <= at)), next: min(next, at + 1)}

        8 ->
          :ok = CellLog.drop(cell)
          %{seqs: [], next: next}

        9 ->
          reopen()
          model[cell]

        _append ->
          new = Enum.to_list(next..(next + :rand.uniform(4) - 1))
          :ok = TestHelpers.append_records(cell, TestHelpers.wal_records(new))
          %{seqs: seqs ++ new, next: List.last(new) + 1}
      end

    Map.put(model, cell, cell_model)
  end

  defp check(model) do
    for {cell, %{seqs: seqs}} <- model do
      from = Enum.random(-1..20)
      to = from + Enum.random(0..20)
      expected = TestHelpers.wal_records(Enum.filter(seqs, &(&1 in from..to)))

      assert CellLog.read(cell, from, to) == {:ok, expected}
      assert CellLog.read(cell) == {:ok, TestHelpers.wal_records(seqs)}

      case seqs do
        [] ->
          assert CellLog.tail(cell) == {:ok, nil}

        _ ->
          assert {:ok, {lo, hi, _bytes, _end}} = CellLog.tail(cell)
          assert {lo, hi} == {hd(seqs), List.last(seqs)}
      end
    end
  end

  # A restart: the log closes when the root moves away, and is opened, scanned
  # and sealed again when it comes back; the boot imports what an older build left.
  # What is not synced is not kept.
  defp reopen() do
    for stripe <- Enum.uniq(Enum.map(@cells, &CellLog.stripe_of/1)),
        do: {:ok, _} = CellLog.sync_wait(stripe)

    away = claim_tmp_dir("flezha_cell_log_away")
    back = TestHelpers.override_env(:state_root, away)
    _ = CellLog.cells()
    back.()
    :ignore = CellLog.Files.import_at_boot()
    File.rm_rf!(away)
  end

  # What an older build kept: imported at the next boot.
  defp write_legacy(cell_id, records) do
    File.mkdir_p!(Paths.state_dir(cell_id))
    File.write!(Paths.wal_path(cell_id), records)
  end

  defp same_stripe(cell_id) do
    stripe = CellLog.stripe_of(cell_id)

    1..100
    |> Enum.map(&{"reclaim_class", "task", "busy#{&1}"})
    |> Enum.find(&(CellLog.stripe_of(&1) == stripe))
  end

  defp segments(cell_id) do
    Path.join([
      Paths.state_root(),
      "_log",
      Integer.to_string(CellLog.stripe_of(cell_id)),
      "*.seg"
    ])
    |> Path.wildcard()
    |> Enum.sort()
  end
end
