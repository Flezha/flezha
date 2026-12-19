defmodule FlezhaTest.Helper.CompactionAssertions do
  @moduledoc """
  Shared observable-durable-state helpers for the compaction e2e tests
  (`test/system/compaction_e2e_test.exs`, any SDK runtime):
  measure a Cell's on-disk WAL bytes and snapshot files, and wait for the
  compaction outcome (a snapshot file appears, the WAL shrinks). Runtime-agnostic
  — the controller-side durable state is identical whichever SDK ships the frame.

  Waits reuse `NodeTestHelper.wait_until/2` (the shared e2e poll loop);
  port teardown is `NodeTestHelper.ensure_port_dead/1`.
  """

  alias Flezha.State.{CellLog, Paths}
  alias FlezhaTest.Helper.NodeTestHelper

  @doc "The bytes the Cell's live records span in the shared log."
  def wal_bytes(cell_id), do: CellLog.bytes(cell_id)

  @doc "The Cell's snapshot files as `{seq, path}` (empty when none written)."
  def snapshot_files(cell_id), do: Paths.snapshot_paths(cell_id)

  @doc "Wait until the Cell's WAL holds bytes, returning them; `0` on timeout."
  def wait_for_wal_bytes(cell_id, timeout_ms) do
    NodeTestHelper.wait_until(
      fn ->
        bytes = wal_bytes(cell_id)
        if bytes > 0, do: bytes, else: false
      end,
      timeout_ms
    ) || 0
  end

  @doc "Wait until a snapshot file exists; `false` on timeout."
  def wait_for_snapshot_file(cell_id, timeout_ms) do
    NodeTestHelper.wait_until(fn -> snapshot_files(cell_id) != [] end, timeout_ms) || false
  end

  @doc "Wait until the WAL is smaller than `before`, returning the size; the last measured size on timeout."
  def wait_for_wal_shrink(cell_id, before, timeout_ms) do
    NodeTestHelper.wait_until(
      fn ->
        bytes = wal_bytes(cell_id)
        if bytes < before, do: bytes, else: false
      end,
      timeout_ms
    ) || wal_bytes(cell_id)
  end
end
