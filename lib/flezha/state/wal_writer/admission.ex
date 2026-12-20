defmodule Flezha.State.WalWriter.Admission do
  @moduledoc """
  What the writer lets in, and what it tells the sender about it.

  Five decisions over one writer struct: the hard in-memory bound and the shed
  that answers it, the soft-watermark back-pressure signal, the per-session
  credit attribution a durable drain releases, the header index a keyed append
  is answered from as a duplicate, and the bounds themselves, resolved once at
  boot. A shed is the last resort — a conformant
  credit-speaking sender can never reach it, so one is a protocol anomaly
  rather than back-pressure. It also settles a sync (`synced/2`): the credit it
  drains and the callers it answers.
  """

  require Logger

  alias Flezha.Config

  alias Flezha.Config.Durations
  alias Flezha.Convergence.Facts
  alias Flezha.State.{CellLog, Commands, Metrics, PersistenceResolver}
  alias Flezha.State.Replica.Sender
  alias Flezha.State.WalWriter.{RemoteGate, Settlement, State}

  @reservoir_capacity 1024

  # ---------- Hard bound (shed) ----------

  # Last-resort safety net above the soft watermark: cooperative SDKs throttle on
  # `CellMailboxStatus` first; only a slow disk or a non-cooperating SDK
  # reaches here.
  #
  # The un-fsynced byte bound always applies. The mailbox-depth cap applies only
  # to an un-credited stream, where nothing else stops a cast flood: it counts
  # MESSAGES while credit counts BYTES, so on a credit-speaking stream it fires
  # far below the window it is meant to backstop — at 128-byte Changes, 5_000
  # messages is ~0.6 MB against a 16 MB window, shedding a conformant sender's
  # Changes 25x early. Credit already bounds mailbox + un-fsynced bytes to the
  # window (the channel debits at admit, before the cast).
  def over_hard_bound?(state) do
    state.pending_bytes >= state.limits.hard_watermark or
      (not state.credit_active? and message_queue_len() >= state.limits.pending_msg_cap)
  end

  defp message_queue_len() do
    case Process.info(self(), :message_queue_len) do
      {:message_queue_len, n} -> n
      nil -> 0
    end
  end

  # A seq gap is one latched fact per episode: the first gap declares
  # `{:seq_gap, cell_id}` to the convergence loop, which plans the resync on
  # its own table; every further gap until the next contiguous append rides
  # the open episode. Shared by the three gap-driven triggers — a gap, a shed,
  # and a cold-takeover baseline pull — so a sustained flood declares once.
  @spec open_gap(State.t(), binary(), atom()) :: State.t()
  def open_gap(%{gap_open?: true} = state, _runner_id, _trigger), do: state

  def open_gap(state, runner_id, trigger) do
    Facts.declare({:seq_gap, state.cell_id, %{runner_id: runner_id, trigger: trigger}})
    %{state | gap_open?: true, owning_runner: state.owning_runner || runner_id}
  end

  # A contiguous append, the pulled baseline, or a bind's re-seat is the
  # evidence the gap healed: the episode ends, its counter-fact releases the
  # loop's ladder, and the next gap may declare at once.
  @spec close_gap(State.t()) :: State.t()
  def close_gap(%{gap_open?: false} = state), do: state

  def close_gap(state) do
    Facts.declare({:seq_gap_closed, state.cell_id, %{}})
    %{release_held(state) | gap_open?: false}
  end

  # The Change held for a pulled baseline, let go: never written, so its credit
  # confirms no marker.
  def release_held(%{held: {_record, credit}} = state) do
    release_credit(state, credit, :credit_released)
    %{state | held: nil}
  end

  def release_held(state), do: state

  # Drop the Change without writing; the resulting seq gap is declared so the
  # loop drives the resync handshake and the SDK (authoritative) re-sends. The
  # shed episode latches on the false->true transition, so a sustained flood
  # declares once; `append_async` clears it on any successful append.
  def shed(state, seq, runner_id) do
    Metrics.add(state.metrics, :wal_shed_total, 1)

    if state.shedding? do
      state
    else
      report_credit_shed(state, runner_id)
      emit_seq_gap(state.cell_id, state.last_persisted_seq + 1, seq)
      %{open_gap(state, runner_id, :shed) | shedding?: true}
    end
  end

  # A conformant credit-speaking sender can never reach the hard bound (the
  # stream ledger refuses the overrun first): a shed here is a protocol
  # anomaly, not back-pressure.
  defp report_credit_shed(%{credit_active?: true, cell_id: {rc, sh, pk}}, runner_id) do
    :telemetry.execute(
      [:flezha, :state, :credit_anomaly],
      %{count: 1},
      %{kind: :shed, relay: rc, tasklet: sh, key: pk, runner: runner_id}
    )
  end

  defp report_credit_shed(_state, _runner_id), do: :ok

  # ---------- Backpressure ----------

  def maybe_signal_backpressure(%{backpressured?: false} = state, pending)
      when pending >= state.limits.high_watermark do
    emit_backpressure(state, :full, pending)
    %{state | backpressured?: true}
  end

  def maybe_signal_backpressure(%{backpressured?: true} = state, pending)
      when pending <= state.limits.low_watermark do
    emit_backpressure(state, :open, pending)
    %{state | backpressured?: false}
  end

  def maybe_signal_backpressure(state, _), do: state

  # Emit the telemetry event AND ship the wire signal. The telemetry
  # event is for in-process observers (metrics, debug); the wire signal
  # routes through the producing Tasklet's `OverflowPolicy` machinery on
  # the SDK side. A credit-speaking session gets no wire signal: its
  # back-pressure is carried entirely by the credit ledger (the sender parks
  # on window exhaustion), so only the telemetry event is emitted.
  defp emit_backpressure(state, status, pending) do
    :telemetry.execute(
      [:flezha, :state, :wal, :backpressure],
      %{pending_bytes: pending},
      %{cell_id: state.cell_id, status: status}
    )

    # Routing needs the owning runner (`nil` until the first Change lands,
    # in which case there is no session to signal).
    with false <- state.credit_active?,
         {rc, sh, pk} <- state.cell_id,
         runner_id when is_binary(runner_id) <- state.owning_runner do
      _ =
        Commands.notify_cell_backpressure(
          {runner_id, rc, sh, pk},
          status
        )
    end

    :ok
  end

  # ---------- Drain attribution ----------

  # Accumulate a written record's wire bytes against the stream channel that
  # handed it over; reported back, naming this Cell, on the next durable drain
  # (fsync/truncate). The channel frees a credit session's debit with it and
  # confirms processed-prefix markers against it, so it is reported whether
  # or not the stream speaks credit (`session` is then `nil`).
  def track_credit(state, opts),
    do: %{state | credit_pending: add_credit(state.credit_pending, opts)}

  # `credit`, a `credit_pending` map, with one record's wire bytes added.
  def add_credit(credit, %{channel: ch, session: session, wire_size: n})
      when is_pid(ch) and n > 0,
      do: Map.update(credit, {ch, session}, n, &(&1 + n))

  def add_credit(credit, _), do: credit

  @doc """
  Owe `from` its `reply` once everything appended so far is synced: to the
  next sync while records wait for one, else to the newest sync asked, else at once.
  """
  def owe(%{pending_since_us: nil} = state, from, reply) do
    case :queue.out_r(state.syncing) do
      {{:value, batch}, rest} ->
        batch = %{batch | waiters: [{from, reply} | batch.waiters]}
        %{state | syncing: :queue.in(batch, rest)}

      {:empty, _} ->
        GenServer.reply(from, reply)
        state
    end
  end

  def owe(state, from, reply), do: %{state | sync_waiters: [{from, reply} | state.sync_waiters]}

  @doc """
  Whether the writer took no Change for `state_writer_idle_ms` and owes
  nothing: no record, reply, output or message waits on it.
  """
  def idle?(state) do
    State.now_ms() - state.last_change_seen_at >= Durations.get(:state_writer_idle_ms) and
      state.pending_since_us == nil and :queue.is_empty(state.syncing) and
      state.sync_waiters == [] and state.durable_waiters == [] and state.held == nil and
      not state.gap_open? and state.refusal == nil and state.disk_refused == nil and
      :queue.is_empty(state.pending_outbox) and :queue.is_empty(state.outbox_inflight) and
      state.outbox_awaiting == %{} and RemoteGate.idle?(state) and
      message_queue_len() == 0
  end

  @doc """
  `header => seq` for every record in the log, built once per writer lifetime
  by the first keyed append. The log is the set a keyed log dedups against: a
  prefix cut trims it, a rewind drops it for a rebuild.
  """
  def ensure_header_index(%{header_index: nil} = state) do
    # The boot read this Cell's tail before any append reached it, so a
    # refused record here is impossible, not a case.
    {:ok, index} =
      CellLog.fold(state.cell_id, %{}, fn {seq, header, _}, acc ->
        {:cont, Map.put(acc, header, seq)}
      end)

    %{state | header_index: index}
  end

  def ensure_header_index(state), do: state

  def note_header(%{header_index: nil} = state, _header, _seq), do: state

  def note_header(state, header, seq),
    do: %{state | header_index: Map.put(state.header_index, header, seq)}

  def trim_header_index(%{header_index: nil} = state, _seq), do: state

  def trim_header_index(state, seq),
    do: %{state | header_index: Map.reject(state.header_index, fn {_, s} -> s <= seq end)}

  @doc "Move the credit of the batches asked of the stripe back to the credit pending."
  @spec unsynced_credit(State.t()) :: State.t()
  def unsynced_credit(state) do
    credit =
      :queue.fold(
        &Map.merge(&2, &1.credit, fn _k, a, b -> a + b end),
        state.credit_pending,
        state.syncing
      )

    %{state | credit_pending: credit, syncing: :queue.new()}
  end

  @doc "What waits for a sync, moved into the batch (`t:State.batch/0`) just asked of the stripe."
  def asked_sync(state) do
    asked = :queue.fold(fn batch, sum -> sum + batch.bytes end, 0, state.syncing)

    batch = %{
      seq: state.last_persisted_seq,
      bytes: state.pending_bytes - asked,
      credit: state.credit_pending,
      waiters: state.sync_waiters,
      since: state.pending_since_us,
      t0: System.monotonic_time(:microsecond),
      length: Metrics.get(state.metrics, :wal_size_bytes),
      published_as: state.published_as
    }

    %{
      state
      | syncing: :queue.in(batch, state.syncing),
        credit_pending: %{},
        sync_waiters: [],
        pending_since_us: nil
    }
  end

  @doc """
  The stripe synced `batch`: settle it as a sync of everything appended before
  it was asked, the records appended since staying owed. A rewind since may
  have dropped part of it. The synced length is published to the replica
  sender last, so no acknowledgement waits on it.
  """
  def synced(state, batch) do
    t1 = System.monotonic_time(:microsecond)
    Metrics.add(state.metrics, :fsync_total, 1)

    {p99_ms, reservoir} =
      record_latency_sample(state.metrics, state.latency_reservoir, div(t1 - batch.t0, 1000))

    Metrics.put(state.metrics, :flush_latency_ms_p99, p99_ms)
    Metrics.put(state.metrics, :fsync_durability_lag_ms, fsync_lag_ms(batch.since, t1))

    seq = min(batch.seq, state.last_persisted_seq)
    pending = max(state.pending_bytes - batch.bytes, 0)

    live =
      Map.take(state, [:last_persisted_seq, :credit_pending, :sync_waiters, :pending_since_us])

    # Durable drain: report the synced wire bytes back to each owning stream's
    # ledger, the only point that mints credit for written records, and
    # dispatch the gated `:on_output` flush; behind the remote gate, once the
    # ship lands. The dedup file advances once per batch, never per record.
    %{
      state
      | last_persisted_seq: seq,
        credit_pending: batch.credit,
        sync_waiters: batch.waiters,
        pending_bytes: 0,
        pending_since_us: nil,
        latency_reservoir: reservoir
    }
    |> disk_back(live.last_persisted_seq)
    |> RemoteGate.synced()
    |> Settlement.persist_dedup()
    |> reply_synced()
    |> Map.merge(live)
    |> Map.merge(%{synced_seq: max(state.synced_seq, seq), pending_bytes: pending})
    |> maybe_signal_backpressure(pending)
    |> publish(batch)
  end

  # A batch asked before a cut or a rewind names bytes the Cell no longer holds.
  defp publish(%{published_as: name} = state, %{published_as: name} = batch) do
    Sender.publish({:cell, state.cell_id}, batch.length, name)
    state
  end

  defp publish(state, _batch), do: state

  # A sync with a record appended since the log refused one ends the episode.
  defp disk_back(%{disk_refused: refused, last_persisted_seq: last} = state, seq)
       when refused != nil and seq == last do
    Logger.warning("[wal] cell=#{inspect(state.cell_id)}: the disk takes writes again")
    %{state | disk_refused: nil}
  end

  defp disk_back(state, _seq), do: state

  # Everything appended is durable: answer the batched appends, oldest first,
  # and every caller waiting on a record the sync covered.
  def reply_synced(state) do
    state.sync_waiters
    |> Enum.reverse()
    |> Enum.each(fn {from, reply} -> GenServer.reply(from, reply) end)

    {due, waiting} =
      Enum.split_with(state.durable_waiters, fn {_from, seq} ->
        seq <= state.last_persisted_seq
      end)

    Enum.each(due, fn {from, seq} -> GenServer.reply(from, {:ok, seq}) end)
    %{state | sync_waiters: [], durable_waiters: waiting}
  end

  # A Change that will never occupy the un-fsynced buffer (dedup drop, gap
  # rejection, shed): it is drained at once; one never written, released.
  def release_credit(state, opts, tag \\ :credit_drained),
    do: drain_credit(state.cell_id, add_credit(%{}, opts), tag)

  def flush_credit_pending(%{credit_pending: cp} = state, _tag) when map_size(cp) == 0, do: state

  def flush_credit_pending(state, tag) do
    drain_credit(state.cell_id, state.credit_pending, tag)
    %{state | credit_pending: %{}}
  end

  # Report `credit`, a `credit_pending` map, to each stream it names: drained
  # frees the debit and counts toward the stream's processed-prefix markers;
  # released frees the debit only, for bytes no drain will ever make durable
  # where they must be.
  def drain_credit(cell_id, credit, tag \\ :credit_drained)
      when tag in [:credit_drained, :credit_released] do
    Enum.each(credit, fn {{ch, session}, bytes} -> send(ch, {tag, session, bytes, cell_id}) end)
  end

  def emit_seq_gap({rc, sh, pk}, expected, got) do
    :telemetry.execute(
      [:flezha, :state, :seq_gap],
      %{expected: expected, got: got},
      %{relay: rc, tasklet: sh, key: pk}
    )
  end

  defp fsync_lag_ms(nil, _now_us), do: 0
  defp fsync_lag_ms(pending_since_us, now_us), do: div(max(now_us - pending_since_us, 0), 1000)

  def record_latency_sample(_metrics, reservoir, sample_ms) do
    capped =
      if :queue.len(reservoir) >= @reservoir_capacity do
        {_, q} = :queue.out(reservoir)
        q
      else
        reservoir
      end

    new_reservoir = :queue.in(sample_ms, capped)
    {p99(new_reservoir), new_reservoir}
  end

  defp p99(reservoir) do
    list = :queue.to_list(reservoir)

    case length(list) do
      0 ->
        0

      n ->
        sorted = Enum.sort(list)
        idx = max(0, ceil(n * 0.99) - 1)
        Enum.at(sorted, idx, 0)
    end
  end

  # Resolved once at `init/1`. The hard bound sits strictly above the soft
  # watermark (default 4x) so cooperative back-pressure takes effect before
  # anything is shed; the mailbox-depth cap backstops an un-credited stream,
  # where a cast flood grows the mailbox even when each record is small;
  # `outbox_inflight_max` is how many effect records may be inside the plugin
  # chain unconfirmed before the flush stops handing over more (the durable
  # entries keep queueing behind it, only the flush waits); and
  # `outbox_resettle_ms` is how long a dispatched entry may go without its chain
  # run reporting back before it is re-dispatched — long enough that a merely
  # backlogged Overwatch is not duplicated into, and a re-dispatch is safe
  # either way.
  @spec limits() :: State.limits()
  def limits() do
    high = PersistenceResolver.wal_high_watermark_bytes()

    %{
      high_watermark: high,
      low_watermark: Config.get(:wal_low_watermark_bytes),
      hard_watermark: Config.get(:wal_hard_watermark_bytes),
      pending_msg_cap: Config.get(:wal_pending_msg_cap),
      outbox_inflight_max: Config.get(:outbox_inflight_max),
      outbox_resettle_ms: Durations.get(:outbox_resettle_ms)
    }
  end
end
