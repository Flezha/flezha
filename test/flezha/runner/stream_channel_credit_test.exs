defmodule FlezhaTest.Runner.StreamChannelCreditTest do
  @moduledoc """
  Credit-grant flow control on the runner→controller state stream:
  negotiation (offer/ack/nack/kill-switch), per-stream byte ledger,
  fsync-minted watermark-batched grants, overrun shedding, reconnect
  reset, and per-Cell receiver isolation.
  """

  # async: false: writes Application env; Mimic global mode; Mimic stubs.

  use FlezhaTest.Case, fixtures: [:tmp_app_data, :env], async: false

  import FlezhaTest.Helper.MessageTestHelper, only: [become_loop: 0]
  use Mimic
  import FlezhaTest.Helper.MimicGlobal

  import FlezhaTest.Helper.CreditTestHelper
  import FlezhaTest.Helper.NodeTestHelper, only: [wait_until: 2]

  alias Flezha.Identificator
  alias Flezha.Runner.StreamChannel
  alias Flezha.State.CreditLedger
  alias Flezha.State.Metrics
  alias Flezha.State.TestHelpers
  alias Flezha.State.WalWriter
  alias FlezhaTest.Helper.NodeTestHelper

  setup :set_mimic_global_until_exit

  # Stub SDK control unit: answers the controller's CreditWindowInit offer
  # the way a credit-speaking (:ack, or `{:ack, bytes}` naming what it shipped
  # before arming), broken (:wrong_session) or pre-credit (:no_reply) SDK would.
  defmodule StubControlUnit do
    use GenServer

    def start_link({name, mode, notify}),
      do: GenServer.start_link(__MODULE__, {mode, notify}, name: name)

    @impl true
    def init(state), do: {:ok, state}

    @impl true
    def handle_call(
          {:send_control, {:credit_window_init, init}, _want_metadata},
          _from,
          {mode, notify} = state
        ) do
      send(notify, {:init_offered, init})

      case mode do
        :no_reply ->
          {:reply, {:error, :timeout}, state}

        mode ->
          {session, unmetered} =
            case mode do
              :ack -> {init.stream_id, 0}
              {:ack, bytes} -> {init.stream_id, bytes}
              :wrong_session -> {"stale-session", 0}
            end

          ack = %RunnerCommands.CreditWindowAck{stream_id: session, unmetered_bytes: unmetered}
          {:ok, iodata, _} = Protox.encode(ack)
          {:reply, {:ok, IO.iodata_to_binary(iodata)}, state}
      end
    end
  end

  setup do
    # Keep fsync under test control: the real batcher never learns about the
    # writers, so credit is minted only by explicit WalWriter.fsync/1 calls.
    stub(Flezha.State.FsyncBatcher, :mark_dirty, fn _cell_id -> :ok end)

    # Capture every controller→SDK async control send (grants, mailbox status).
    test_pid = self()

    stub(Flezha.Runner.ControlChannel, :send_control_async, fn runner_id, command ->
      send(test_pid, {:ctl_async, runner_id, command})
      :ok
    end)

    on_exit(&TestHelpers.reset_all_cells/0)

    uniq = System.unique_integer([:positive])
    runner_id = "credit_exec_#{uniq}"
    class = "credit_class_#{uniq}"
    name = :"sc_credit_#{uniq}"

    {:ok, channel} = StreamChannel.start_link({"_system", runner_id, name, :secondary})
    on_exit(fn -> NodeTestHelper.ensure_stopped(channel) end)

    %{channel: channel, runner_id: runner_id, class: class, name: name}
  end

  defp start_stub_control_unit(runner_id, mode) do
    name = Identificator.control_unit(runner_id)
    {:ok, pid} = StubControlUnit.start_link({name, mode, self()})
    on_exit(fn -> NodeTestHelper.ensure_stopped(pid) end)
    pid
  end

  defp push_frame(channel, frame) do
    send(channel, {:flz_data, :ref, "cell_state_change", frame, %{}})
    # Flush through the channel's mailbox.
    _ = GenServer.call(channel, :stream_ref_status)
    :ok
  end

  defp await(fun, timeout_ms \\ 2_000) do
    assert wait_until(fun, timeout_ms), "condition not met within #{timeout_ms}ms"
  end

  defp writer_pid(cell_id), do: wait_for_writer(cell_id, 2_000)

  defp handshake_trigger(ctx), do: state_change_frame(ctx.class, "k1", 0, "handshake-trigger")

  defp establish_credit(ctx, mode \\ :ack) do
    start_stub_control_unit(ctx.runner_id, mode)
    :ok = push_frame(ctx.channel, handshake_trigger(ctx))
    assert_receive {:init_offered, init}, 2_000
    await(fn -> counter(ctx.runner_id, ctx.name, :credit_active) == 1 end)
    init
  end

  describe "negotiation (1.2)" do
    test "ack marks the session credit-speaking and the window is the WAL soft watermark",
         ctx do
      Application.put_env(:flezha, :wal_high_watermark_bytes, 4_096)

      init = establish_credit(ctx)
      assert init.window_bytes == 4_096
      assert :sys.get_state(ctx.channel).credit.low == 2_048
      assert counters_row(ctx.runner_id, ctx.name).credit_ledger_level == 4_096
    end

    test "window defaults to wal_high_watermark_bytes", ctx do
      init = establish_credit(ctx)
      assert init.window_bytes == 16 * 1024 * 1024
    end

    test "no ack (pre-credit SDK) pins the session to the legacy path", ctx do
      start_stub_control_unit(ctx.runner_id, :no_reply)

      :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k1", 0, "one"))
      assert_receive {:init_offered, _init}, 2_000

      # The frame itself flowed to the WAL un-metered.
      writer = writer_pid({ctx.class, "op1", "k1"})
      await(fn -> WalWriter.last_persisted_seq(writer) == 0 end)

      # Follow-up frames do not re-offer and stay legacy.
      :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k1", 1, "two"))
      refute_receive {:init_offered, _}, 100
      assert counters_row(ctx.runner_id, ctx.name).credit_active == 0
      await(fn -> WalWriter.last_persisted_seq(writer) == 1 end)
    end

    test "a session-mismatched ack is treated as a nack", ctx do
      start_stub_control_unit(ctx.runner_id, :wrong_session)

      :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k1", 0, "one"))
      assert_receive {:init_offered, _init}, 2_000

      writer = writer_pid({ctx.class, "op1", "k1"})
      await(fn -> WalWriter.last_persisted_seq(writer) == 0 end)
      assert counters_row(ctx.runner_id, ctx.name).credit_active == 0
    end

    test "kill switch disables the offer entirely", ctx do
      Application.put_env(:flezha, :credit_flow_control_enabled, false)
      start_stub_control_unit(ctx.runner_id, :ack)

      :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k1", 0, "one"))

      writer = writer_pid({ctx.class, "op1", "k1"})
      await(fn -> WalWriter.last_persisted_seq(writer) == 0 end)
      refute_receive {:init_offered, _}, 100
      assert counters_row(ctx.runner_id, ctx.name).credit_active == 0
    end
  end

  describe "ledger, fsync-minted batched grants (2.1–2.3)" do
    test "receipt debits the ledger; fsync mints ONE batched grant; stalled fsync mints nothing",
         ctx do
      establish_credit(ctx)

      # The handshake trigger frame consumed seq 0 (un-metered); metered
      # frames continue contiguously from 1.
      f1 = state_change_frame(ctx.class, "k1", 1, String.duplicate("a", 100))
      f2 = state_change_frame(ctx.class, "k1", 2, String.duplicate("b", 100))
      f3 = state_change_frame(ctx.class, "k1", 3, String.duplicate("c", 100))
      total = byte_size(f1) + byte_size(f2) + byte_size(f3)

      :ok = push_frame(ctx.channel, f1)
      :ok = push_frame(ctx.channel, f2)
      :ok = push_frame(ctx.channel, f3)

      writer = writer_pid({ctx.class, "op1", "k1"})
      await(fn -> WalWriter.last_persisted_seq(writer) == 3 end)

      # Ledger debited by the wire size of every frame.
      row = counters_row(ctx.runner_id, ctx.name)
      assert row.credit_ledger_level == 16 * 1024 * 1024 - total

      # Stalled fsync (the batcher is stubbed out): nothing is minted.
      _ = GenServer.call(ctx.channel, :stream_ref_status)
      refute_received {:ctl_async, _, {:credit_grant, _}}

      # One explicit fsync covering all three records mints exactly ONE
      # batched grant for the full freed byte count — never per record.
      :ok = WalWriter.fsync(writer)

      assert_receive {:ctl_async, runner_id,
                      {:credit_grant, %RunnerCommands.CreditGrant{bytes: bytes}}},
                     2_000

      assert runner_id == ctx.runner_id
      assert bytes == total
      _ = GenServer.call(ctx.channel, :stream_ref_status)
      refute_received {:ctl_async, _, {:credit_grant, _}}

      await(fn ->
        counter(ctx.runner_id, ctx.name, :credit_ledger_level) == 16 * 1024 * 1024
      end)
    end

    test "a conformant sender staying inside the window never sheds", ctx do
      Application.put_env(:flezha, :wal_high_watermark_bytes, 2_048)
      establish_credit(ctx)

      writer = writer_pid({ctx.class, "op1", "k1"})

      # 20 frames of ~170B against a 2 KiB window, draining (fsync) every
      # 5 frames — the way a sender honouring its grants behaves.
      for batch <- 0..3 do
        for i <- 1..5 do
          seq = batch * 5 + i

          :ok =
            push_frame(
              ctx.channel,
              state_change_frame(ctx.class, "k1", seq, String.duplicate("x", 100))
            )
        end

        await(fn -> WalWriter.last_persisted_seq(writer) == batch * 5 + 5 end)
        :ok = WalWriter.fsync(writer)
        assert_receive {:ctl_async, _, {:credit_grant, _}}, 2_000
      end

      row = counters_row(ctx.runner_id, ctx.name)
      assert row.credit_overrun_total == 0

      metrics = Metrics.for_cell({ctx.class, "op1", "k1"})
      assert Metrics.get(metrics, :wal_shed_total) == 0
      assert WalWriter.last_persisted_seq(writer) == 20
    end
  end

  describe "frames the sender shipped before it armed" do
    # fails when: the controller debits frames the runner sent before adopting
    # the window, so the runner's credit runs ahead of the ledger and a
    # conformant sender is shed as an overrun.
    test "arrive after the ack un-debited, and the ledger counts from the next frame", ctx do
      Application.put_env(:flezha, :wal_high_watermark_bytes, 200)

      f1 = state_change_frame(ctx.class, "k1", 1, String.duplicate("a", 150))
      f2 = state_change_frame(ctx.class, "k1", 2, String.duplicate("b", 150))
      f3 = state_change_frame(ctx.class, "k1", 3, String.duplicate("c", 150))
      shipped = byte_size(handshake_trigger(ctx)) + byte_size(f1) + byte_size(f2)

      establish_credit(ctx, {:ack, shipped})
      :ok = push_frame(ctx.channel, f1)
      :ok = push_frame(ctx.channel, f2)
      assert counters_row(ctx.runner_id, ctx.name).credit_overrun_total == 0

      writer = writer_pid({ctx.class, "op1", "k1"})
      await(fn -> WalWriter.last_persisted_seq(writer) == 2 end)
      assert %CreditLedger{debited: 0} = :sys.get_state(ctx.channel).credit

      :ok = push_frame(ctx.channel, f3)
      f3_size = byte_size(f3)
      assert %{debited: ^f3_size} = :sys.get_state(ctx.channel).credit
    end
  end

  describe "overrun is a counted anomaly (2.5)" do
    test "a frame past the exhausted ledger is shed, counted, and its gap declared for repair",
         ctx do
      Application.put_env(:flezha, :wal_high_watermark_bytes, 200)
      become_loop()

      anomaly =
        :telemetry_test.attach_event_handlers(self(), [[:flezha, :state, :credit_anomaly]])

      on_exit(fn -> :telemetry.detach(anomaly) end)

      establish_credit(ctx)

      f1 = state_change_frame(ctx.class, "k1", 1, String.duplicate("a", 150))
      f2 = state_change_frame(ctx.class, "k1", 2, String.duplicate("b", 150))
      f3 = state_change_frame(ctx.class, "k1", 3, String.duplicate("c", 150))

      # f1: un_fsynced == 0, admitted even though it exceeds the tiny window
      # (single-frame overshoot). f2: overrun — shed at the ledger.
      :ok = push_frame(ctx.channel, f1)
      :ok = push_frame(ctx.channel, f2)

      writer = writer_pid({ctx.class, "op1", "k1"})
      await(fn -> WalWriter.last_persisted_seq(writer) == 1 end)
      assert counters_row(ctx.runner_id, ctx.name).credit_overrun_total == 1
      assert_receive {[:flezha, :state, :credit_anomaly], ^anomaly, _, %{kind: :overrun}}, 2_000

      # The shed left a gap; the next admitted frame drives the existing
      # resync repair. Mint credit first so f3 is admitted.
      :ok = WalWriter.fsync(writer)
      assert_receive {:ctl_async, _, {:credit_grant, _}}, 2_000
      :ok = push_frame(ctx.channel, f3)

      assert_receive {:declare, :seq_gap, {_, _, "k1"}, %{trigger: :seq_gap}}, 2_000
      assert WalWriter.last_persisted_seq(writer) == 1
    end
  end

  describe "reconnect resets the ledger (2.6)" do
    test "re-attach re-runs the handshake with a fresh session; stale drains and grants are void",
         ctx do
      init1 = establish_credit(ctx)

      # Debit something under session 1.
      :ok =
        push_frame(
          ctx.channel,
          state_change_frame(ctx.class, "k1", 1, String.duplicate("a", 100))
        )

      # Connection loss voids the session.
      :ok = GenServer.call(ctx.channel, {:bind, :ref})
      send(ctx.channel, {:flz_closed, :ref, :eof})
      _ = GenServer.call(ctx.channel, :stream_ref_status)
      assert counters_row(ctx.runner_id, ctx.name).credit_active == 0

      # Next frame after re-attach re-offers with a NEW session id.
      :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k1", 2, "post-reconnect"))
      assert_receive {:init_offered, init2}, 2_000
      assert init2.stream_id != init1.stream_id
      await(fn -> counter(ctx.runner_id, ctx.name, :credit_active) == 1 end)

      level = counters_row(ctx.runner_id, ctx.name).credit_ledger_level

      # A drain report tagged with the dead session (a grant-in-flight
      # equivalent) must not mint anything on the new ledger.
      send(ctx.channel, {:credit_drained, init1.stream_id, 999_999, {ctx.class, "t", "k1"}})
      _ = GenServer.call(ctx.channel, :stream_ref_status)

      refute_received {:ctl_async, _, {:credit_grant, _}}
      assert counters_row(ctx.runner_id, ctx.name).credit_ledger_level == level
    end
  end

  describe "per-Cell receiver queues (3.1)" do
    test "a slow Cell cannot stall a healthy sibling on the same stream", ctx do
      establish_credit(ctx)

      # k1's writer already exists from the handshake trigger frame (seq 0);
      # materialize k2's.
      :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k2", 0, "k2-seed"))
      k1_writer = writer_pid({ctx.class, "op1", "k1"})
      k2_writer = writer_pid({ctx.class, "op1", "k2"})
      await(fn -> WalWriter.last_persisted_seq(k1_writer) == 0 end)
      await(fn -> WalWriter.last_persisted_seq(k2_writer) == 0 end)

      # k1's WAL drains slowly (suspended writer); its appends queue in its
      # own mailbox.
      :ok = :sys.suspend(k1_writer)

      for seq <- 1..5 do
        :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k1", seq, "slow"))
        :ok = push_frame(ctx.channel, state_change_frame(ctx.class, "k2", seq, "healthy"))
      end

      # k2 keeps appending while k1 is wedged.
      await(fn -> WalWriter.last_persisted_seq(k2_writer) == 5 end)
      assert WalWriter.last_persisted_seq(k2_writer) == 5

      # k1 catches up from its queue once its WAL recovers.
      :ok = :sys.resume(k1_writer)
      await(fn -> WalWriter.last_persisted_seq(k1_writer) == 5 end)
    end
  end
end
