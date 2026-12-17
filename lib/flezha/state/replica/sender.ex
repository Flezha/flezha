defmodule Flezha.State.Replica.Sender do
  @moduledoc """
  Streams the bytes this node's writers synced to each relay's replica, in the
  background (`Flezha.State.Replica`).

  The fsync tick hands over the writers it drained (`synced/1`). For each of
  their references, the bytes between what was sent and what is published as
  synced go to the relay's replica, one message per replica node per tick. A
  reference never sent to its current replica, rewritten since, or shorter
  than what was sent is pulled whole by the replica instead. Nothing waits on
  a replica: an unreachable one costs an offset per reference, kept until it
  is reachable, and its lag (`Replica.lag/0`) grows until it confirms.

  The tick runs before the syncs it starts, so each tick's references are read
  again one tick later; otherwise the last sync of a burst would wait for the
  next write. A sweep every `replica_sweep_ms` covers the references of every
  persistent relay running here, so one quiet since a placement change or
  since this sender started is replicated too, and reports the lag.
  """

  use GenServer
  use Flezha.Process.Timer, keys: [:recheck, :sweep]

  alias Flezha.Config.Durations
  alias Flezha.Relay.ClassRegistry
  alias Flezha.State.{Paths, RecordFrame, Ref, Replica, WriterRegistry}
  alias Flezha.State.Replica.Receiver

  # A delta past this is sent over the next ticks, so one tick never reads a
  # backlog whole into memory.
  @max_delta 4 * 1024 * 1024

  # `refs`: ref => %{to: node, sent: bytes, handle: term}. `behind`: refs with
  # bytes still owed. `recheck`: the last tick's refs. `nodes`: each node with a
  # batch unconfirmed => the last tick it took, or `:failed`; since when is
  # published (`Replica.put_lag/2`).
  defstruct refs: %{}, behind: MapSet.new(), recheck: MapSet.new(), nodes: %{}, timers: %{}

  def start_link(_opts), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)

  @doc "The writer ids (`Flezha.State.WriterRegistry`) one fsync tick drained."
  @spec synced(Enumerable.t()) :: :ok
  def synced(ids), do: GenServer.cast(__MODULE__, {:synced, Enum.flat_map(ids, &refs_of/1)})

  # An input log's companion syncs its effect log too.
  defp refs_of({class, :input_log}), do: [input_log: class, effects_log: class]
  defp refs_of({_, _, _} = cell_id), do: [{:cell, cell_id}]

  @impl true
  def init(_opts), do: {:ok, arm_sweep(%__MODULE__{})}

  @impl true
  def handle_cast({:synced, refs}, state) do
    refs = MapSet.new(refs)
    state = ship(MapSet.union(refs, state.recheck), state)

    state =
      if timer_armed?(state, :recheck),
        do: state,
        else: arm_timer(state, :recheck, Durations.get(:agent_fsync_interval_ms), :recheck)

    {:noreply, %{state | recheck: refs}}
  end

  @impl true
  def handle_info(:recheck, state) do
    state = timer_fired(state, :recheck)
    {:noreply, ship(state.recheck, %{state | recheck: MapSet.new()})}
  end

  def handle_info(:sweep, state) do
    running = Enum.filter(ClassRegistry.running(), &ClassRegistry.persistent?/1)
    refs = Map.filter(state.refs, fn {ref, _progress} -> Ref.state_key(ref) in running end)

    state =
      ship(Enum.flat_map(running, &Paths.durable_refs/1), %{
        timer_fired(state, :sweep)
        | refs: refs
      })

    state = forget_untargeted(state, running)

    for {node, ms} <- Replica.lag(),
        do: :telemetry.execute([:flezha, :state, :replica_lag], %{lag_ms: ms}, %{node: node})

    {:noreply, arm_sweep(state)}
  end

  def handle_info({:replica_confirm, node, tick}, state) do
    case state.nodes do
      %{^node => ^tick} ->
        Replica.put_lag(node, nil)
        {:noreply, %{state | nodes: Map.delete(state.nodes, node)}}

      _older_or_unknown ->
        {:noreply, state}
    end
  end

  # The replica's copy does not continue what was sent: the next sweep pulls it whole.
  def handle_info({:replica_resync, ref}, state),
    do: {:noreply, %{state | refs: Map.delete(state.refs, ref)}}

  defp arm_sweep(state), do: arm_timer(state, :sweep, Durations.get(:replica_sweep_ms), :sweep)

  # Plan every ref, then send each replica node its batch; a ref's progress is
  # kept only once its node took the batch.
  defp ship(refs, state) do
    refs = MapSet.union(MapSet.new(refs), state.behind)
    targets = Map.new(refs, &target(Ref.state_key(&1)))
    planned = refs |> Enum.map(&plan(&1, Map.fetch!(targets, Ref.state_key(&1)), state.refs))
    state = %{state | refs: Map.drop(state.refs, for({:drop, ref} <- planned, do: ref))}
    tick = System.unique_integer([:monotonic])

    planned
    |> Enum.filter(&match?({_node, _entry, _ref, _progress}, &1))
    |> Enum.group_by(&elem(&1, 0))
    |> Enum.reduce(%{state | behind: MapSet.new()}, &send_batch(&1, &2, tick))
  end

  # A node no running class replicates to will never confirm what it owes:
  # its relay stopped or moved, or the ring left it.
  defp forget_untargeted(state, running) do
    targeted = MapSet.new(running, fn class -> class |> target() |> elem(1) |> elem(1) end)
    {gone, nodes} = Map.split_with(state.nodes, fn {node, _} -> node not in targeted end)
    Enum.each(Map.keys(gone), &Replica.put_lag(&1, nil))
    %{state | nodes: nodes}
  end

  defp target(class) do
    namespace = Paths.namespace_of_class(class)
    {class, {namespace, Replica.replica_of(class, namespace)}}
  end

  defp send_batch({node, batch}, state, tick) do
    message = {:replica_batch, self(), tick, Enum.map(batch, &elem(&1, 1))}
    took? = :erlang.send({Receiver, node}, message, [:noconnect]) == :ok

    if not Map.has_key?(state.nodes, node),
      do: Replica.put_lag(node, System.monotonic_time(:millisecond))

    state = put_in(state.nodes[node], if(took?, do: tick, else: :failed))

    Enum.reduce(batch, state, fn {_node, _entry, ref, progress}, state ->
      state =
        if took? and progress.sent >= progress.synced,
          do: state,
          else: %{state | behind: MapSet.put(state.behind, ref)}

      if took?, do: put_in(state.refs[ref], Map.delete(progress, :synced)), else: state
    end)
  end

  defp plan(_ref, {_namespace, nil}, _refs), do: nil

  defp plan(ref, {namespace, to}, refs) do
    with {synced, handle} <- synced_length(ref) do
      case Map.get(refs, ref) do
        %{to: ^to, handle: ^handle, sent: sent} when synced == sent ->
          nil

        %{to: ^to, handle: ^handle, sent: sent} when synced > sent ->
          delta(ref, namespace, to, sent, synced, handle)

        _new_moved_or_rewritten ->
          progress = %{to: to, sent: synced, synced: synced, handle: handle}
          {to, {:pull, namespace, ref, synced}, ref, progress}
      end
    end
  end

  # Read after the publication and checked against it again: a writer
  # unpublishes before it rewrites its file, so bytes read while the same
  # handle is still published come from the file it synced.
  defp delta(ref, namespace, to, sent, synced, handle) do
    count = min(synced - sent, @max_delta)

    with {:ok, bytes} when byte_size(bytes) == count <-
           RecordFrame.read_at(Replica.log_path(ref), sent, count),
         {_, ^handle} <- synced_length(ref) do
      progress = %{to: to, sent: sent + byte_size(bytes), synced: synced, handle: handle}
      {to, {:append, namespace, ref, sent, bytes}, ref, progress}
    else
      _gone_or_rewritten -> {:drop, ref}
    end
  end

  # A reference with no live writer was synced when its writer closed, so its
  # whole file counts; one whose writer has not synced since it opened, nothing.
  defp synced_length(ref) do
    case Replica.synced(ref) do
      nil ->
        if WriterRegistry.lookup(writer_of(ref)) == :error,
          do: {RecordFrame.file_size(Replica.log_path(ref)), :closed}

      published ->
        published
    end
  end

  defp writer_of({:cell, cell_id}), do: cell_id
  defp writer_of({_log, class}), do: {class, :input_log}
end
