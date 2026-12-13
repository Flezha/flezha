defmodule Flezha.State.Replica.Receiver do
  @moduledoc """
  Keeps this node's replica copies (`Flezha.State.Replica`).

  A batch from an owner's `Replica.Sender` is applied in order: a delta is
  written at its offset and every file it touched is synced once, and a
  reference to pull is pulled whole from the owner into a staging copy, cut
  back to the length the owner had synced, and only then put in place of the
  old copy, so a pull that does not land leaves the old copy as it was. The
  batch is then confirmed. A delta that does not start where the copy ends, or
  a pull that failed, asks the sender for a whole pull. Every answer goes to
  the sender process that sent the batch.

  Every `FLEZHA_REPLICA_RELEASE_GRACE_MS`, a copy whose relay's placement names
  this node neither first nor second, two sweeps running, is deleted, unless
  the relay runs here, where its adoption already took or dropped it.
  """

  use GenServer
  use Flezha.Process.Timer, keys: [:release]

  require Logger

  alias Flezha.Config.Durations
  alias Flezha.Relay.Lookup
  alias Flezha.State.{Paths, RecordFrame, Ref, Replica, WalTransfer}

  # `doomed`: the copies the last sweep found unwanted.
  defstruct doomed: MapSet.new(), timers: %{}

  def start_link(_opts), do: GenServer.start_link(__MODULE__, [], name: __MODULE__)

  @impl true
  def init(_opts), do: {:ok, arm_release(%__MODULE__{})}

  @impl true
  def handle_info({:replica_batch, sender, tick, entries}, state) do
    touched = Enum.reduce(entries, %{}, &apply_entry(&1, &2, sender))
    Enum.each(Map.values(touched), &close_synced/1)

    _ = :erlang.send(sender, {:replica_confirm, node(), tick}, [:noconnect])
    {:noreply, state}
  end

  def handle_info(:release, state) do
    held = Paths.aside_classes(:replica)
    Enum.each(Paths.aside_classes(:replica_pull), &drop_staging/1)

    unwanted =
      for {class, namespace} <- held,
          node() not in Replica.placement(class, namespace),
          match?({:error, _}, Lookup.overwatch(class)),
          into: MapSet.new(),
          do: class

    Enum.each(MapSet.intersection(unwanted, state.doomed), &Replica.drop/1)
    state = %{timer_fired(state, :release) | doomed: MapSet.difference(unwanted, state.doomed)}
    {:noreply, arm_release(state)}
  end

  defp arm_release(state),
    do: arm_timer(state, :release, Durations.get(:replica_release_grace_ms), :release)

  defp apply_entry({:append, namespace, ref, offset, bytes}, touched, sender) do
    path = Replica.log_path(claimed(ref, :replica, namespace))

    case Map.fetch(touched, path) do
      {:ok, fd} -> write_at(fd, path, offset, bytes, touched, ref, sender)
      :error -> open_at(path, offset, bytes, touched, ref, sender)
    end
  end

  defp apply_entry({:pull, namespace, ref, synced}, touched, sender) do
    # A delta already written for this ref is synced before the copy is replaced.
    touched = sync_ref(touched, ref, namespace)
    if pull(sender, namespace, ref, synced) != :ok, do: resync(sender, ref)
    touched
  end

  # A copy shorter than the offset misses bytes; a missing one is empty.
  defp open_at(path, offset, bytes, touched, ref, sender) do
    if RecordFrame.file_size(path) < offset do
      resync(sender, ref)
      touched
    else
      File.mkdir_p!(Path.dirname(path))
      {:ok, fd} = :file.open(path, [:raw, :read, :write, :binary])
      write_at(fd, path, offset, bytes, Map.put(touched, path, fd), ref, sender)
    end
  end

  defp write_at(fd, path, offset, bytes, touched, ref, sender) do
    case :file.pwrite(fd, offset, bytes) do
      :ok ->
        touched

      {:error, reason} ->
        Logger.warning("[replica] #{path}: write refused (#{inspect(reason)})")
        resync(sender, ref)
        touched
    end
  end

  defp sync_ref(touched, ref, namespace) do
    path = Replica.log_path(claimed(ref, :replica, namespace))

    {fd, touched} = Map.pop(touched, path)
    if fd, do: close_synced(fd)
    touched
  end

  defp close_synced(fd) do
    _ = :file.datasync(fd)
    :file.close(fd)
  end

  defp pull(sender, namespace, ref, synced) do
    staging = claimed(ref, :replica_pull, namespace)
    :ok = Paths.delete_durable(staging)

    # Claimed again after each delete, which releases the claim.
    with {:ok, files} <-
           WalTransfer.pull_cell(node(sender), ref, as: claimed(ref, :replica_pull, namespace)),
         :ok <- cut(Replica.log_path(staging), synced) do
      :ok = Paths.delete_durable(claimed(ref, :replica, namespace))

      if files > 0,
        do: {:ok, _} = WalTransfer.move_cell(nil, staging, claimed(ref, :replica, namespace))

      drop_staging({Ref.state_key(ref), namespace})
      :ok
    else
      failed ->
        :ok = Paths.delete_durable(staging)
        failed
    end
  end

  # A whole pull carries what the owner had not synced yet; only the synced
  # length is kept, as the stream would have.
  defp cut(path, synced) do
    if RecordFrame.file_size(path) > synced do
      with {:ok, fd} <- RecordFrame.truncate_at(path, synced) do
        try do
          :file.datasync(fd)
        after
          :file.close(fd)
        end
      end
    else
      :ok
    end
  end

  # The staging class directory keeps what a landing writes beside the files.
  defp drop_staging({class, _namespace}),
    do: Paths.delete_class_dir(Paths.aside_class(class, :replica_pull))

  defp resync(sender, ref), do: :erlang.send(sender, {:replica_resync, ref}, [:noconnect])

  # A copy's class is claimed for the owner's namespace before each use: a copy
  # emptied by a delete releases its claim.
  defp claimed(ref, which, namespace) do
    copy = Replica.as(ref, which)
    :ok = Paths.claim_namespace(Ref.state_key(copy), namespace)
    copy
  end
end
