defmodule Flezha.State.CellLog.Files do
  @moduledoc """
  A Cell's records kept in a per-Cell `.wal` file instead of the shared log
  (`Flezha.State.CellLog`), and moved between the two: what an older build
  left, imported once at boot before any writer starts, and a copy set aside
  whole (`Flezha.State.Adoption`, `Flezha.State.Replica`).

  Apart from `CellLog` because it walks the state tree (`Flezha.State.Paths`),
  which itself drops and lists records through the log.
  """

  alias Flezha.Process.Cspec
  alias Flezha.State.{CellLog, Frame, Paths, RawFile}

  @type wal_files :: [{CellLog.cell_id(), Path.t()}]

  @doc false
  def child_spec(_opts),
    do: Cspec.build(__MODULE__, {__MODULE__, :import_at_boot, []}, :one_shot_temporary)

  @doc "Import every per-Cell `.wal` under the state root; a supervisor child with no process."
  @spec import_at_boot() :: :ignore
  def import_at_boot() do
    _refused = import_wals(wal_files())
    :ignore
  end

  @doc """
  Every per-Cell `.wal` under the state root, or in `relay_class`'s directory,
  a steps instance's journal included.
  """
  @spec wal_files(binary() | nil) :: wal_files()
  def wal_files(relay_class \\ nil) do
    dirs =
      if relay_class, do: [{relay_class, Paths.class_dir(relay_class)}], else: Paths.class_dirs()

    for {class, dir} <- dirs,
        {:ok, tasklets} <- [File.ls(dir)],
        tasklet <- tasklets,
        journal_id = {class, tasklet, Paths.journal_cell_key()},
        {key, path} <- Paths.scan_dir(journal_id).wal_files ++ journal(journal_id),
        do: {{class, tasklet, key}, path}
  end

  defp journal({class, class, key} = journal_id) do
    path = Paths.wal_path(journal_id)
    if File.regular?(path), do: [{key, path}], else: []
  end

  defp journal(_not_an_instance), do: []

  @doc """
  Make each file's records its Cell's, synced, then remove the file, so a
  crash in between imports it again. A file holding a record that fails its
  crc with records behind it stays, and its refusal is answered.
  """
  @spec import_wals(wal_files()) :: :ok | {:error, term()}
  def import_wals(files) do
    # A file gone since it was listed was imported meanwhile.
    {imported, refused} =
      files
      |> Enum.map(fn {cell_id, path} -> {cell_id, path, read(path)} end)
      |> Enum.reject(&match?({_, _, {:error, :enoent}}, &1))
      |> Enum.split_with(&match?({_, _, {:ok, _}}, &1))

    :ok =
      CellLog.replace_all(for {cell_id, _path, {:ok, bytes}} <- imported, do: {cell_id, bytes})

    Enum.each(imported, fn {_cell_id, path, _bytes} -> File.rm!(path) end)

    case refused do
      [] -> :ok
      [{_cell_id, _path, refusal} | _] -> refusal
    end
  end

  # The records up to a torn tail, or the refusal of a record that fails its
  # crc with records behind it.
  defp read(path) do
    with {:ok, bytes} <- RawFile.read(path),
         {:ok, size} <-
           Frame.fold_bytes(bytes, {:log, path}, 0, fn {_, _, _, raw}, size ->
             {:cont, size + byte_size(raw)}
           end),
         do: {:ok, binary_part(bytes, 0, size)}
  end

  @doc """
  Keep `relay_class`'s records in per-Cell `.wal` files in its directory, and
  drop them from the log: a copy about to be set aside whole.
  """
  @spec export_class(binary()) :: :ok
  def export_class(relay_class) do
    for cell_id <- CellLog.cells(relay_class) do
      {:ok, bytes} = CellLog.read(cell_id)
      :ok = install_wal(Paths.wal_path(cell_id), bytes)
    end

    CellLog.drop_class(relay_class)
  end

  @doc "Install `bytes` as the WAL file `path`, synced; `nil` names none."
  @spec install_wal(binary() | nil, binary()) :: :ok | {:error, term()}
  def install_wal(nil, _bytes), do: {:error, :not_seq_addressed}

  def install_wal(path, bytes) do
    File.mkdir_p!(Path.dirname(path))
    Paths.atomic_install(path, &:file.write(&1, bytes), :wal_transfer)
  end
end
