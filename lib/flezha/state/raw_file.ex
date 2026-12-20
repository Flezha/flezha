defmodule Flezha.State.RawFile do
  @moduledoc """
  The file operations a Cell writer makes on boot and on every sync, done in
  the calling process (`:prim_file`) rather than through the node's one
  `:file_server_2`, which would queue every writer of the node behind it.
  """

  @doc "Create `dir`, and its parents only when it lacks them."
  @spec make_dir(binary()) :: :ok | {:error, File.posix()}
  def make_dir(dir) do
    with {:error, reason} <- :prim_file.make_dir(dir) do
      case reason do
        :eexist -> :ok
        :enoent -> File.mkdir_p(dir)
        _ -> {:error, reason}
      end
    end
  end

  @doc "The names in `dir`; none when it cannot be listed."
  @spec list_dir(binary()) :: [binary()]
  def list_dir(dir) do
    case :prim_file.list_dir(dir) do
      {:ok, names} -> Enum.map(names, &IO.chardata_to_string/1)
      {:error, _} -> []
    end
  end

  @spec read(binary()) :: {:ok, binary()} | {:error, File.posix()}
  def read(path), do: :prim_file.read_file(path)

  @spec rename(binary(), binary()) :: :ok | {:error, File.posix()}
  def rename(from, to), do: :prim_file.rename(from, to)
end
