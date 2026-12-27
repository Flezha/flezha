defmodule Flezha.Plugin.Installer.Command do
  @moduledoc """
  `flz plugin install | uninstall | sync`: the verbs that place packages in the
  plugin root, and the `list` of what it holds that `flz`'s plugin picker reads. They run in a VM of their own (`flzvm eval`), never inside a
  running controller, and act on the plugin root alone, so no controller
  authorizes them.
  """

  alias Flezha.Error
  alias Flezha.Plugin.Installer
  alias Flezha.Service.Cli.Context

  @doc """
  Run `verb`, print the answer and the absolute plugin root, and halt with the
  exit code of the answer's class.
  """
  @spec eval(binary(), [binary()], keyword()) :: no_return()
  def eval(verb, args, opts) do
    {:ok, _} = Application.ensure_all_started([:crypto, :public_key, :ssl])
    format = Context.format(opts)

    answer =
      case {verb, args} do
        {"install", [source]} -> Installer.install(source)
        {"uninstall", [id]} -> Installer.uninstall(id)
        {"sync", []} -> Installer.sync()
        {"list", []} -> {:ok, Enum.map(Installer.list(), &Map.from_struct/1)}
      end

    case answer do
      {:ok, done} ->
        if format == "json", do: IO.puts(Jason.encode!(done)), else: placed(verb, done, opts)
        System.halt(0)

      {:error, reason} ->
        reason |> Error.from_reason(nil) |> Context.render!(opts)
    end
  end

  defp placed("install", done, opts) do
    signed = if done.signed, do: "signed", else: "unsigned"
    Context.item("Installed #{done.id} #{done.version} (#{signed}) into #{done.root}.", :ok, opts)
    Context.next_step("Restart the controller to load it.", opts)
    if done.warning, do: Context.item("warning: #{done.warning}", :warn, opts)
  end

  defp placed("uninstall", done, opts) do
    Context.item("Uninstalled #{done.id} from #{done.root}.", :ok, opts)
    Context.next_step("Restart the controller to unload it.", opts)
  end

  defp placed("sync", done, opts) do
    placed = Enum.map(done.placed, &"#{&1.id} #{&1.version}")
    removed = Enum.map(done.removed, &Path.basename/1)

    Context.items(
      "Synced #{done.root}: placed #{names(placed)}, kept #{names(done.kept)}, " <>
        "removed #{names(removed)}.",
      Enum.map(placed, &{:ok, "placed #{&1}"}) ++
        Enum.map(done.kept, &{:kept, "kept #{&1}"}) ++
        Enum.map(removed, &{:warn, "removed #{&1}"}),
      opts
    )

    Context.next_step("The controller loads them at its next start.", opts)
  end

  defp placed("list", rows, _opts), do: Enum.each(rows, &IO.puts("#{&1.id} #{&1.version}"))

  defp names([]), do: "none"
  defp names(names), do: Enum.join(names, ", ")
end
