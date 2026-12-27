defmodule Flezha.Service.Cli.Context do
  @moduledoc """
  The identity a `flz` verb's trailing options carry, the one device a failure
  is written to, and the window a streaming verb receives for. Every other
  `Cli.*` module calls this one; it calls none of them. The authorization itself
  is the published function's, reached through `Flezha.Service.Admin`, and every
  failure reaches the caller through `render!/2`, in `Flezha.Error`'s words.
  """

  alias Flezha.Config.Durations
  alias Flezha.Service.Admin

  @stderr {__MODULE__, :stderr}

  def label_or(nil, default), do: default
  def label_or(value, _default), do: to_string(value)

  # The rich style is asked for by `flz`, the only side that sees whether its
  # stdout is a terminal. Every helper below answers today's plain text when it
  # was not, so a renderer keeps one body for both styles.
  @tones %{
    ok: :green,
    kept: :faint,
    warn: :yellow,
    err: :red,
    accent: :cyan,
    muted: :faint,
    bold: :bright
  }
  @marks %{ok: "✔", kept: "✔", warn: "●", err: "✘"}

  @doc "Whether the caller asked for the rich style."
  @spec rich?(keyword()) :: boolean()
  def rich?(opts), do: Keyword.get(opts, :style) == "rich"

  @doc "`text` in `tone` under the rich style, as it is otherwise."
  @spec paint(String.t(), atom(), keyword()) :: String.t()
  def paint(text, :plain, _opts), do: text

  def paint(text, tone, opts) do
    if rich?(opts),
      # Emitted whatever the controller's own stdout is: `flz` decided.
      do: IO.iodata_to_binary(IO.ANSI.format([Map.fetch!(@tones, tone), text], true)),
      else: text
  end

  @doc "A heading line, bold under the rich style."
  def heading(line, opts), do: IO.puts(paint(line, :bold, opts))

  @doc "One finished item: `line` as written, with a mark in `tone` after its indent under the rich style."
  def item(line, tone, opts) do
    if rich?(opts) do
      rest = String.trim_leading(line, " ")
      # A marked line sits at least two columns in, under the command.
      indent = String.duplicate(" ", max(String.length(line) - String.length(rest), 2))
      IO.puts(indent <> paint(Map.fetch!(@marks, tone), tone, opts) <> " " <> rest)
    else
      IO.puts(line)
    end
  end

  @doc "A line that says what to do next: as written, or an arrow hint under the rich style."
  def next_step(text, opts) do
    if rich?(opts), do: hint(text, opts), else: IO.puts(text)
  end

  @doc "Several outcomes: one summing line, or under the rich style one marked line per `{tone, text}`."
  def items(line, outcomes, opts) do
    if rich?(opts),
      do: Enum.each(outcomes, fn {tone, text} -> item("  " <> text, tone, opts) end),
      else: IO.puts(line)
  end

  @doc "The next command to try, under the rich style only."
  def hint(text, opts) do
    if rich?(opts), do: IO.puts("  " <> paint("→", :accent, opts) <> " " <> text)
    :ok
  end

  @doc "A panel summing up an acting verb, under the rich style only."
  def panel(title, lines, tone, opts) do
    if rich?(opts) do
      inner = Enum.max([String.length(title) + 3 | Enum.map(lines, &(visible(&1) + 2))])
      rule = String.duplicate("─", inner - String.length(title) - 3)

      IO.puts("")

      IO.puts(
        "  #{paint("╭─ ", tone, opts)}#{paint(title, :bold, opts)}#{paint(" #{rule}╮", tone, opts)}"
      )

      for line <- lines do
        pad = String.duplicate(" ", inner - 2 - visible(line))
        IO.puts("  #{paint("│", tone, opts)} #{line}#{pad} #{paint("│", tone, opts)}")
      end

      IO.puts("  " <> paint("╰#{String.duplicate("─", inner)}╯", tone, opts))
    end

    :ok
  end

  @doc "A relay health word's tone."
  def health_tone(word) do
    case to_string(word) do
      "healthy" -> :ok
      "degraded" -> :warn
      "failed" -> :err
      _other -> :muted
    end
  end

  defp visible(text), do: text |> String.replace(~r/\e\[[0-9;]*m/, "") |> String.length()

  @doc """
  A listing: one line saying there is nothing, or its rows. Plain, the rows are
  padded columns under the header (or the listing's own `plain` line per row);
  under the rich style they are a bordered table sized to its content. A column
  is `{title, width, render}`, or `{title, width, render, tone}` to paint its
  cells by value; its width is a number of columns, `:fit` for the widest cell,
  or `{:right, n}` for figures aligned right. A listing without `empty` draws
  its titles alone when it has no rows. A cluster read closes with the
  controllers that did not answer.
  """
  def table(%{rows: _} = answer, spec, opts), do: rows(answer, &table(&1, spec, opts))
  def table([], %{empty: empty}, _opts), do: IO.puts(empty)

  def table(rows, spec, opts) do
    cond do
      rich?(opts) -> boxed(rows, spec, opts)
      line = spec[:plain] -> Enum.each(rows, &IO.puts(line.(&1)))
      true -> padded(rows, spec)
    end
  end

  # No line ends in whitespace: a last column declares 0, and an empty last
  # cell leaves its padding behind.
  defp padded(rows, %{columns: columns} = spec) do
    if header = spec[:header] do
      IO.puts(header)
      IO.puts("")
    end

    lines = [
      Enum.map(columns, &elem(&1, 0))
      | for(row <- rows, do: Enum.map(columns, &elem(&1, 2).(row)))
    ]

    sizes = Enum.zip_with(columns, widths(lines), &size(elem(&1, 1), &2))

    for line <- lines do
      ["  " | Enum.zip_with(line, sizes, &align/2)]
      |> IO.iodata_to_binary()
      |> String.trim_trailing()
      |> IO.puts()
    end
  end

  defp boxed(rows, %{columns: columns} = spec, opts) do
    titles = Enum.map(columns, &elem(&1, 0))
    cells = for row <- rows, do: Enum.map(columns, &cell(&1, row))

    widths =
      [titles | Enum.map(cells, &Enum.map(&1, fn {text, _} -> text end))]
      |> widths()
      |> fit(Keyword.get(opts, :width))

    sizes = Enum.zip_with(columns, widths, &{elem(size(elem(&1, 1), &2), 0), &2})
    bar = paint("│", :muted, opts)
    line = fn painted -> "  " <> bar <> Enum.map_join(painted, bar, &" #{&1} ") <> bar end

    rule = fn left, mid, right ->
      rules = Enum.map_join(widths, mid, &String.duplicate("─", &1 + 2))
      paint("  " <> left <> rules <> right, :muted, opts)
    end

    if header = spec[:header],
      do: IO.puts("  " <> paint(String.trim_trailing(header, ":"), :bold, opts))

    IO.puts(rule.("╭", "┬", "╮"))
    IO.puts(line.(Enum.zip_with(titles, sizes, &paint(cut(&1, &2), :bold, opts))))
    IO.puts(rule.("├", "┼", "┤"))

    for row <- cells,
        do:
          IO.puts(
            line.(
              Enum.zip_with(row, sizes, fn {text, tone}, size ->
                paint(cut(text, size), tone, opts)
              end)
            )
          )

    IO.puts(rule.("╰", "┴", "╯"))
  end

  defp cell({_title, _width, render, tone}, row) do
    text = render.(row)
    tone = tone.(text)
    {if(tone == :muted, do: "○ ", else: "● ") <> text, tone}
  end

  defp cell({_title, _width, render}, row), do: {render.(row), :plain}

  defp size(:fit, widest), do: {:left, widest}
  defp size({:right, n}, _widest), do: {:right, n}
  defp size(n, _widest), do: {:left, n}

  defp align(text, {:left, n}), do: String.pad_trailing(text, n)
  defp align(text, {:right, n}), do: String.pad_leading(text, n)

  # Only a boxed table cuts a cell, to the width `fit` left its column.
  defp cut(text, {_side, n} = size) do
    if String.length(text) > n,
      do: align(String.slice(text, 0, n - 1) <> "…", size),
      else: align(text, size)
  end

  # A table wider than the caller's terminal gives up columns from its widest
  # column until it fits, down to eight; a cut cell ends in an ellipsis.
  defp fit(widths, terminal) when is_integer(terminal) do
    border = 3 + 3 * length(widths)

    if Enum.sum(widths) + border > terminal and Enum.max(widths) > 8 do
      widest = Enum.find_index(widths, &(&1 == Enum.max(widths)))
      widths |> List.update_at(widest, &(&1 - 1)) |> fit(terminal)
    else
      widths
    end
  end

  defp fit(widths, _unknown), do: widths

  defp widths(lines),
    do: Enum.zip_with(lines, fn column -> column |> Enum.map(&String.length/1) |> Enum.max() end)

  @doc "The closing line of a cluster read some controllers did not answer; nothing when all did."
  @spec unreachable([node()]) :: :ok
  def unreachable([]), do: :ok

  def unreachable(nodes) do
    IO.puts("")
    IO.puts("  Did not answer: #{Enum.join(nodes, ", ")}")
  end

  @doc """
  A cluster read's rows printed by `render`, then, for one page of them
  (`Flezha.Cluster.Page`), how many it showed of the total and the cursor of
  the next page, then the closing unreachable line.
  """
  @spec rows(%{rows: [term()], unreachable: [node()]}, ([term()] -> term())) :: :ok
  def rows(%{rows: rows, unreachable: unreachable} = answer, render) do
    render.(rows)
    page(answer)
    unreachable(unreachable)
  end

  defp page(%{total: total, next: next, rows: rows}) do
    IO.puts("")
    IO.puts("  Showing #{length(rows)} of #{total}.")
    if next, do: IO.puts("  Next page: --after #{next}")
    :ok
  end

  defp page(_whole), do: :ok

  @doc """
  A read of each controller's own facts: one block per controller, each under
  a line naming it and printed by `block`, then the closing unreachable line.
  """
  @spec per_controller(%{rows: [map()], unreachable: [node()]}, (map() -> term())) :: :ok
  def per_controller(answer, block) do
    rows(answer, fn rows ->
      rows
      |> Enum.intersperse(:gap)
      |> Enum.each(fn
        :gap ->
          IO.puts("")

        row ->
          IO.puts("controller #{row.node}")
          block.(row)
      end)
    end)
  end

  @doc """
  The caller context a verb's trailing options describe. Identity comes ONLY
  from a verified token (`flz --token` / `FLEZHA_TOKEN`, threaded through as
  `opts[:token]`); a caller-supplied principal, namespace or role is never
  trusted. Without a token the context stays unbound and a gated verb refuses
  naming the credential; a token that does not verify is refused through
  `render!/2` before the verb runs. An empty token is no token, as `flz` reads
  an empty `--token`.
  """
  def cli_context(opts) do
    token = with "" <- Keyword.get(opts, :token), do: nil

    case Admin.context(:cli, token) do
      {:ok, context} -> with_request_id(context, Keyword.get(opts, :request_id))
      {:error, %Flezha.Error{} = refused} -> render!(refused, opts)
    end
  end

  defp with_request_id(context, nil), do: context
  defp with_request_id(context, id) when is_binary(id), do: Map.put(context, :request_id, id)

  @doc """
  The one printer: `error` rendered in the format the call's options asked for,
  on the caller's stderr, then the verb exits with the code of the error's
  class.

  Only the request's process exits: `{:shutdown, n}` is the code its
  `cli_exit` frame carries, with no banner. Never `System.halt` here, because
  every `Flezha.Service.Cli` call runs on the controller node and would stop it.
  """
  @spec render!(Flezha.Error.t(), keyword()) :: no_return()
  def render!(%Flezha.Error{} = error, opts), do: exit({:shutdown, report(error, opts)})

  @doc "`render!/2`'s printing alone: `error` on the caller's stderr, answering its exit code."
  @spec report(Flezha.Error.t(), keyword()) :: pos_integer()
  def report(%Flezha.Error{} = error, opts) do
    puts(caller_stderr(), Flezha.Error.render(error, error_format(opts)))
    Flezha.Error.exit_code(error)
  end

  # A terminal's `flz` draws a failure as a panel from its JSON form, so it
  # asks for that form whatever the answer's.
  defp error_format(opts) do
    if Keyword.get(opts, :errors) == "panel", do: "json", else: format(opts)
  end

  @doc """
  The output format the caller asked for, `"text"` or `"json"`: the `output`
  its options carry, which `flz` sets for `--json` and `--output json` on
  every verb.
  """
  @spec format(keyword()) :: String.t()
  def format(opts) do
    case Keyword.get(opts, :output) do
      "json" -> "json"
      _text -> "text"
    end
  end

  @doc """
  A way to tell the caller one line, bound now and called later from any
  process.

  `flz controller stop`'s progress lines are emitted by the shutdown
  coordinator, not by the request's process, so the device has to be resolved
  on the way in: a lookup made inside the telemetry handler would run in the
  emitting process and answer the controller.
  """
  @spec notifier() :: (String.t() -> :ok)
  def notifier() do
    device = caller_stderr()

    &puts(device, &1)
  end

  @doc """
  Bind `device` as the stderr of the request this process serves, so every
  failure and notice the verb writes reaches the caller rather than the
  controller's log.
  """
  @spec bind_stderr(pid()) :: :ok
  def bind_stderr(device) when is_pid(device) do
    Process.put(@stderr, device)
    :ok
  end

  # The device a verb writes something that is not its answer to: the one its
  # request bound, or else the stderr of the node its group leader is on, so a
  # caller reaching `Flezha.Service.Cli` over `:erpc` reads the failure on its
  # own node, as it reads the answer there.
  @spec caller_stderr() :: :stderr | pid() | nil
  defp caller_stderr,
    do: Process.get(@stderr) || node_stderr(node(Process.group_leader()))

  defp node_stderr(node) when node == node(), do: :stderr

  defp node_stderr(node) do
    :erpc.call(node, Process, :whereis, [:standard_error])
  catch
    _, _ -> nil
  end

  # The device may have died with the caller that owned it. A refusal must
  # still exit the way it says it does, so a device that will not take the line
  # loses the line rather than replacing the exit with a raise.
  @spec puts(:stderr | pid() | nil, String.t()) :: :ok
  defp puts(device, message) do
    IO.puts(device, message)
  catch
    _, _ -> :ok
  end

  @doc """
  How long a streaming verb runs: the `duration_ms` its options carry, or the
  window `flz` uses when the caller names none.
  """
  @spec window(keyword()) :: integer()
  def window(opts),
    do: Keyword.get_lazy(opts, :duration_ms, fn -> Durations.get(:cli_stream_window_ms) end)
end
