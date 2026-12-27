defmodule Flezha.Service.Cli.Relay do
  @moduledoc """
  `flz relay start | stop | send | call | state | scale | rewind | replay |
  listen`: the text forms of the relay verbs' answers, and the two that
  print frames as they come — `listen`, and `send --await`, which listens
  before it delivers.
  """

  alias Flezha.Config.Durations
  alias Flezha.Service.Admin
  alias Flezha.Service.Cli
  alias Flezha.Service.Cli.Context
  alias Flezha.Service.RelayApi

  @doc "`flz relay start`: the id it runs under, or a group's members."
  def start(%{members: members, already_running: already} = group, [namespace | _], opts) do
    case {members, already} do
      {members, []} ->
        Context.heading("Relay #{group.id} started with #{length(members)} partitions:", opts)
        Enum.each(members, &Context.item("  #{&1}", :ok, opts))

      {[], already} ->
        Context.item(
          "Relay #{group.id} is already running with #{length(already)} partitions; " <>
            "the existing members were left untouched.",
          :kept,
          opts
        )

      {members, already} ->
        Context.heading(
          "Relay #{group.id} converged: started #{length(members)} missing member(s), " <>
            "#{length(already)} already running:",
          opts
        )

        Enum.each(members, &Context.item("  started #{&1}", :ok, opts))
        Enum.each(already, &Context.item("  already running #{&1}", :kept, opts))
    end

    up = Context.paint("● #{length(members) + length(already)} up", :ok, opts)
    Context.panel("Running", ["#{group.id}   #{up}"], :ok, opts)
    Context.hint("Watch it: flz relay listen #{group.id} -n #{namespace}", opts)
  end

  def start(%{id: id, outcome: :started}, [namespace | _], opts) do
    Context.item("Started #{id}", :ok, opts)
    Context.hint("Talk to it: flz relay send #{id} -n #{namespace} --text <payload>", opts)
  end

  def start(%{id: id, outcome: :already_running}, _args, opts),
    do: Context.item("#{id} is already running, left untouched", :kept, opts)

  @doc """
  `flz relay stop`: the stop's answer, then, for a steps relay's cooperative
  stop, the wait until the relay is no longer live. The stop is the relay's own
  by then, so a caller that leaves during the wait leaves it running.
  """
  def stop(args_json, context, opts) do
    answer = Admin.run("Relay.stop", args_json, context, :given)
    Cli.render(answer, "Relay.stop", args_json, opts)

    with {:ok, %{stopped: :cooperative, id: id}} <- answer,
         false <- Keyword.get(opts, :no_wait) in [true, "true"] do
      [namespace | _] = Jason.decode!(args_json)
      timeout = Keyword.get_lazy(opts, :timeout_ms, fn -> Durations.get(:cli_stop_wait_ms) end)
      deadline = System.monotonic_time(:millisecond) + timeout
      await_stopped({namespace, id, context}, deadline, timeout, opts)
    end

    :ok
  end

  defp await_stopped({namespace, id, context} = relay, deadline, timeout, opts) do
    cond do
      ended?(namespace, id, context) ->
        # Plain, `flz` itself says the relay stopped once this call returns.
        if Context.rich?(opts), do: Context.item("Relay #{id} has stopped.", :ok, opts)

      System.monotonic_time(:millisecond) >= deadline ->
        Context.render!(
          Flezha.Error.new("relay.stop_pending", relay: id, timeout_ms: timeout),
          opts
        )

      true ->
        Process.sleep(Durations.get(:cli_stop_poll_ms))
        await_stopped(relay, deadline, timeout, opts)
    end
  end

  # The relay's own registry row, read through the door: none left means it
  # has ended. A read that failed says nothing either way.
  defp ended?(namespace, id, context) do
    page = Jason.encode!([namespace, %{limit: 1, filter: %{ids: [id]}}])
    match?({:ok, %{rows: []}}, Admin.run("Relay.list", page, context, :given))
  end

  @doc "The text form of `Relay.stop`'s answer."
  def stopped(%{stopped: :group} = stopped, _args, opts),
    do:
      Context.item(
        "Relay group #{stopped.id} stopped (#{stopped.partitions} partitions)",
        :ok,
        opts
      )

  def stopped(%{stopped: :cooperative, id: id}, _args, opts) do
    Context.item(
      "Cooperative stop requested for steps relay '#{id}'. " <>
        "It will finish in-flight work, then complete (cancelled) and be removed.",
      :warn,
      opts
    )
  end

  def stopped(_stopped, _args, opts), do: Context.item("Relay has been stopped", :ok, opts)

  @doc """
  `flz relay send`: the delivery verdict. With `await_ms` in the options the
  output listener is attached first, then the input is delivered and every
  output frame within the window is printed.
  """
  def send(args_json, context, opts) do
    case Keyword.fetch(opts, :await_ms) do
      :error ->
        "Relay.send" |> Admin.run(args_json, context, :given) |> deliver(args_json, opts)

      {:ok, window_ms} ->
        [namespace, relay_id | _] = Jason.decode!(args_json)
        format = frame_format(opts)

        # A refused send ends the listen with its refusal, which `heard/3`
        # renders once, after the listener is detached.
        emit = fn
          :attached ->
            case Admin.run("Relay.send", args_json, context, :given) do
              {:ok, _sent} = sent -> deliver(sent, args_json, opts)
              refused -> refused
            end

          event ->
            print(event, format)
        end

        "Relay.listen"
        |> Admin.run(
          [namespace, relay_id, "output", %{"window_ms" => window_ms}],
          Map.put(context, :emit, emit),
          :given
        )
        |> heard(args_json, opts)
    end
  end

  defp deliver(answer, args_json, opts), do: Cli.render(answer, "Relay.send", args_json, opts)

  @doc "`flz relay send`'s verdict."
  def delivered(%{verdict: :delivered, to: to}, _args, _opts),
    do: IO.puts("Delivered to '#{to}'.")

  def delivered(%{verdict: :absorbed, to: to}, _args, _opts),
    do: IO.puts("Absorbed (duplicate) by '#{to}'.")

  def delivered(%{verdict: :suspended, to: to}, _args, _opts),
    do: IO.puts("Journaled for suspended '#{to}' — delivers on wake.")

  @doc """
  `flz relay call`: the call through `Relay.call_channel`. With `coerce` in
  the options its value is `--arg` fields still as text, typed here by the
  channel's schema, which is read through the door first.
  """
  def call_channel(args_json, context, opts) do
    args = if Keyword.get(opts, :coerce), do: typed(args_json, context), else: {:ok, args_json}

    args
    |> then(fn
      {:ok, args} -> Admin.run("Relay.call_channel", args, context, :given)
      refused -> refused
    end)
    |> Cli.render("Relay.call_channel", args_json, opts)
  end

  @doc "`flz relay call`: the answer as its format reads, or `accepted` for a send."
  def answered(value, _args, _opts) do
    case RelayApi.answer(value) do
      :accepted -> IO.puts("accepted")
      {:json, answer} -> IO.puts(Jason.encode!(answer))
      {:text, text} -> IO.puts(text)
      {:bytes, bytes} -> IO.puts(Base.encode64(bytes))
    end
  end

  defp typed(args_json, context) do
    [namespace, relay_id, channel, fields, call_opts] = Jason.decode!(args_json)

    with {:ok, [factory]} <- Admin.run("Relay.api", [namespace, relay_id], context, :given),
         {:ok, entry} <- typed_entry(factory, channel),
         {:ok, properties} <- properties(entry),
         {:ok, value} <- coerce_all(entry, properties, fields) do
      {:ok, [namespace, relay_id, channel, value, call_opts]}
    else
      :untyped -> {:ok, [namespace, relay_id, channel, fields, call_opts]}
      refused -> refused
    end
  end

  # The entry `--arg` types the fields by; a channel the API lacks, or a
  # factory with none, leaves them as written, for the call to refuse.
  defp typed_entry(%{channels: [first | _]}, ""), do: {:ok, first}

  defp typed_entry(factory, channel) do
    case Enum.find(factory.channels, &(&1.channel == channel)) do
      nil -> :untyped
      entry -> {:ok, entry}
    end
  end

  # `--arg` names the properties of a JSON channel's object schema.
  defp properties(%{codec: "json", schema: %{"properties" => %{} = properties}}),
    do: {:ok, properties}

  defp properties(entry),
    do:
      refuse(
        entry,
        "a json channel with an object schema",
        "--arg needs the channel's properties"
      )

  defp coerce_all(entry, properties, fields) do
    Enum.reduce_while(fields, {:ok, %{}}, fn {name, text}, {:ok, value} ->
      case coerce(get_in(properties, [name, "type"]), text) do
        {:ok, typed} -> {:cont, {:ok, Map.put(value, name, typed)}}
        {:expected, expected} -> {:halt, refuse(entry, expected, "#{name}: #{inspect(text)}")}
      end
    end)
  end

  defp coerce(type, text) when type in ["string", nil], do: {:ok, text}
  defp coerce("boolean", "true"), do: {:ok, true}
  defp coerce("boolean", "false"), do: {:ok, false}
  defp coerce("boolean", _text), do: {:expected, "true or false"}

  defp coerce("integer", text) do
    case Integer.parse(text) do
      {integer, ""} -> {:ok, integer}
      _not_whole -> {:expected, "an integer"}
    end
  end

  defp coerce("number", text) do
    case Jason.decode(text) do
      {:ok, number} when is_number(number) -> {:ok, number}
      _not_number -> {:expected, "a number"}
    end
  end

  defp coerce(type, _text), do: {:expected, "a #{type} property, which --arg cannot write"}

  defp refuse(entry, expected, reason),
    do:
      {:error,
       Flezha.Error.new("api.input_invalid",
         channel: entry.channel,
         expected: expected,
         reason: reason
       )}

  @doc "`flz relay state`."
  def cell_state([json, _change_seq], [namespace, relay_id | _], _opts) do
    IO.puts("State for relay '#{relay_id}' in namespace '#{namespace}':")
    IO.puts(json)
  end

  @doc "`flz relay scale`."
  def rescale(result, [_namespace, group_id | _], _opts) do
    IO.puts(
      "Relay #{group_id} rescaled #{result.from} -> #{result.to} " <>
        "(#{result.cells_moved} cells moved, #{length(result.vacated)} trees removed):"
    )

    Enum.each(result.members, &IO.puts("  #{&1}"))

    if result.sealed != [] do
      IO.puts(
        "Sealed #{Enum.join(result.sealed, ", ")} at their latest committed iteration: " <>
          "no rewind or rollback reaches a pass committed before this rescale."
      )
    end
  end

  @doc "`flz relay rewind`."
  def rewind(:ok, [_namespace, relay_id, to_iter], _opts) do
    IO.puts(
      "Relay '#{relay_id}' rewound to iteration #{to_iter}. " <>
        "Iterations above it were compensated; the loop resumes at #{to_iter + 1}."
    )
  end

  @doc "`flz relay replay`."
  def replay(%{cell: cell, from_seq: seq}, _args, _opts) do
    IO.puts(
      "Replaying #{cell} from seq #{seq}. Outputs republish under a " <>
        "bumped epoch; a keyed output plugin overwrites the stale rows by natural key."
    )
  end

  # The report before, for a rate: `emit` runs in this process, one event at a
  # time, and a closure keeps nothing between calls.
  @last_tally {__MODULE__, :last_tally}

  @doc """
  `flz relay listen`: every frame the relay emits (with its parts and
  dead-letter notices), or ingests, or each call it takes and how that call
  ended, or its output counts per channel, until the window closes, the
  caller goes away or the relay ends.
  """
  def listen(args_json, context, opts) do
    format = frame_format(opts)

    emit = fn
      :attached -> :ok
      event -> print(event, format)
    end

    "Relay.listen"
    |> Admin.run(args_json, Map.put(context, :emit, emit), :given)
    |> heard(args_json, opts)
  after
    Process.delete(@last_tally)
  end

  defp heard({:ok, _outcome}, _args_json, _opts), do: :ok

  defp heard(refused, args_json, opts),
    do: Cli.render(refused, "Relay.listen", args_json, opts)

  defp frame_format(opts), do: if(Context.format(opts) == "json", do: :json, else: :text)

  defp print(:idle, _format), do: :ok
  defp print({:tally, totals, metadata}, format), do: print_tally(totals, metadata, format)
  defp print(event, :json), do: event |> object() |> Jason.encode!() |> IO.puts()

  defp print({kind, %Flezha.Error{} = error, metadata}, :text),
    do: print_notice(kind, error, metadata)

  defp print({kind, payload, metadata}, :text), do: print_frame(kind, payload, metadata)

  defp object(event) do
    {_name, object} = Admin.event(event, %{source: :cli})
    object
  end

  @stamps [{"flz.cell", "cell"}, {"flz.seq", "seq"}, {"flz.key", "key"}]

  defp print_frame(kind, payload, metadata) do
    stamped =
      case stamps(kind, metadata) do
        [] -> []
        stamps -> [Enum.join(stamps, " ")]
      end

    IO.puts(Enum.intersperse([metadata["channel"] || "-", payload | stamped], "\t"))
  end

  defp print_tally(totals, %{read_at_ms: at, epochs: epochs}, format) do
    rates = rates(Process.put(@last_tally, {totals, at, epochs}), totals, at, epochs)
    print_tally(totals, rates, %{read_at_ms: at, epochs: epochs}, format)
  end

  defp print_tally(totals, rates, _read, :text) do
    totals
    |> Enum.reject(fn {channel, total} -> channel == "" and total == 0 end)
    |> Enum.sort()
    |> Enum.map_join("\t", fn {channel, total} ->
      "#{if channel == "", do: "(other)", else: channel}=#{total} (#{rate(rates[channel])})"
    end)
    |> IO.puts()
  end

  defp print_tally(totals, rates, read, :json) do
    {:tally, totals, read}
    |> object()
    |> Map.put("rates", rates)
    |> Jason.encode!()
    |> IO.puts()
  end

  # Per second since the report before, while every member counts on in the
  # epoch it counted in then and no total fell; none on the first report and
  # after a restart.
  defp rates({before, before_at, epochs}, totals, at, epochs) when at > before_at do
    if Enum.all?(totals, fn {ch, total} -> total >= Map.get(before, ch, 0) end),
      do:
        Map.new(totals, fn {ch, total} ->
          {ch, (total - Map.get(before, ch, 0)) * 1000 / (at - before_at)}
        end),
      else: %{}
  end

  defp rates(_before, _totals, _at, _epochs), do: %{}

  defp rate(nil), do: "-"
  defp rate(per_second), do: "#{:erlang.float_to_binary(per_second / 1, decimals: 1)}/s"

  defp stamps(:call, metadata) do
    callers = for caller <- List.wrap(metadata["flz.call_caller"]), do: "caller=#{caller}"
    ["call=#{metadata["flz.call_id"]}", "source=#{metadata["flz.call_source"]}" | callers]
  end

  defp stamps(:answered, metadata),
    do: ["call=#{metadata["flz.call_id"]}", "answered", "ms=#{metadata["flz.call_duration_ms"]}"]

  defp stamps(kind, metadata) do
    stamps =
      for {key, label} <- @stamps, Map.has_key?(metadata, key), do: "#{label}=#{metadata[key]}"

    if kind == :part,
      do: ["part=#{metadata["flz.part"]} attempt=#{metadata["flz.part_attempt"]}" | stamps],
      else: stamps
  end

  defp notice_fields(:dead_lettered, error, _metadata),
    do: "error=#{error.code} entry=#{error.details["entry"]}"

  defp notice_fields(_timed_out_or_refused, error, metadata),
    do:
      "call=#{metadata["flz.call_id"]} error=#{error.code} ms=#{metadata["flz.call_duration_ms"]}"

  defp print_notice(kind, error, metadata) do
    IO.puts(
      Enum.join(
        [metadata["channel"] || "-", error.message, notice_fields(kind, error, metadata)],
        "\t"
      )
    )
  end
end
