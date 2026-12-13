defmodule Flezha.Runner.FleetManager.Callable do
  @moduledoc """
  The channels a routed call end may reach, in the shape the MCP endpoint
  lists relay tools in. The tool shape is written here, below every surface
  that lists tools, so `Flezha.Mcp` and a runner's callable list share one
  rule.

  Every function reads factories as `Relay.api` answers them, decoded from
  JSON: `"factory"`, `"description"` and `"channels"`.
  """

  @max_tool_name 64

  # The arguments every relay tool takes beside the channel's input.
  @relay_arguments %{
    "relay" => %{"type" => "string", "description" => "The relay to call."},
    "key" => %{
      "type" => "string",
      "description" =>
        "The key whose partition answers; needed when `relay` names a partition group."
    }
  }

  @doc """
  The tool name of each `{factory, channel}` in order: `{:ok, name}`, or
  `{:taken, name}` when `held` or an earlier pair already holds it. A name is
  both parts in snake case joined by `_`, with every character a model's tool
  name cannot hold made `_`; past 64 bytes it is cut and ends in a hash of the
  whole, so it stays the same name.
  """
  @spec tool_names([{String.t(), String.t()}], MapSet.t()) :: %{
          {String.t(), String.t()} => {:ok | :taken, String.t()}
        }
  def tool_names(pairs, held) do
    pairs
    |> Enum.map_reduce(held, fn {factory, channel} = pair, held ->
      name = capped(tool_segment(factory) <> "_" <> tool_segment(channel))

      if MapSet.member?(held, name),
        do: {{pair, {:taken, name}}, held},
        else: {{pair, {:ok, name}}, MapSet.put(held, name)}
    end)
    |> elem(0)
    |> Map.new()
  end

  defp tool_segment(text),
    do: text |> Macro.underscore() |> String.replace(~r/[^a-zA-Z0-9_-]/u, "_")

  defp capped(name) when byte_size(name) <= @max_tool_name, do: name

  defp capped(name) do
    hash = :sha256 |> :crypto.hash(name) |> Base.encode16(case: :lower) |> binary_part(0, 8)
    binary_part(name, 0, @max_tool_name - 9) <> "_" <> hash
  end

  @doc """
  Every described entry channel of `factories` whose tool name `held` leaves
  free, with its factory and its name under `"tool"`: one per factory and
  channel, however many relays run it.
  """
  @spec described([map()], MapSet.t()) :: [{map(), map()}]
  def described(factories, held) do
    described =
      for factory <- factories,
          entry <- factory["channels"],
          entry["description"] != nil,
          do: {factory, entry}

    names = tool_names(for({f, e} <- described, do: {f["factory"], e["channel"]}), held)

    for {factory, entry} <- described,
        {:ok, name} <- [names[{factory["factory"], entry["channel"]}]],
        do: {factory, Map.put(entry, "tool", name)}
  end

  @doc "The relay tool of a `described/2` pair."
  @spec tool({map(), map()}) :: map()
  def tool({factory, entry}) do
    tool = %{
      name: entry["tool"],
      description:
        Enum.join(Enum.reject([factory["description"], entry["description"]], &is_nil/1), ": "),
      inputSchema: input_schema(entry),
      annotations: %{readOnlyHint: false, destructiveHint: false, openWorldHint: false}
    }

    case entry["answer_schema"] do
      nil -> tool
      %{"type" => "object"} = schema -> Map.put(tool, :outputSchema, schema)
      schema -> Map.put(tool, :outputSchema, object(%{"result" => schema}, ["result"]))
    end
  end

  # An object schema with neither a `relay` nor a `key` property takes them
  # beside its own properties; any other input rides in one argument of its
  # own.
  defp input_schema(entry) do
    case value_argument(entry) do
      :merged ->
        schema = entry["schema"]
        properties = Map.merge(Map.get(schema, "properties", %{}), @relay_arguments)

        Map.merge(schema, %{
          "properties" => properties,
          "required" => ["relay" | Map.get(schema, "required", [])]
        })

      {name, schema} ->
        object(Map.put(@relay_arguments, name, schema), ["relay", name])
    end
  end

  @doc """
  The argument of an entry's tool that holds the request value, with its
  schema, or `:merged` when the value's own properties sit beside `relay` and
  `key`.
  """
  @spec value_argument(map()) :: :merged | {String.t(), map()}
  def value_argument(%{"schema" => %{"type" => "object"} = schema}) do
    properties = Map.get(schema, "properties", %{})

    if Enum.any?(Map.keys(@relay_arguments), &Map.has_key?(properties, &1)),
      do: {"input", schema},
      else: :merged
  end

  def value_argument(%{"codec" => "json"} = entry), do: {"input", entry["schema"] || %{}}
  def value_argument(%{"codec" => "text"}), do: {"text", %{"type" => "string"}}

  def value_argument(_binary),
    do: {"base64", %{"type" => "string", "contentEncoding" => "base64"}}

  @doc "The arguments a relay tool takes beside its value."
  @spec relay_arguments() :: [String.t()]
  def relay_arguments, do: Map.keys(@relay_arguments)

  defp object(properties, required),
    do: %{"type" => "object", "properties" => properties, "required" => required}

  @doc """
  The callable list of a routed end listing `only`: each tool `described/2`
  gives a channel of those factories, with its `factory`, `channel` and the
  `argument` holding the request value. A relay's own list holds no catalogue
  or knowledge tool, so nothing is held but the list itself.
  """
  @spec entries([map()], [String.t()]) :: [map()]
  def entries(factories, only) do
    for {factory, entry} = pair <- described(factories, MapSet.new()),
        factory["factory"] in only do
      argument = with {name, _schema} <- value_argument(entry), do: name

      pair
      |> tool()
      |> Map.take([:name, :description, :inputSchema])
      |> Map.merge(%{
        factory: factory["factory"],
        channel: entry["channel"],
        argument: if(argument == :merged, do: nil, else: argument)
      })
    end
  end

  @doc "Each routed call end of `graph` by its channel, with the factories it lists."
  @spec routed(map() | nil) :: %{String.t() => [String.t()]}
  def routed(%{channels: channels}),
    do: Map.new(for(%{call_target: "routed"} = c <- channels, do: {c.name, c.call_only}))

  def routed(_none), do: %{}
end
