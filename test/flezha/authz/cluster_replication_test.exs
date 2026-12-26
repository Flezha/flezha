defmodule Flezha.AuthZ.ClusterReplicationTest do
  @moduledoc """
  One authorization state per cluster: controllers each running the full
  authorization subtree against their own auth directory honour a credential,
  a revoke, a binding, a namespace, a bootstrap claim and a runner drop made on
  another one, including one that connects after the write.
  """

  use FlezhaTest.Case, fixtures: [:env], async: false

  alias Flezha.AuthZ.{Bootstrap, NamespaceStore, RoleStore, TokenStore}
  alias Flezha.Runner.DropMarks
  alias FlezhaTest.Helper.NodeTestHelper

  @moduletag :multi_node
  # Up to three peer boots of 45 s each and their 30 s joins: the default 60 s
  # would cut a slow boot off before its own bound names it.
  @moduletag timeout: 300_000

  # One pair for every write, and one later joiner for all of them: a peer boot
  # costs seconds, the calls it answers milliseconds.
  test "a write on one controller is honoured by the others, one that joins later included" do
    {a, _a_dir} = start_controller(:authz_a)
    {b, b_dir} = start_controller(:authz_b)

    assert NodeTestHelper.wait_until(fn -> b in :erpc.call(a, Node, :list, []) end, 30_000),
           "#{b} never connected to #{a}"

    # The bootstrap is claimed once per cluster.
    b_token = File.read!(Path.join(b_dir, "bootstrap.token"))
    admin = claim!(a)
    assert {:error, :bootstrap_already_completed} = on(b, Bootstrap, :claim, [b_token])
    refute File.exists?(Path.join(b_dir, "bootstrap.token"))

    # A token issued on one is verified by the other.
    {:ok, raw, _entry} = on(a, TokenStore, :issue, ["ops", "_system", :ops, :never])
    assert {:ok, %{principal: "ops", role: :ops}} = on(b, TokenStore, :verify, [raw])
    assert {:ok, %{role: :admin}} = on(b, TokenStore, :verify, [admin])

    # A revoke.
    {:ok, revoked, entry} = on(a, TokenStore, :issue, ["old", "_system", :ops, :never])
    {:ok, _} = on(b, TokenStore, :revoke, [String.slice(entry.token_hash, 0, 12)])

    assert {:error, %Flezha.Error{code: "authz.token_revoked"}} =
             on(a, TokenStore, :verify, [revoked])

    # A binding and a namespace, made and removed.
    {:ok, _} = on(a, NamespaceStore, :create, ["team-orders"])
    :ok = on(a, RoleStore, :bind, ["alice", "team-orders", :viewer])

    assert {:ok, %{name: "team-orders"}} = on(b, NamespaceStore, :get, ["team-orders"])
    assert {:ok, %{roles: [:viewer]}} = on(b, RoleStore, :lookup, ["alice"])

    :ok = on(b, RoleStore, :unbind, ["alice"])
    :ok = on(b, NamespaceStore, :delete, ["team-orders"])

    assert :error = on(a, RoleStore, :lookup, ["alice"])
    assert :error = on(a, NamespaceStore, :get, ["team-orders"])

    # A runner drop.
    mark = %{
      namespace: "team-orders",
      stable_id: "runner-1",
      incarnation: "process-1",
      pid: nil,
      node: a,
      dropped_at: 1,
      dropped_by: "ops"
    }

    {:ok, ^mark} = on(a, DropMarks, :put, [mark])
    assert on(b, DropMarks, :standing, ["team-orders", "runner-1"]) == mark

    # A controller that joins now adopts all of it.
    {c, c_dir} = start_controller(:authz_c)

    assert NodeTestHelper.wait_until(
             fn -> match?({:ok, _}, on(c, TokenStore, :verify, [raw])) end,
             30_000
           ),
           "#{c} never adopted the token issued before it joined"

    assert NodeTestHelper.wait_until(
             fn -> not File.exists?(Path.join(c_dir, "bootstrap.token")) end,
             5_000
           )

    assert NodeTestHelper.wait_until(
             fn -> on(c, DropMarks, :standing, ["team-orders", "runner-1"]) == mark end,
             30_000
           ),
           "#{c} never adopted the drop placed before it joined"

    {:ok, ^mark} = on(b, DropMarks, :clear, ["team-orders", "runner-1"])

    for node <- [a, c], do: assert(on(node, DropMarks, :list, ["team-orders"]) == [])
  end

  # A peer running the whole authorization subtree, enforced, against an auth
  # directory of its own. It launches none of the suite's runners: they carry
  # no runner credential, so an enforcing controller would refuse every one.
  defp start_controller(name) do
    dir = NodeTestHelper.claim_tmp_dir("flz_authz_#{name}")
    File.chmod!(dir, 0o700)
    auth_dir = Path.join(dir, "auth")
    on_exit(fn -> File.rm_rf(dir) end)

    authz =
      Application.get_env(:flezha, :authn_authz, [])
      |> Keyword.merge(
        enabled: true,
        application_managed: true,
        auth_dir: auth_dir,
        bootstrap_token_path: Path.join(auth_dir, "bootstrap.token")
      )

    {_pid, node} =
      NodeTestHelper.start_peer_node(name, app_env: [authn_authz: authz, external_processes: []])

    {node, auth_dir}
  end

  defp claim!(node) do
    token = node |> on(Flezha.AuthZ.Config, :bootstrap_token_path, []) |> File.read!()
    {:ok, %{minted_token: minted}} = on(node, Bootstrap, :claim, [String.trim(token)])
    minted
  end

  defp on(node, module, fun, args), do: :erpc.call(node, module, fun, args, 15_000)
end
