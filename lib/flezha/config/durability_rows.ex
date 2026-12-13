defmodule Flezha.Config.DurabilityRows do
  @moduledoc """
  The durability rows, as data: where state is copied beyond the controller's
  own disk, a remote backend and its settings or a live copy on another
  controller, in the shape `Flezha.Config.Keys` merges into the one table.
  """

  @declared [
    # `backend: :none` wires nothing into the supervision tree and leaves every
    # ack path gating on local fsync. An unset variable resolves to `:unset` in
    # production, which is `none` with a warning: `DurabilityTier.children/0`
    # says the decision was never made and boots anyway.
    #
    # `on_bad_value: :keep_raw` is what keeps a typo out of the boot loop. The
    # tier resolves an unrecognised name to `none` and warns naming it, so the
    # text has to survive the parse rather than be refused at translation.
    {:durability_backend, {:enum, [:none, :postgres, :s3, :local_path, :unset]}, :none,
     key: {:durability_tier, :backend},
     env: "FLEZHA_DURABILITY_BACKEND",
     env_default: [prod: :unset],
     on_bad_value: :keep_raw,
     runtimes: [:controller, :bench]},
    # STABLE across restarts of the same controller, and NOT surviving the loss
    # of its disk. `node()` satisfies both under a StatefulSet or a fixed host.
    {:durability_writer_id, :string, {:late, {Kernel, :node, []}},
     key: true, env: "FLEZHA_DURABILITY_WRITER_ID"},
    # How many other controllers keep a live copy of each relay's state.
    {:state_replicas, {:enum, [0, 1]}, 0, key: true, env: "FLEZHA_STATE_REPLICAS"},
    {:durability_pg_host, :string, "localhost",
     key: {:durability_tier, :backend_opts, :hostname}, env: "FLEZHA_DURABILITY_PG_HOST"},
    {:durability_pg_port, :int, 5432,
     key: {:durability_tier, :backend_opts, :port}, env: "FLEZHA_DURABILITY_PG_PORT"},
    {:durability_pg_database, :string, "flezha",
     key: {:durability_tier, :backend_opts, :database}, env: "FLEZHA_DURABILITY_PG_DATABASE"},
    {:durability_pg_username, :string, "flezha",
     key: {:durability_tier, :backend_opts, :username}, env: "FLEZHA_DURABILITY_PG_USERNAME"},
    # The password itself is never a row: the value names ANOTHER variable, read
    # at use so it lands in no config, worker state or log line.
    {:durability_pg_password_env, :string, nil,
     key: {:durability_tier, :backend_opts, :password_env},
     env: "FLEZHA_DURABILITY_PG_PASSWORD_ENV"},
    {:durability_pg_ssl, :bool, false,
     key: {:durability_tier, :backend_opts, :ssl}, env: "FLEZHA_DURABILITY_PG_SSL"},
    {:durability_pg_table, :string, "flezha_durability_artifacts",
     key: {:durability_tier, :backend_opts, :table}, env: "FLEZHA_DURABILITY_PG_TABLE"},
    {:durability_pg_auto_create, :bool, true,
     key: {:durability_tier, :backend_opts, :auto_create}, env: "FLEZHA_DURABILITY_PG_AUTO_CREATE"},
    {:durability_s3_endpoint, :string, nil,
     key: {:durability_tier, :backend_opts, :endpoint}, env: "FLEZHA_DURABILITY_S3_ENDPOINT"},
    {:durability_s3_bucket, :string, nil,
     key: {:durability_tier, :backend_opts, :bucket}, env: "FLEZHA_DURABILITY_S3_BUCKET"},
    {:durability_s3_region, :string, "us-east-1",
     key: {:durability_tier, :backend_opts, :region}, env: "FLEZHA_DURABILITY_S3_REGION"},
    {:durability_s3_access_key_id, :string, nil,
     key: {:durability_tier, :backend_opts, :access_key_id},
     env: "FLEZHA_DURABILITY_S3_ACCESS_KEY_ID"},
    {:durability_s3_secret_access_key_env, :string, nil,
     key: {:durability_tier, :backend_opts, :secret_access_key_env},
     env: "FLEZHA_DURABILITY_S3_SECRET_ENV"},
    {:durability_s3_prefix, :string, "flezha",
     key: {:durability_tier, :backend_opts, :prefix}, env: "FLEZHA_DURABILITY_S3_PREFIX"},
    # A directory that must outlive the cluster's own disks: a node-local path
    # shares the fate the tier exists to survive.
    {:durability_path, :path, nil,
     key: {:durability_tier, :backend_opts, :path}, env: "FLEZHA_DURABILITY_PATH"}
  ]

  @doc "The durability rows, in the table's own declaration shape."
  @spec declared() :: [tuple()]
  def declared(), do: @declared
end
