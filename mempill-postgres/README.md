# mempill-postgres

PostgreSQL persistence adapter for mempill (topology-b).

See the [repository README](https://github.com/mempill-ai/mempill) for the full architecture, quick start, and invariants.

## What this crate provides

- `PostgresPersistenceStore` — `impl PersistencePort` backed by an r2d2 connection pool.
- `PostgresEngine<O, V>` — type alias for `EngineHandle<PostgresPersistenceStore, O, V>`.
- `open_postgres(conn_str, oracle, vector, config)` — open an engine connected to PostgreSQL.
- `PoolConfig { max_size, connection_timeout }` — configure the underlying r2d2 pool
  (defaults: `max_size = 20`, `connection_timeout = 5s`); pass to
  `PostgresPersistenceStore::with_pool_config(conn_str, pool_config)`. Also re-exported
  through the `mempill` facade as `mempill::postgres::PoolConfig`.

## Usage

```rust
use mempill_postgres::{open_postgres, PostgresEngine};
use mempill_core::{EngineConfig, NoOpOracle, NoOpVector};

let engine: PostgresEngine<NoOpOracle, NoOpVector> = open_postgres(
    "host=localhost port=5432 user=mempill dbname=mempill password=secret",
    None,
    None,
    EngineConfig::default(),
)?;
```

## Concurrency model

- r2d2 connection pool (`max_size = 20`, `connection_timeout = 5s` by default;
  configurable via `PoolConfig` / `with_pool_config`, see above) — concurrent
  cross-agent transactions.
- Same-agent write serialization: `pg_advisory_xact_lock(hashtext(agent_id)::bigint)`.
- OCC belt-and-suspenders: `UNIQUE(agent_id, stream_seq)` on `ledger_entries`.
- `requires_global_write_serialization()` returns `false` — `EngineHandle` skips the
  global write Mutex, enabling true parallel writes across different agents.

## Schema migrations

Managed by refinery 0.9. The single `V1__*.sql` migration is embedded at compile time
via `refinery::embed_migrations!("migrations")`. Applied automatically on `open_postgres`.

## Current limitations

- **NoTls only** — suitable for local/Docker development. Production TLS is planned.
- Tested against PostgreSQL 16 (16.14) and PostgreSQL 18.4 via testcontainers.

## Integration tests

Require Docker. testcontainers-modules pulls `postgres:16` and `postgres:18.4` automatically.
They are gated behind the **`postgres-integration`** cargo feature (so a plain `cargo test`
stays Docker-free):

```sh
cargo test -p mempill-postgres --features postgres-integration
```

On a heavily loaded machine, `-- --test-threads=8` limits parallelism further.

An interrupted run (Ctrl-C / SIGTERM) does not remove its `postgres:<tag>` containers
automatically (the testcontainers `watchdog` is not enabled); normal completion still removes them.
To sweep leftovers, run:

```sh
docker rm -f $(docker ps -aq --filter 'label=org.testcontainers.managed-by=testcontainers')
```

## License

Apache-2.0. See [LICENSE](LICENSE) for the full text.
