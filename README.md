# learning-tokio

A playground for learning Rust, [tokio](https://tokio.rs) and
[hiqlite](https://github.com/sebadob/hiqlite), built around a tiny blockchain
wallet ledger.

## Run it

```sh
cargo run                          # the hiqlite wallet demo (src/main.rs)
cargo run --example spawn_basics   # the first tokio::spawn example
RUST_LOG=info cargo run            # also show hiqlite's Raft logging
rm -rf data                        # reset the database
```

## What the demo shows

| Section | hiqlite API | What to look for |
|---|---|---|
| 1. Start a node | `start_node_with_cache`, `NodeConfig` | A one-node Raft cluster; the same code runs a 3-node cluster with more entries in `nodes` |
| 2. Migrations | `migrate::<Migrations>()` | SQL in `migrations/` is compiled into the binary and applied once |
| 3. Writes | `execute`, `params!` | Every write is replicated through Raft before it returns |
| 4. Reads | `query_as` (serde), `query_map` (`FromRow`) | Reads are local and fast; `query_consistent` for read-your-writes on followers |
| 5. Transactions | `txn` | An overdraft breaks a `CHECK` constraint and the whole transfer rolls back |
| 6. Cache | `put` / `get` with TTL | Replicated key/value caches: quotes that expire, idempotency keys |
| 7. Events | `notify`, `listen_after_start` | A cluster-wide event bus, consumed in a separate tokio task |
| 8. Locks | `lock` | Five concurrent tokio tasks take turns spending from one wallet |
| 9. Shutdown | `shutdown` | Graceful shutdown keeps the next start fast |

## Notes for wallet designs

- **Money is an `INTEGER` of the smallest unit** (satoshi, wei), never a float.
- **Writes go through the Raft leader.** Throughput is bounded by one SQLite
  writer and a network round trip to a majority. Batch writes with `txn` when
  you can.
- **Reads on followers can lag** by a few milliseconds. Use `query_consistent`
  where a stale balance would matter.
- **Events can be replayed** after a restart, because they live in the Raft
  log. Make event handlers idempotent.
- **Secrets in `node_config()` are demo values.** Load real ones from the
  environment (`NodeConfig::from_env()`), and turn on TLS for anything
  beyond localhost.
