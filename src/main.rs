//! A tiny "wallet service" to explore hiqlite and tokio.
//!
//! Each numbered section in `main` shows one hiqlite capability:
//!
//!   1. Start a node: a single-node Raft cluster, with SQLite and caches on disk
//!   2. Migrations:   versioned schema embedded in the binary
//!   3. Writes:       `execute` (replicated through Raft)
//!   4. Reads:        `query_as` (serde) and `query_map` (`FromRow` derive)
//!   5. Transactions: an atomic transfer, and an overdraft that rolls back
//!   6. Cache:        replicated key/value cache entries with a TTL
//!   7. Listen/notify: a cluster-wide event bus, consumed in a tokio task
//!   8. Locks:        distributed locks that serialise concurrent tokio tasks
//!   9. Shutdown:     graceful shutdown of the node
//!
//! Run it with `cargo run`. Data is kept in `./data`, so a second run reuses
//! the database: the migrations are not re-applied, the seed rows are not
//! duplicated, and the transfer history keeps growing. Delete `./data` to
//! start again from nothing.

use hiqlite::macros::{CacheVariants, FromRow, params};
use hiqlite::{Client, Error, Node, NodeConfig};
use serde::{Deserialize, Serialize};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

/// The SQL files in `./migrations` are compiled into the binary.
/// File names must be `<version>_<name>.sql`; versions are applied in order
/// and recorded, so each one runs exactly once per database.
#[derive(rust_embed::Embed)]
#[folder = "migrations"]
struct Migrations;

/// Each enum variant is a separate replicated key/value cache.
/// The variant *name* identifies the cache in the cluster, so renaming a
/// variant creates a new, empty cache.
#[derive(Debug, CacheVariants)]
enum Cache {
    /// Short-lived exchange-rate quotes.
    Quotes,
    /// Idempotency keys for requests that must not be processed twice.
    Idempotency,
}

/// Mapped with `query_as`, which uses serde: field names match column names.
#[derive(Debug, Deserialize)]
struct Wallet {
    id: String,
    owner: String,
    balance: i64,
    nonce: i64,
}

/// Mapped with `query_map`, which uses `From<&mut hiqlite::Row>`. The
/// `FromRow` derive writes that impl for you. It is faster than serde and
/// supports per-column attributes for conversions.
#[derive(Debug, FromRow)]
struct Transfer {
    id: i64,
    from_wallet: String,
    to_wallet: String,
    amount: i64,
    nonce: i64,
}

/// A value stored in the cache. Anything serde can serialise works.
#[derive(Debug, Serialize, Deserialize)]
struct Quote {
    pair: String,
    rate_micros: i64, // 1 unit = 1_000_000 micros, again avoiding floats
}

/// An event sent through listen/notify to every node in the cluster.
#[derive(Debug, Serialize, Deserialize)]
enum WalletEvent {
    TransferCommitted {
        from: String,
        to: String,
        amount: i64,
    },
    TransferRejected {
        from: String,
        reason: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    // hiqlite logs through `tracing`. Default to warnings only so the demo
    // output stays readable; try `RUST_LOG=info cargo run` to see the Raft
    // start-up and leader election.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn".into()),
        )
        .init();

    // ------------------------------------------------------------------
    // 1. Start a node
    // ------------------------------------------------------------------
    section("1. Start a single-node cluster");
    let client = hiqlite::start_node_with_cache::<Cache>(node_config()).await?;
    client.wait_until_healthy_db().await;
    println!("Node 1 is up and is the Raft leader");

    // ------------------------------------------------------------------
    // 2. Migrations
    // ------------------------------------------------------------------
    section("2. Apply migrations");
    client.migrate::<Migrations>().await?;
    println!("Schema is up to date");

    // ------------------------------------------------------------------
    // 3. Writes with execute()
    // ------------------------------------------------------------------
    // Every write goes through Raft: the leader appends it to its log,
    // replicates it to a majority, then applies it to SQLite on every node.
    // On a follower, the same call is forwarded to the leader for you.
    section("3. Seed wallets with execute()");
    let seed = "INSERT INTO wallets (id, owner, balance, created_at)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (id) DO NOTHING";
    for (id, owner, balance) in [
        ("w-alice", "Alice", 1_000_000),
        ("w-bob", "Bob", 250_000),
        ("w-carol", "Carol", 0),
    ] {
        let rows = client
            .execute(seed, params!(id, owner, balance, now_secs()))
            .await?;
        let note = if rows == 1 { "created" } else { "already exists" };
        println!("{id:<8} {note}");
    }

    // ------------------------------------------------------------------
    // 4. Reads
    // ------------------------------------------------------------------
    // Reads are local: they never touch the network, which is why they are
    // so fast. On a follower they can lag the leader by a few milliseconds.
    // Use client.query_consistent(...) when you need a read that is
    // guaranteed to see every committed write.
    section("4. Read wallets with query_as()");
    print_wallets(&client).await?;

    // ------------------------------------------------------------------
    // 5. Transactions
    // ------------------------------------------------------------------
    section("5. Transfers with txn()");

    // Start the event listener first, so it sees the events from this
    // section. It runs as its own tokio task alongside everything else.
    let listener = tokio::spawn(listen_for_events(client.clone()));

    transfer(&client, "w-alice", "w-bob", 100_000).await?;
    transfer(&client, "w-bob", "w-carol", 50_000).await?;

    // More than all the money in the system (1_250_000), so this always
    // breaks the CHECK constraint on balance. The whole transaction is
    // rolled back: no partial debit, no credit and no ledger row.
    transfer(&client, "w-carol", "w-alice", 5_000_000).await?;

    print_wallets(&client).await?;
    print_recent_transfers(&client).await?;

    // ------------------------------------------------------------------
    // 6. Cache with TTL
    // ------------------------------------------------------------------
    section("6. Replicated cache with a TTL");
    let quote = Quote {
        pair: "BTC/USD".into(),
        rate_micros: 97_250_000_000,
    };
    // TTL is in seconds. None means the entry never expires.
    client.put(Cache::Quotes, "BTC/USD", &quote, Some(2)).await?;

    let cached: Option<Quote> = client.get(Cache::Quotes, "BTC/USD").await?;
    println!("Right after put: {cached:?}");

    sleep(Duration::from_millis(2_500)).await;
    let cached: Option<Quote> = client.get(Cache::Quotes, "BTC/USD").await?;
    println!("After 2.5 s:     {cached:?}  (the 2 s TTL has expired)");

    // An idempotency check: a retried request with the same key is ignored.
    for attempt in 1..=2 {
        let key = "req-7f3a";
        let seen: Option<bool> = client.get(Cache::Idempotency, key).await?;
        if seen.is_some() {
            println!("Attempt {attempt}: request {key} already processed, skipping");
        } else {
            client.put(Cache::Idempotency, key, &true, Some(60)).await?;
            println!("Attempt {attempt}: processing request {key}");
        }
    }

    // ------------------------------------------------------------------
    // 7 & 8. Distributed locks with concurrent tokio tasks
    // ------------------------------------------------------------------
    // Five tasks all try to spend from Alice's wallet at the same time.
    // A per-wallet lock makes them take turns, so each read-then-write runs
    // without interference. Across a real cluster the lock is held
    // cluster-wide, not just inside this process.
    section("7 & 8. Locks: five concurrent payments from one wallet");
    let mut tasks = Vec::new();
    for i in 1..=5 {
        let client = client.clone(); // Client is cheap to clone (an Arc inside)
        tasks.push(tokio::spawn(async move {
            locked_payment(&client, i, "w-alice", "w-carol", 10_000).await
        }));
    }
    for task in tasks {
        task.await.expect("task panicked")?;
    }
    print_wallets(&client).await?;

    // Give the listener a moment to print the last events, then stop it.
    sleep(Duration::from_millis(200)).await;
    listener.abort();

    // ------------------------------------------------------------------
    // 9. Shutdown
    // ------------------------------------------------------------------
    // Always shut down gracefully. It saves Raft state so the next start
    // does not need to rebuild the database (see the `auto-heal` feature).
    section("9. Graceful shutdown");
    client.shutdown().await?;
    println!("Done");
    Ok(())
}

/// The node configuration. Here it is built in code; in a real service you
/// would usually load it with `NodeConfig::from_env()` or `from_toml(...)`.
fn node_config() -> NodeConfig {
    NodeConfig {
        node_id: 1,
        // A cluster lists all its members here, and every node gets the same
        // list. For three nodes, add ids 2 and 3 with their own addresses;
        // node 1 bootstraps the cluster and the others join it.
        nodes: vec![Node {
            id: 1,
            addr_raft: "127.0.0.1:8100".into(), // node-to-node Raft traffic
            addr_api: "127.0.0.1:8200".into(),  // client forwarding, listen/notify
        }],
        listen_addr_api: "127.0.0.1".into(),
        listen_addr_raft: "127.0.0.1".into(),
        data_dir: "data".into(),
        // Shared secrets authenticate the nodes to each other (min 16 chars).
        // Never hard-code real ones: load them from the environment.
        secret_raft: "demo-raft-secret-123".into(),
        secret_api: "demo-api-secret-4567".into(),
        // Shutdown waits this long so load balancers can drain traffic.
        // Clusters need at least MIN_CLUSTER_SHUTDOWN_DELAY; one node can be quick.
        shutdown_delay: Duration::from_millis(500),
        ..NodeConfig::default()
    }
}

/// Moves `amount` between two wallets atomically.
///
/// `txn` sends all statements through Raft as one unit. If any statement
/// fails, SQLite rolls back the whole transaction on every node.
async fn transfer(client: &Client, from: &str, to: &str, amount: i64) -> Result<(), Error> {
    let result = client
        .txn([
            (
                // Debit and bump the sender's nonce (like an account nonce
                // on Ethereum: it orders the sender's transactions).
                "UPDATE wallets SET balance = balance - $1, nonce = nonce + 1 WHERE id = $2",
                params!(amount, from),
            ),
            (
                "UPDATE wallets SET balance = balance + $1 WHERE id = $2",
                params!(amount, to),
            ),
            (
                // Statements in a transaction see the earlier ones' changes,
                // so this records the nonce the first UPDATE just set.
                "INSERT INTO transfers (from_wallet, to_wallet, amount, nonce, created_at)
                 VALUES ($1, $2, $3, (SELECT nonce FROM wallets WHERE id = $1), $4)",
                params!(from, to, amount, now_secs()),
            ),
        ])
        .await;

    // Two layers of results: the outer one for the transaction as a whole,
    // and one inner result per statement.
    let failure = match result {
        Err(e) => Some(e.to_string()),
        Ok(per_statement) => per_statement
            .into_iter()
            .find_map(|r| r.err())
            .map(|e| e.to_string()),
    };

    let event = match failure {
        None => {
            println!("OK      {from} -> {to}: {amount}");
            WalletEvent::TransferCommitted {
                from: from.into(),
                to: to.into(),
                amount,
            }
        }
        Some(reason) => {
            println!("REFUSED {from} -> {to}: {amount}  ({reason})");
            WalletEvent::TransferRejected {
                from: from.into(),
                reason,
            }
        }
    };

    // Tell every node in the cluster what happened.
    client.notify(&event).await
}

/// A payment that reads state, decides, then writes: exactly the pattern
/// that goes wrong when two requests for one wallet run at the same time.
/// The distributed lock makes the read-decide-write sequence exclusive.
async fn locked_payment(
    client: &Client,
    task: u32,
    from: &str,
    to: &str,
    amount: i64,
) -> Result<(), Error> {
    // Waits here until no one else holds the lock for this wallet.
    let lock = client.lock(format!("wallet:{from}")).await?;
    println!("task {task}: acquired lock on {from}");

    let wallet: Wallet = client
        .query_as_one(
            "SELECT id, owner, balance, nonce FROM wallets WHERE id = $1",
            params!(from),
        )
        .await?;
    println!(
        "task {task}: sees balance {} and nonce {}",
        wallet.balance, wallet.nonce
    );

    // Pretend to do slow work while holding the lock (signing, fee lookup…).
    sleep(Duration::from_millis(100)).await;
    transfer(client, from, to, amount).await?;

    // The lock is released when it is dropped. Here that happens at the end
    // of the function anyway; drop it explicitly to release it sooner.
    drop(lock);
    println!("task {task}: released lock on {from}");
    Ok(())
}

/// Runs in its own tokio task and prints every event from the event bus.
///
/// Notify events travel through the Raft log, which is kept on disk. After a
/// restart, a plain `client.listen()` replays the events that are still in
/// the log, so a consumer can see one event more than once. Here we only
/// want events created since this process started. For "resume where I left
/// off", store the last event's timestamp and use `listen_after(ts)`.
/// Either way, make event handlers idempotent.
async fn listen_for_events(client: Client) {
    loop {
        match client.listen_after_start::<WalletEvent>().await {
            Ok(event) => println!("        event: {event:?}"),
            Err(e) => {
                eprintln!("listener stopped: {e}");
                break;
            }
        }
    }
}

async fn print_wallets(client: &Client) -> Result<(), Error> {
    let wallets: Vec<Wallet> = client
        .query_as(
            "SELECT id, owner, balance, nonce FROM wallets ORDER BY id",
            params!(),
        )
        .await?;
    println!("  {:<8} {:<6} {:>10} {:>6}", "wallet", "owner", "balance", "nonce");
    for w in wallets {
        println!(
            "  {:<8} {:<6} {:>10} {:>6}",
            w.id, w.owner, w.balance, w.nonce
        );
    }
    Ok(())
}

async fn print_recent_transfers(client: &Client) -> Result<(), Error> {
    let transfers: Vec<Transfer> = client
        .query_map(
            "SELECT id, from_wallet, to_wallet, amount, nonce
             FROM transfers ORDER BY id DESC LIMIT $1",
            params!(5),
        )
        .await?;
    println!("  Latest transfers (newest first):");
    for t in transfers {
        println!(
            "  #{:<4} {} -> {}  {:>8}  (sender nonce {})",
            t.id, t.from_wallet, t.to_wallet, t.amount, t.nonce
        );
    }
    Ok(())
}

fn section(title: &str) {
    println!("\n=== {title} ===");
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock is before 1970")
        .as_secs() as i64
}
