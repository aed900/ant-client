# RFC: Daemon-hosted resident data client

- **Status:** Design proposal (not a code-complete change)
- **Date:** 2026-07-07
- **Author:** aed900
- **Companion ADR:** `docs/adr/ADR-0004-daemon-hosted-data-client.md`
- **Companion feature:** ADR-0003 (persistent on-disk chunk cache)

> **Read this first.** This document is a **design-stage RFC**, not an
> implementation. It proposes an architectural direction, sketches the
> interfaces, and enumerates the open questions to resolve **before** any code
> is written. The accompanying PR intentionally changes only documentation
> (this file + ADR-0004). The Rust below is an **illustrative skeleton**, not
> compilable code.

## 1. Problem

The `ant` data CLI is process-per-invocation. Every `ant file download` builds a
fresh `Client`, and construction runs a full network bootstrap before the first
byte is fetched (`ant-cli/src/main.rs:196-284` → `ant-core/src/data/network.rs`):
serial-then-concurrent QUIC dials to up to `CLIENT_BOOTSTRAP_TARGET` peers, each
an **ML-KEM-768/ML-DSA-65 handshake + identity exchange**, then a DHT self-lookup
to populate the routing table. On localhost the RTT is ~0, so this is essentially
**PQC-handshake CPU + sequential identity exchange + one DHT walk**, paid on
*every* invocation — a per-command *cold connect tax*.

ADR-0003 (persistent disk chunk cache) removes the *warm re-fetch*. It does
**not** remove this cold tax: a first-ever fetch still bootstraps, and each new
storer costs a fresh handshake. Only **connection reuse across invocations**
removes it.

## 2. Why the daemon is the right home

The project already ships a long-lived localhost daemon with a REST API
(`ant-core/src/node/daemon/server.rs`), today used only to manage `antnode`
processes. Its design principles already state the shape we want:

- *"No printing, no UI assumptions in ant-core; all logic returns structured
  types"* (CLAUDE.md §1).
- *"The REST API is the primary integration point ... all operations available
  through the CLI are also available through the REST API"* (CLAUDE.md §7).
- **Dual-path CLI already exists:** commands that touch shared state (e.g.
  `ant node add`) route through the daemon when it is running and operate
  directly otherwise.

Hosting a resident `Client` inside this daemon keeps its connection pool and
in-memory `ChunkCache` warm across CLI calls, removing the cold floor without a
second resident process and without any P2P wire change.

## 3. Proposed architecture

```
 ant file download ADDR -o out          (unchanged CLI surface)
        │
        ├─ daemon running?  ── yes ──▶  POST /api/v1/data/file/download
        │                                     │  (localhost, authed)
        │                                     ▼
        │                          ┌───────────────────────────────┐
        │                          │  ant daemon (existing process) │
        │                          │  AppState + resident Client    │
        │                          │   • warm QUIC ConnectionPool   │
        │                          │   • warm in-mem ChunkCache      │
        │                          │   • DiskChunkCache (ADR-0003)  │
        │                          └───────────────────────────────┘
        │
        └─ no ──▶  in-process build_data_client(...)   (today's path, the FALLBACK)
```

Key properties:

- **One resident `Client`**, lazily built on first data request, held behind the
  existing `AppState`, warm across requests.
- **Fallback is mandatory and identical to today.** With no daemon, the CLI uses
  the current in-process path verbatim. The stateless path never goes away.
- **No new network construct.** The P2P protocol is untouched; this is a
  local process-topology change only.
- **Composes with ADR-0003.** The resident client also carries the disk cache,
  so cold-once + warm-local is the combined profile.

## 4. Interface sketch (illustrative — NOT compilable)

### 4.1 Resident client handle in `AppState`

```rust
// ant-core/src/node/daemon/server.rs (sketch)
pub struct AppState {
    // ... existing fields (registry, supervisor, event_tx, ...) ...

    /// Lazily-built, warm data client shared across data requests.
    /// `RwLock<Option<..>>` so it can be built on first use and dropped by
    /// the idle-eviction policy without tearing down the daemon.
    data_client: Arc<RwLock<Option<ResidentDataClient>>>,
}

struct ResidentDataClient {
    client: ant_core::data::Client,
    last_used: std::time::Instant,
}
```

### 4.2 New REST routes (mirror the CLI surface)

```rust
// added to build_router(...)
.route("/api/v1/data/file/upload",   post(post_file_upload))
.route("/api/v1/data/file/download", post(post_file_download))
.route("/api/v1/data/chunk/{addr}",  get(get_chunk).put(put_chunk))
```

Request/response bodies reuse `ant-core`'s existing serializable result types
(`serde` is already derived on all of them per CLAUDE.md §4), and the routes are
self-described through the daemon's existing OpenAPI endpoint.

### 4.3 Lazy build + idle eviction

```rust
async fn resident_client(state: &AppState, ctx: DataCtx)
    -> Result<ClientGuard<'_>>
{
    {
        let mut slot = state.data_client.write().await;
        if slot.is_none() {
            *slot = Some(ResidentDataClient {
                client: build_data_client(&ctx, /*needs_wallet*/ false).await?,
                last_used: Instant::now(),
            });
        }
    }
    // ... return a guard that touches last_used; a background sweeper drops
    // the client after DATA_CLIENT_IDLE_TTL to release the connection pool ...
}
```

### 4.4 CLI dual-path (same shape as `ant node add`)

```rust
// ant-cli, Commands::File { action }
if let Some(daemon) = daemon_client::running().await {
    daemon.file_download(req).await          // resident, warm path
} else {
    let client = build_data_client(&ctx, needs_wallet, ...).await?;  // today's path
    action.execute(&client, json).await
}
```

## 5. Open questions (to resolve before implementation)

1. **Wallet / `SECRET_KEY` for paid uploads.** The stateless CLI reads
   `SECRET_KEY` from its own env (`ant-cli/src/main.rs:203`). A resident daemon
   must **never** log or persist that key. Options, in preference order:
   (a) keep paid **uploads** on the in-process path and route only **downloads**
   (no wallet) through the daemon initially; (b) client signs payment locally and
   hands the daemon only a payment proof; (c) explicit, scoped, in-memory
   hand-off with a hard "never persist" invariant. **(a) is the recommended
   first cut** — it captures the download win (the measured gap) with zero
   secret-handling risk.
2. **Client lifecycle / eviction.** Idle TTL vs. keep-forever; rebuild cost vs.
   resource hold; behaviour across daemon restarts.
3. **Network-selector isolation.** `--bootstrap` / `--devnet-manifest` mean "use
   exactly this entrypoint"; the resident client must not mix networks between
   requests (mirror the existing `use_peer_cache` isolation in
   `build_data_client`).
4. **Concurrency.** One shared `Client` vs. a small pool; the adaptive
   controller is per-`Client`, so a single resident client centralizes its
   learning (a plus) but serializes some setup.
5. **Auth surface.** Reuse the node API's localhost auth; confirm CORS lock-down
   already present in `build_router` covers the new routes.

## 6. Scope, effort, and staging

- **Recommended staging:** land ADR-0003 (disk cache) first (done, separate PR);
  then implement **download-only** daemon routes with the wallet-free path
  (open question 1a) as the first increment; add paid-upload routing later once
  secret-handling is agreed.
- **Effort:** ~1–2 weeks for the full feature (resident client, routes, CLI
  dual-path, lifecycle, auth, parity/fallback tests). This RFC exists so the
  direction and the open questions can be agreed **before** that investment.

## 7. Non-goals

- No P2P wire/protocol change, no new network construct, no mutable network
  state.
- Not a replacement for the stateless CLI path — that remains the fallback and
  the always-available default.
- Not streaming-assembly work: the download path already streams one decrypt
  batch at a time (`ant-core/src/data/client/file.rs`), which is convergent with
  our own approach and out of scope here.

## 8. Validation criteria

See ADR-0004 §Validation: parity (daemon-up == daemon-down, byte-identical),
warmth (connect paid once), fallback (no daemon == today), auth (localhost-only,
no secret leakage).
