# ADR-0004: Daemon-hosted resident data client (design-stage)

- **Status:** Proposed
- **Date:** 2026-07-07
- **Decision owners:** aed900
- **Reviewers:** <pending>
- **Supersedes:** none
- **Superseded by:** none
- **Related:** ADR-0003 (persistent on-disk chunk cache); `docs/design/daemon-hosted-data-client.md` (full RFC); `ant-core/src/node/daemon/` (existing node daemon)

> **This ADR is design-stage.** It records a *proposed architectural
> direction* and the trade-offs to weigh before any code is written. It is not
> backed by a code-complete PR. Its purpose is to get the direction reviewed
> before investing in implementation. The companion `docs/design/…` RFC carries
> the interface sketch.

## Context

The `ant` data CLI is process-per-invocation. Every `ant file download` builds a
fresh `Client`, and `Client` construction runs a full network bootstrap before
the first byte is fetched: serial-then-concurrent dials of up to
`CLIENT_BOOTSTRAP_TARGET` peers, each a QUIC + ML-KEM-768/ML-DSA-65 handshake +
identity exchange, followed by a DHT self-lookup (`ant-cli/src/main.rs:196-284`,
`ant-core/src/data/network.rs`). On localhost the RTT is ~0, so this floor is
essentially **PQC-handshake CPU + sequential identity exchanges + one DHT walk**,
paid on *every* invocation — a per-command *cold connect tax* of roughly half a
second that no cache on the data path can remove, because it is paid before the
first fetch and again for each new storer.

ADR-0003 (persistent on-disk chunk cache) removes the *warm re-fetch* cost, but
it cannot remove this *cold connect tax*: a first-ever fetch still bootstraps.
Only **connection reuse across invocations** removes it.

The project already runs a long-lived local **daemon** with a localhost REST API
(`ant-core/src/node/daemon/{server,mod}.rs`), but today it only manages
`antnode` processes — it does not host a data `Client`. The design principles
(`CLAUDE.md` §1 "logic in ant-core", §7 "REST API is the primary integration
point") already point at "thin CLI, resident logic behind a localhost REST API."

## Decision Drivers

- Remove the per-invocation cold connect/bootstrap tax on data operations, which
  no data-path cache can address.
- Keep the client's connection pool **and** in-memory chunk cache warm across CLI
  calls.
- Reuse the daemon and dual-path CLI patterns the project already ships, rather
  than introduce a new resident process or a new network construct.
- Preserve the "thin CLI, logic in ant-core, REST is the integration surface"
  principles and the option of a fully stateless data path.
- Localhost-only, authenticated, opt-in — never a silent behavioural change.

## Considered Options

1. **Status quo (stateless CLI).** Every data op bootstraps. Rejected as the
   long-term answer: leaves the cold floor permanently, but retained as the
   mandatory **fallback path** (see Decision).
2. **A separate, data-only resident daemon.** Rejected: duplicates the lifecycle,
   port-file, PID, and auth machinery the node daemon already has.
3. **Host a resident `ant_core::data::Client` inside the existing node daemon,
   expose data REST routes, and have the CLI post to it when running and fall
   back to the in-process path when not (chosen, design-stage).**

## Decision (proposed)

Host one resident `ant_core::data::Client` inside the existing daemon and expose
localhost REST routes for the data operations the CLI already performs:

- **Resident client.** The daemon lazily constructs and holds a `Client` (its
  `Network` connection pool + in-memory `ChunkCache` stay warm) behind the
  existing `AppState`. A lifecycle/idle-eviction policy governs when it is built
  and dropped.
- **REST routes.** Add `POST /api/v1/data/file/upload`,
  `POST /api/v1/data/file/download`, `GET/POST /api/v1/data/chunk/{addr}`, etc.,
  mirroring the CLI's current `ant file`/`ant chunk` surface, reusing the
  daemon's existing `axum` server, CORS lock-down, and OpenAPI self-description.
- **CLI dual-path.** `ant file`/`ant chunk` post to the daemon when it is running
  and **fall back cleanly** to the current in-process `build_data_client` path
  when it is not — exactly the daemon-vs-direct routing `ant node add` already
  uses.
- **Auth & scope.** Bind localhost only (as the node API already is); require the
  daemon's existing localhost auth on the new data routes. Wallet/`SECRET_KEY`
  handling for paid uploads is resolved explicitly (client-supplied per request
  vs. daemon-held) — a first-class open question, see the RFC.

No change to the P2P wire protocol, no new network construct, no mutable network
state. Combined with ADR-0003 this reproduces the full warm profile (cold
connect paid once, warm fetches served locally).

## Consequences

### Positive

- Removes the cold connect/bootstrap tax on data ops once the daemon is warm; a
  back-to-back second download pays connect cost zero times.
- Reuses the existing daemon, REST server, dual-path CLI, and lifecycle
  machinery — no new resident process.
- Superset of ADR-0003's warm win, with no wire change and integrity unchanged.

### Negative / Trade-offs

- Real architecture change to a deliberately-thin, stateless data CLI. Adds a
  resident `Client` (connection pool + cache, a few MiB), a client lifecycle /
  idle-eviction policy in the daemon, and REST auth on new data routes.
- Wallet/secret-key handling for paid uploads through a resident daemon is a
  genuine security-design question (never log or persist the key; prefer
  per-request client-signed payment or an explicit, scoped hand-off).
- Larger review + test surface than a mechanical patch; must ship behind an
  opt-in with a clean fallback so the stateless path always remains.

### Neutral / Operational

- The daemon gains a new responsibility (data serving) alongside node
  management; its resource footprint and restart semantics change accordingly.
- Effort estimate: ~1–2 weeks (resident client, REST routes, CLI dual-path,
  lifecycle, auth, tests) — hence proposed as a direction to agree *before*
  implementation.

## Validation

Before this ADR could move beyond Proposed, an implementation must demonstrate:

- **Parity:** daemon-up and daemon-down paths produce byte-identical results
  (same content, same `sha256`) for upload and download.
- **Warmth:** back-to-back small-file downloads through the daemon pay the
  connect cost once, not per invocation.
- **Fallback:** with no daemon running, the CLI transparently uses the in-process
  path and behaves exactly as today.
- **Auth:** data routes reject non-localhost / unauthenticated callers; no secret
  key is logged or persisted.

## Notes for AI-assisted work

This ADR was drafted with AI assistance and is **design-stage**. It **must not**
be marked Accepted without human review, and no implementation should be assumed
approved by its existence. Accepted ADRs are immutable — supersede rather than
edit.
