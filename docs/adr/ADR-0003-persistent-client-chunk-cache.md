# ADR-0003: Persistent on-disk client chunk cache

- **Status:** Proposed
- **Date:** 2026-07-07
- **Decision owners:** aed900
- **Reviewers:** <pending>
- **Supersedes:** none
- **Superseded by:** none
- **Related:** `ant-core/src/data/client/cache.rs` (in-memory `ChunkCache`); `ant-core/src/data/client/{cached_merkle,cached_single}.rs` and `ant-core/src/data/peer_cache.rs` (existing on-disk caches); ADR-0001 (adopt ADRs)

## Context

The `ant` data CLI is **process-per-invocation**: every `ant file download`
builds a fresh `Client`, runs one operation, and exits. The client already has
a chunk cache and consults it first — `chunk_get_from_closest_peers` checks
`chunk_cache().get(address)` with a `compute_address` re-verification before any
network activity (`ant-core/src/data/client/chunk.rs`), and repopulates it on
every successful fetch. But `ChunkCache` is a purely in-memory
`Mutex<LruCache<XorName, Bytes>>` (`ant-core/src/data/client/cache.rs`), held by
value on the `Client`. Because the process exits after each command, **the chunk
cache is discarded every run**, so a repeat download re-fetches every chunk from
the network.

The only warmth that currently survives a process exit is the on-disk *peer
cache* (`data/peer_cache.rs`), the *adaptive snapshot* (`client/adaptive.rs`),
and the *payment-proof* caches (`client/cached_merkle.rs`,
`client/cached_single.rs`). **Chunk content is never persisted.** A warm,
repeated download is therefore no faster than a cold one — it re-walks the DHT
and pays a fresh close-group fetch (and PQC handshake to each new storer) for
data the machine already downloaded moments earlier.

Chunks are immutable and content-addressed (the address is the BLAKE3 hash of
the content, via `compute_address`), which makes a persistent content cache
trivially safe: a cached file either re-hashes to the requested address or it is
discarded. There is no staleness, invalidation, or coherence problem to solve.

## Decision Drivers

- Eliminate the network re-fetch on warm/repeat downloads without changing any
  wire format, protocol message, or network construct.
- Preserve content integrity exactly: a cache hit must be provably equal to a
  correct network response.
- Fit the existing engineering pattern — a persistent, best-effort, atomic
  sibling of caches this crate already ships — rather than introduce a new
  subsystem.
- Bounded, predictable resource cost (RAM and disk), with an off switch.
- Respect the "thin, stateless data CLI" design: no daemon, no resident client,
  no behavioural change when disabled.

## Considered Options

1. **Do nothing.** Warm downloads keep re-fetching from the network. Rejected:
   leaves the largest, most visible client-side latency gap unaddressed.
2. **Grow / persist the in-memory `ChunkCache` via serialization at exit.**
   Rejected: serializing up to gigabytes of chunk bytes on every process exit is
   costly and fragile, and a single blob defeats byte-budget LRU eviction and
   per-chunk integrity checks.
3. **Resident daemon holding a warm `Client` (connection pool + in-memory
   cache) across invocations.** Deferred to a separate proposal: it also removes
   the *cold* connect floor, but is a real architecture change to a deliberately
   thin data CLI and is orthogonal to persisting chunk content. It is a superset
   of, not a substitute for, this decision.
4. **Add a persistent, disk-backed, content-addressed LRU chunk cache as a
   sibling of the in-memory cache (chosen).**

## Decision

Add `DiskChunkCache` (`ant-core/src/data/client/disk_cache.rs`), a persistent
sibling of the in-memory `ChunkCache`:

- **Storage.** Each chunk is a file named by its hex-encoded `XorName` address
  under `config::data_dir()/chunk_cache/` (override with `ANT_CHUNK_CACHE_DIR`).
- **Index.** An in-memory `LruCache<XorName, u64>` (address → on-disk size),
  rebuilt from a directory scan at construction so warmth survives process exit
  and reboot. Index RAM cost ≈ 4096 × ~40 B ≈ 160 KiB.
- **Byte budget.** Default 1 GiB (override `ANT_CHUNK_CACHE_SIZE`; `0` disables
  the cache). LRU eviction runs until the budget is satisfied; chunks larger
  than 25% of the budget are skipped.
- **Integrity.** `compute_address` is re-derived and compared on **every read
  and every write**. A mismatched read deletes and evicts the file; a
  mismatched write is refused. Identical to the in-memory cache's existing
  re-verification, applied to persisted content.
- **Confidentiality.** On Unix the directory is `0o700` and files `0o600`
  (cached content may include private chunks on a shared host).
- **Best-effort.** All I/O failures are logged and fall through to the network;
  nothing in the download path depends on the cache succeeding.

Wire it as `disk_cache: Option<DiskChunkCache>` on `Client`, next to
`chunk_cache`, constructed once. In `chunk_get_from_closest_peers` it is
consulted after the in-memory miss and before the first network walk, and it is
populated at each existing `chunk_cache().put(...)` site. A disk hit is also
promoted into the in-memory cache.

This is purely a client-side, download-path optimization: no wire change, no new
network construct, no mutable network state.

## Consequences

### Positive

- Warm/repeat downloads at every size class are served from local disk +
  decrypt, with zero network round-trips — the network re-fetch is eliminated.
- Content integrity is preserved end to end: a hit is BLAKE3-verified against
  the requested address, so a corrupted or adversarially-planted cache file is
  rejected exactly as a bad network response is.
- Reuses an established pattern (best-effort, atomic, fall-through) already
  present in `cached_merkle`/`cached_single`/`peer_cache`.

### Negative / Trade-offs

- Adds bounded disk usage (default ≤ 1 GiB, LRU-evicted, configurable) and a
  small resident index (~160 KiB RAM).
- Cache files may contain private chunk content; mitigated by `0o600`/`0o700`
  perms and the `ANT_CHUNK_CACHE_SIZE=0` off switch. Users on shared hosts who
  want no on-disk residue disable it.
- First-ever (cold) downloads are unchanged — this targets the warm/repeat
  floor, not the cold connect tax.

### Neutral / Operational

- Two new environment knobs (`ANT_CHUNK_CACHE_DIR`, `ANT_CHUNK_CACHE_SIZE`),
  matching the crate's existing env-config style. No `ClientConfig` field is
  required; the cache self-configures from the environment.
- Cache lives under the platform data dir alongside the other client caches and
  can be wiped independently.

## Validation

- **Unit tests** (in `disk_cache.rs`): round-trip put/get; refuse-to-cache on a
  mismatched address; evict-and-delete on a hash-mismatched read; LRU eviction
  holding the byte budget; skip-if-over-25%-of-budget; index rebuild from a disk
  scan across instances; zero-budget disables the cache.
- **Integration** (their existing cold→warm download bench): upload a size
  matrix, download twice, assert both downloads content-match the source and the
  second performs zero `chunk_get_from_peer` network calls.
- **Re-open trigger:** if private-chunk residue on shared hosts proves a problem
  in practice, revisit defaulting the cache off or adding an opt-in flag rather
  than opt-out.

## Notes for AI-assisted work

This ADR was drafted with AI assistance. It **must not** be marked Accepted
without human review. Accepted ADRs are immutable — supersede rather than edit.
