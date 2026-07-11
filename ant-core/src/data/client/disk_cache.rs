//! Persistent on-disk chunk cache.
//!
//! A disk-backed sibling of the in-memory [`ChunkCache`](super::cache::ChunkCache).
//! When a chunk is fetched from the network it is written to a cache directory
//! so that a *later process* — the CLI is process-per-invocation, so every
//! `ant file download` otherwise starts with an empty in-memory cache — can
//! serve the same content-addressed chunk from local disk instead of
//! re-walking the DHT and paying a fresh close-group fetch.
//!
//! It is the persistent counterpart of the payment-proof caches already
//! shipped in this module (`cached_merkle`, `cached_single`) and the on-disk
//! peer cache
//! ([`peer_cache`](crate::data::peer_cache)) — the same best-effort,
//! atomic-write, fall-through-to-network pattern, applied to chunk content.
//!
//! ## Integrity
//!
//! Chunks are immutable and content-addressed: the address is the BLAKE3 hash
//! of the content (see [`compute_address`]). This cache re-derives that address
//! and compares it on **every read and every write**, so a corrupted,
//! truncated, or adversarially-planted cache file is rejected exactly as a bad
//! network response would be. A cache hit is therefore provably equal to the
//! chunk the caller asked for; there is no staleness or poisoning vector, and
//! the network's content-integrity guarantee is preserved end to end.
//!
//! ## Design
//!
//! - Chunks are stored as individual files named by their hex-encoded address
//!   under `config::data_dir()/chunk_cache/` (override with
//!   [`CACHE_DIR_ENV`]).
//! - An in-memory LRU index tracks cached addresses and their on-disk sizes,
//!   enabling O(1) eviction decisions without scanning the filesystem. The
//!   index is rebuilt from a directory scan at startup, so warmth survives
//!   process exit and reboot.
//! - A byte budget (default 1 GiB, override with [`CACHE_SIZE_ENV`]; `0`
//!   disables the cache) triggers LRU eviction when exceeded.
//! - On Unix the directory is created `0o700` and files are written `0o600`,
//!   because cached content may include private chunks on a shared host.
//! - Thread-safe: the LRU index is guarded by a [`tokio::sync::Mutex`] so
//!   parallel chunk-fetch tasks can share one cache.
//!
//! ## Failure handling
//!
//! Every disk I/O failure is logged at a low level and otherwise ignored — the
//! cache is a pure optimization. If the directory cannot be created, a read
//! fails, or a write fails, the chunk is simply served from (or re-fetched
//! over) the network. Nothing in the download path depends on the cache
//! succeeding.

use crate::config;
use ant_protocol::{compute_address, XorName};
use bytes::Bytes;
use lru::LruCache;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::Mutex;
use tracing::{debug, trace, warn};

/// Default maximum cache size in bytes (1 GiB).
const DEFAULT_MAX_CACHE_BYTES: u64 = 1024 * 1024 * 1024;

/// Cache directory name under [`config::data_dir()`].
const CACHE_DIR_NAME: &str = "chunk_cache";

/// Maximum number of entries tracked in the in-memory LRU index.
///
/// With ~4 MiB chunks, 4096 entries cover ~16 GiB — well above the default
/// 1 GiB byte budget — so the byte budget, not this count, is the binding
/// constraint in practice. For tiny entries (data maps ~1 KiB) it allows
/// tracking far more entries than the byte budget will ever hold.
const MAX_LRU_ENTRIES: usize = 4096;

/// Environment variable overriding the cache directory path.
pub const CACHE_DIR_ENV: &str = "ANT_CHUNK_CACHE_DIR";

/// Environment variable overriding the maximum cache size in bytes. `0`
/// disables the cache entirely.
pub const CACHE_SIZE_ENV: &str = "ANT_CHUNK_CACHE_SIZE";

/// A disk-backed, content-addressed LRU chunk cache.
///
/// Chunks are stored as files in a flat directory, indexed by an in-memory LRU
/// map of `address -> on-disk size`. The LRU ordering is updated on every
/// [`get`](Self::get) and [`put`](Self::put), so the least-recently-used chunk
/// is always the eviction candidate. Cheaply cloneable (interior [`Arc`]).
#[derive(Clone)]
pub struct DiskChunkCache {
    inner: Arc<DiskChunkCacheInner>,
}

struct DiskChunkCacheInner {
    /// Path to the cache directory on disk.
    cache_dir: PathBuf,
    /// Maximum total size of all cached chunks, in bytes.
    max_bytes: u64,
    /// In-memory LRU index (`address -> on-disk size`), guarded by an async
    /// mutex for concurrent access.
    index: Mutex<LruState>,
}

/// Mutable state behind the async mutex.
struct LruState {
    /// LRU map from chunk address to its on-disk size.
    lru: LruCache<XorName, u64>,
    /// Running total of bytes used by all cached chunks.
    current_bytes: u64,
}

impl DiskChunkCache {
    /// Create a disk chunk cache from environment / platform defaults,
    /// rebuilding the in-memory index from a scan of the cache directory.
    ///
    /// Returns `None` — disabling the cache — when the byte budget is `0`
    /// (via [`CACHE_SIZE_ENV`]), when the data directory cannot be resolved,
    /// or when the cache directory cannot be created. The cache is optional
    /// and none of these outcomes block client startup.
    #[must_use]
    pub fn new() -> Option<Self> {
        let max_bytes = resolve_max_bytes();
        if max_bytes == 0 {
            debug!("Disk chunk cache disabled ({CACHE_SIZE_ENV}=0)");
            return None;
        }
        let cache_dir = resolve_cache_dir()?;
        Self::new_in(cache_dir, max_bytes)
    }

    /// Create a disk chunk cache rooted at `cache_dir` with an explicit byte
    /// budget, rebuilding the index from a directory scan.
    ///
    /// Returns `None` when `max_bytes` is `0` (disabled) or the directory
    /// cannot be created. Separated from [`new`](Self::new) so tests can drive
    /// an explicit temp directory without touching process-global env vars.
    fn new_in(cache_dir: PathBuf, max_bytes: u64) -> Option<Self> {
        if max_bytes == 0 {
            return None;
        }

        // Create the cache directory with restricted permissions on Unix:
        // cached content may include private chunks on a shared host.
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            if let Err(e) = std::fs::DirBuilder::new()
                .recursive(true)
                .mode(0o700)
                .create(&cache_dir)
            {
                warn!(
                    "Failed to create chunk cache directory {cache_dir:?}: {e}. Disk cache disabled."
                );
                return None;
            }
        }
        #[cfg(not(unix))]
        {
            if let Err(e) = std::fs::create_dir_all(&cache_dir) {
                warn!(
                    "Failed to create chunk cache directory {cache_dir:?}: {e}. Disk cache disabled."
                );
                return None;
            }
        }

        // Scan existing files to rebuild the LRU index. Sort by modification
        // time (oldest first) so the LRU ordering approximates access recency
        // after a restart — the oldest files become the first eviction
        // candidates.
        let mut entries: Vec<(XorName, u64, std::time::SystemTime)> = Vec::new();
        match std::fs::read_dir(&cache_dir) {
            Ok(dir_iter) => {
                for entry in dir_iter.flatten() {
                    if let Some(addr) = parse_cache_filename(&entry.file_name()) {
                        if let Ok(meta) = entry.metadata() {
                            let size = meta.len();
                            let modified = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                            entries.push((addr, size, modified));
                        }
                    }
                }
            }
            Err(e) => {
                warn!(
                    "Failed to scan chunk cache directory {cache_dir:?}: {e}. Starting with empty index."
                );
            }
        }
        entries.sort_by_key(|(_, _, mtime)| *mtime);

        // INVARIANT: `MAX_LRU_ENTRIES` is a non-zero compile-time constant, so
        // `NonZeroUsize::new` is total over it. The `const` block forces
        // compile-time evaluation — a regression to zero would fail the build.
        let mut lru = LruCache::new(
            const { NonZeroUsize::new(MAX_LRU_ENTRIES).expect("MAX_LRU_ENTRIES must be > 0") },
        );
        let mut current_bytes: u64 = 0;
        for (addr, size, _) in &entries {
            lru.put(*addr, *size);
            current_bytes = current_bytes.saturating_add(*size);
        }

        debug!(
            "Disk chunk cache at {cache_dir:?}: {} entries, {:.1} MiB / {:.1} MiB",
            entries.len(),
            current_bytes as f64 / (1024.0 * 1024.0),
            max_bytes as f64 / (1024.0 * 1024.0),
        );

        Some(Self {
            inner: Arc::new(DiskChunkCacheInner {
                cache_dir,
                max_bytes,
                index: Mutex::new(LruState { lru, current_bytes }),
            }),
        })
    }

    /// Load a chunk from the disk cache.
    ///
    /// Returns `Some(Bytes)` when the chunk is cached, readable, and its
    /// content re-hashes to `address`; otherwise `None`. A file whose content
    /// does not match its address (corruption / tampering) is deleted and
    /// evicted, and a hit promotes the entry to most-recently-used.
    pub async fn get(&self, address: &XorName) -> Option<Bytes> {
        // Fast path: a miss in the index avoids all disk I/O.
        {
            let mut state = self.inner.index.lock().await;
            state.lru.get(address)?; // promotes to most-recently-used
        }

        let file_path = self.chunk_path(address);
        match tokio::fs::read(&file_path).await {
            Ok(data) => {
                // Re-verify the content address. A corrupted or tampered file
                // must never be served as valid chunk data — that would defeat
                // content-address integrity.
                if compute_address(&data) != *address {
                    warn!(
                        address = %hex::encode(&address[..8]),
                        "disk_cache_hash_mismatch: cached file does not match address, removing"
                    );
                    self.evict(address).await;
                    let _ = tokio::fs::remove_file(&file_path).await;
                    return None;
                }
                trace!(address = %hex::encode(&address[..8]), size = data.len(), "disk_cache_hit");
                Some(Bytes::from(data))
            }
            Err(e) => {
                // File vanished (e.g. manual cleanup). Drop it from the index.
                trace!(
                    address = %hex::encode(&address[..8]),
                    error = %e,
                    "disk_cache_miss (file unreadable, removing from index)"
                );
                self.evict(address).await;
                None
            }
        }
    }

    /// Store a chunk in the disk cache.
    ///
    /// Refuses to cache data whose content address does not match `address`.
    /// If the chunk is already cached this is a no-op that promotes it in the
    /// LRU; otherwise the chunk is written and LRU eviction runs until the
    /// byte budget is satisfied. Best-effort: any I/O failure leaves the cache
    /// unchanged and is logged, never surfaced.
    pub async fn put(&self, address: &XorName, data: &[u8]) {
        let size = data.len() as u64;

        // Verify the content address before storing. This prevents caching
        // mis-addressed data that the get-path would then reject on every read.
        if compute_address(data) != *address {
            warn!(
                address = %hex::encode(&address[..8]),
                "disk_cache_put_hash_mismatch: content does not match address, refusing to cache"
            );
            return;
        }

        // Skip chunks larger than 25% of the budget: they evict too much for
        // too little hit-rate benefit.
        if size > self.inner.max_bytes / 4 {
            trace!(address = %hex::encode(&address[..8]), size, "disk_cache_skip (chunk too large)");
            return;
        }

        {
            let mut state = self.inner.index.lock().await;

            // Already cached? Promote and return.
            if state.lru.get(address).is_some() {
                trace!(address = %hex::encode(&address[..8]), "disk_cache_put (already cached)");
                return;
            }

            // Evict least-recently-used entries until there is room.
            while state.current_bytes + size > self.inner.max_bytes {
                if let Some((evict_addr, evict_size)) = state.lru.pop_lru() {
                    state.current_bytes = state.current_bytes.saturating_sub(evict_size);
                    // Fire-and-forget delete: an orphaned file is untracked by
                    // the index and cleaned up on the next startup scan.
                    let _ = std::fs::remove_file(self.chunk_path(&evict_addr));
                    trace!(
                        address = %hex::encode(&evict_addr[..8]),
                        freed_bytes = evict_size,
                        "disk_cache_evict"
                    );
                } else {
                    // LRU empty but still over budget — only possible if a
                    // single chunk exceeds the whole budget, already guarded
                    // above. Break to avoid an infinite loop.
                    break;
                }
            }
        }

        // Write to disk FIRST, then index on success, so the index never
        // references a file that does not exist.
        let file_path = self.chunk_path(address);
        if let Err(e) = tokio::fs::write(&file_path, data).await {
            warn!(address = %hex::encode(&address[..8]), error = %e, "disk_cache_write_failed");
            return;
        }

        // Restrict permissions to owner-only on Unix (private-chunk hygiene).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Err(e) =
                std::fs::set_permissions(&file_path, std::fs::Permissions::from_mode(0o600))
            {
                trace!(address = %hex::encode(&address[..8]), error = %e, "disk_cache_chmod_failed");
            }
        }

        let mut state = self.inner.index.lock().await;
        // Re-check: a concurrent put may have inserted while we were writing.
        if state.lru.get(address).is_none() {
            state.lru.put(*address, size);
            state.current_bytes = state.current_bytes.saturating_add(size);
        }
        trace!(address = %hex::encode(&address[..8]), size, "disk_cache_put");
    }

    /// The configured maximum cache size, in bytes.
    #[must_use]
    pub fn max_bytes(&self) -> u64 {
        self.inner.max_bytes
    }

    /// The cache directory path.
    #[must_use]
    pub fn cache_dir(&self) -> &Path {
        &self.inner.cache_dir
    }

    // ---- internal helpers ----

    /// Drop an entry from the in-memory index, adjusting the byte total.
    async fn evict(&self, address: &XorName) {
        let mut state = self.inner.index.lock().await;
        if let Some(size) = state.lru.pop(address) {
            state.current_bytes = state.current_bytes.saturating_sub(size);
        }
    }

    /// The on-disk path for a chunk address.
    fn chunk_path(&self, address: &XorName) -> PathBuf {
        self.inner.cache_dir.join(hex::encode(address))
    }

    /// Number of indexed entries. Test-only.
    #[cfg(test)]
    async fn entry_count(&self) -> usize {
        self.inner.index.lock().await.lru.len()
    }

    /// Total bytes tracked by the index. Test-only.
    #[cfg(test)]
    async fn used_bytes(&self) -> u64 {
        self.inner.index.lock().await.current_bytes
    }
}

impl std::fmt::Debug for DiskChunkCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DiskChunkCache")
            .field("cache_dir", &self.inner.cache_dir)
            .field("max_bytes", &self.inner.max_bytes)
            .finish()
    }
}

/// Parse a cache filename (hex-encoded 32-byte address) back into an address.
fn parse_cache_filename(name: &std::ffi::OsStr) -> Option<XorName> {
    let bytes = hex::decode(name.to_str()?).ok()?;
    <[u8; 32]>::try_from(bytes.as_slice()).ok()
}

/// Resolve the cache directory from the environment or platform data dir.
fn resolve_cache_dir() -> Option<PathBuf> {
    if let Ok(dir) = std::env::var(CACHE_DIR_ENV) {
        return Some(PathBuf::from(dir));
    }
    match config::data_dir() {
        Ok(data_dir) => Some(data_dir.join(CACHE_DIR_NAME)),
        Err(e) => {
            warn!("Cannot resolve data dir for chunk cache: {e}. Disk cache disabled.");
            None
        }
    }
}

/// Resolve the maximum cache size from the environment or the default.
///
/// A value of `0` is honoured (it disables the cache); an unparseable value
/// falls back to the default.
fn resolve_max_bytes() -> u64 {
    match std::env::var(CACHE_SIZE_ENV) {
        Ok(val) => val.parse::<u64>().unwrap_or_else(|_| {
            warn!(
                "Invalid {CACHE_SIZE_ENV}='{val}', using default {DEFAULT_MAX_CACHE_BYTES} bytes"
            );
            DEFAULT_MAX_CACHE_BYTES
        }),
        Err(_) => DEFAULT_MAX_CACHE_BYTES,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    /// Build a content-addressed test chunk: `(compute_address(data), data)`.
    /// Using `compute_address` (not a bare BLAKE3) keeps the address in lock
    /// step with the put/get verification regardless of its internals.
    fn test_chunk(seed: u8, size: usize) -> (XorName, Vec<u8>) {
        let data: Vec<u8> = (0..size).map(|i| seed.wrapping_add(i as u8)).collect();
        (compute_address(&data), data)
    }

    #[tokio::test]
    async fn round_trip_put_then_get() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cache = DiskChunkCache::new_in(tmp.path().to_path_buf(), 10_000).unwrap();

        assert_eq!(cache.entry_count().await, 0);
        let (addr, data) = test_chunk(0xAB, 256);
        cache.put(&addr, &data).await;

        assert_eq!(cache.entry_count().await, 1);
        assert_eq!(cache.used_bytes().await, 256);
        assert_eq!(cache.get(&addr).await.as_deref(), Some(data.as_slice()));

        // Miss for an unknown address.
        assert!(cache.get(&[9u8; 32]).await.is_none());
    }

    #[tokio::test]
    async fn duplicate_put_is_noop() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cache = DiskChunkCache::new_in(tmp.path().to_path_buf(), 10_000).unwrap();

        let (addr, data) = test_chunk(0xFF, 200);
        cache.put(&addr, &data).await;
        cache.put(&addr, &data).await;

        assert_eq!(cache.entry_count().await, 1);
        assert_eq!(cache.used_bytes().await, 200);
    }

    #[tokio::test]
    async fn refuses_put_with_mismatched_address() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cache = DiskChunkCache::new_in(tmp.path().to_path_buf(), 10_000).unwrap();

        let (_real_addr, data) = test_chunk(0x11, 128);
        let wrong_addr = [0u8; 32]; // not the content address of `data`
        cache.put(&wrong_addr, &data).await;

        assert_eq!(
            cache.entry_count().await,
            0,
            "mis-addressed put must be refused"
        );
        assert!(cache.get(&wrong_addr).await.is_none());
    }

    #[tokio::test]
    async fn get_evicts_on_hash_mismatch() {
        let tmp = tempfile::TempDir::new().unwrap();
        let cache = DiskChunkCache::new_in(tmp.path().to_path_buf(), 10_000).unwrap();

        let (addr, data) = test_chunk(0x22, 128);
        cache.put(&addr, &data).await;
        assert_eq!(cache.entry_count().await, 1);

        // Tamper with the on-disk file so its content no longer matches addr.
        let path = cache.cache_dir().join(hex::encode(addr));
        tokio::fs::write(&path, b"tampered-content-does-not-match")
            .await
            .unwrap();

        // The read detects the mismatch, returns None, and evicts the entry.
        assert!(cache.get(&addr).await.is_none());
        assert_eq!(cache.entry_count().await, 0);
        assert!(!path.exists(), "corrupted cache file must be deleted");
    }

    #[tokio::test]
    async fn lru_eviction_respects_byte_budget() {
        let tmp = tempfile::TempDir::new().unwrap();
        // 1000-byte budget; 100-byte chunks → at most 10 fit.
        let cache = DiskChunkCache::new_in(tmp.path().to_path_buf(), 1000).unwrap();

        for seed in 0u8..20 {
            let (addr, data) = test_chunk(seed, 100);
            cache.put(&addr, &data).await;
        }

        assert!(cache.used_bytes().await <= 1000, "byte budget must hold");
        assert!(
            cache.entry_count().await <= 10,
            "entry count bounded by budget"
        );
    }

    #[tokio::test]
    async fn skips_chunks_over_quarter_budget() {
        let tmp = tempfile::TempDir::new().unwrap();
        // 400-byte budget → 25% cap is 100 bytes.
        let cache = DiskChunkCache::new_in(tmp.path().to_path_buf(), 400).unwrap();

        let (addr, data) = test_chunk(0x01, 200); // > 25% of 400
        cache.put(&addr, &data).await;

        assert_eq!(cache.entry_count().await, 0);
        assert!(cache.get(&addr).await.is_none());
    }

    #[tokio::test]
    async fn index_rebuilds_from_disk_scan() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path().to_path_buf();
        let (addr, data) = test_chunk(0xDE, 300);

        // First instance writes a chunk, then drops.
        {
            let cache = DiskChunkCache::new_in(dir.clone(), 10_000).unwrap();
            cache.put(&addr, &data).await;
        }

        // A fresh instance rebuilds the index from the directory scan and
        // serves the chunk without any network activity.
        let cache = DiskChunkCache::new_in(dir, 10_000).unwrap();
        assert_eq!(cache.entry_count().await, 1);
        assert_eq!(cache.get(&addr).await.as_deref(), Some(data.as_slice()));
    }

    #[test]
    fn zero_budget_disables_cache() {
        let tmp = tempfile::TempDir::new().unwrap();
        assert!(
            DiskChunkCache::new_in(tmp.path().to_path_buf(), 0).is_none(),
            "a zero byte budget must disable the cache"
        );
    }
}
