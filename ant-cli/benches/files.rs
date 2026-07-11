//! Upload/download throughput benchmark for the `ant` CLI.
//!
//! This is an **opt-in** benchmark: it shells out to a release `ant` binary and
//! drives real `ant file upload` / `ant file download` commands against a
//! running local devnet (nodes + an Anvil EVM chain). It reports throughput in
//! `Throughput::Bytes` so criterion prints MiB/s for the self-encryption
//! chunking + network fetch pipeline.
//!
//! ## Prerequisites (all required, or the bench exits early with guidance)
//!
//! 1. A release CLI: `cargo build --release -p ant-cli` (binary at
//!    `target/release/ant`, or set `CARGO_TARGET_DIR`).
//! 2. A local devnet with an EVM chain. `ant-core`'s `LocalDevnet`
//!    (feature `devnet`) writes a devnet manifest JSON describing the bootstrap
//!    peers and EVM contract addresses.
//! 3. `ANT_BENCH_DEVNET_MANIFEST` = path to that manifest JSON.
//! 4. `SECRET_KEY` = a funded EVM private key (defaults to the standard Anvil
//!    deployer key below if unset).
//!
//! Run: `ANT_BENCH_DEVNET_MANIFEST=/path/to/manifest.json \
//!       cargo bench -p ant-cli --bench files`
//!
//! Because it needs live infrastructure, this bench is not wired into the
//! blocking CI matrix; run it manually or in a dedicated perf job.

// Benchmarks may panic/expect on setup failure; that is the desired behaviour.
#![allow(clippy::expect_used)]
#![allow(clippy::panic)]

use std::collections::HashSet;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Duration;

use criterion::{criterion_group, criterion_main, Criterion, SamplingMode, Throughput};
use rand::{thread_rng, RngCore};
use tempfile::tempdir;

/// Standard Anvil/Foundry deployer private key, funded on a local devnet.
const DEFAULT_ANVIL_KEY: &str =
    "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";

/// Env var pointing at the devnet manifest JSON (bootstrap peers + EVM info).
const MANIFEST_ENV: &str = "ANT_BENCH_DEVNET_MANIFEST";

/// File sizes (MiB) to benchmark.
const SIZES_MB: [u64; 2] = [1, 10];

/// criterion sample size — kept small because each sample is a real
/// upload/download round trip against the network.
const SAMPLE_SIZE: usize = 20;

/// Resolve the release `ant` binary path (honours `CARGO_TARGET_DIR`).
fn cli_path() -> PathBuf {
    let mut path = PathBuf::new();
    if let Ok(dir) = std::env::var("CARGO_TARGET_DIR") {
        path.push(dir);
    } else {
        path.push("target");
    }
    path.push("release");
    path.push("ant");
    path
}

/// The shared network selectors every data command needs on a local devnet:
/// `--evm-network local --devnet-manifest <path> --allow-loopback`.
fn network_args(manifest: &str) -> [String; 5] {
    [
        "--evm-network".to_string(),
        "local".to_string(),
        "--devnet-manifest".to_string(),
        manifest.to_string(),
        "--allow-loopback".to_string(),
    ]
}

/// Upload a file publicly and return its hex data-map address.
///
/// Public upload prints `  Address: <hex>`; we parse that line. Client startup
/// (bootstrap + connect) is included in the measured time on purpose — it is a
/// real per-invocation cost of the process-per-command CLI.
fn upload_public(manifest: &str, file: &str) -> String {
    let output = Command::new(cli_path())
        .args(network_args(manifest))
        .args(["file", "upload", "--public", file])
        .output()
        .expect("failed to spawn `ant file upload`");

    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr);
        panic!("upload failed ({}): {err}", output.status);
    }

    let stdout = String::from_utf8(output.stdout).expect("upload stdout not UTF-8");
    let address = stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix("Address:"))
        .map(str::trim)
        .expect("could not find `Address:` line in upload output");
    address.to_string()
}

/// Download each uploaded address to a fresh temp file.
fn download_all(manifest: &str, addresses: &HashSet<String>) {
    let dest_dir = tempdir().expect("failed to create download temp dir");
    for address in addresses {
        let dest = dest_dir.path().join(address);
        let output = Command::new(cli_path())
            .args(network_args(manifest))
            .args(["file", "download", address.as_str()])
            .arg("-o")
            .arg(dest)
            .output()
            .expect("failed to spawn `ant file download`");

        if !output.status.success() {
            let err = String::from_utf8_lossy(&output.stderr);
            panic!("download of {address} failed ({}): {err}", output.status);
        }
    }
}

/// Write `size_mb` MiB of random bytes to `path` (64 KiB buffered blocks).
fn generate_file(path: &Path, size_mb: u64) {
    let mut writer = BufWriter::new(File::create(path).expect("failed to create bench file"));
    let mut rng = thread_rng();
    let mut block = [0u8; 64 * 1024];
    let blocks = size_mb * 1024 * 1024 / block.len() as u64;
    for _ in 0..blocks {
        rng.fill_bytes(&mut block);
        writer
            .write_all(&block)
            .expect("failed to write bench file");
    }
    writer.flush().expect("failed to flush bench file");
}

fn criterion_benchmark(c: &mut Criterion) {
    // Opt-in guard: the bench needs a running devnet + a release binary.
    let cli = cli_path();
    if !cli.exists() {
        eprintln!("skipping: {cli:?} not found — run `cargo build --release -p ant-cli` first");
        return;
    }
    let Ok(manifest) = std::env::var(MANIFEST_ENV) else {
        eprintln!(
            "skipping: set {MANIFEST_ENV}=<devnet manifest json> to run the throughput bench \
             (needs a local devnet + Anvil)"
        );
        return;
    };
    if std::env::var("SECRET_KEY").is_err() {
        // Set once, before criterion spawns worker threads (no data race).
        // `set_var` is safe on this crate's 2021 edition.
        std::env::set_var("SECRET_KEY", DEFAULT_ANVIL_KEY);
    }

    let source_dir = tempdir().expect("failed to create bench source dir");
    let mut all_addresses = HashSet::new();
    let mut total_bytes: u64 = 0;

    for &size_mb in &SIZES_MB {
        // Pre-generate distinct files so repeated upload iterations never
        // re-upload identical content (which would be deduplicated).
        let files: Vec<PathBuf> = (0..SAMPLE_SIZE + 2)
            .map(|idx| {
                let path = source_dir.path().join(format!("rand_{size_mb}mb_{idx}"));
                generate_file(&path, size_mb);
                path
            })
            .collect();
        let mut file_iter = files.iter();

        let mut group = c.benchmark_group(format!("upload_{size_mb}MiB"));
        group.sampling_mode(SamplingMode::Flat);
        group.warm_up_time(Duration::from_secs(5));
        group.measurement_time(Duration::from_secs(5));
        group.sample_size(SAMPLE_SIZE);
        group.throughput(Throughput::Bytes(size_mb * 1024 * 1024));
        group.bench_function("ant file upload --public", |b| {
            b.iter(|| {
                let file = file_iter.next().expect("ran out of pre-generated files");
                let address = upload_public(&manifest, file.to_str().expect("non-UTF-8 path"));
                all_addresses.insert(address);
            })
        });
        group.finish();

        total_bytes += size_mb * 1024 * 1024 * all_addresses.len() as u64;
    }

    let mut group = c.benchmark_group("download_all");
    group.sampling_mode(SamplingMode::Flat);
    group.warm_up_time(Duration::from_secs(5));
    group.measurement_time(Duration::from_secs(10));
    group.sample_size(SAMPLE_SIZE / 2);
    group.throughput(Throughput::Bytes(total_bytes));
    group.bench_function("ant file download", |b| {
        b.iter(|| download_all(&manifest, &all_addresses))
    });
    group.finish();
}

criterion_group!(benches, criterion_benchmark);
criterion_main!(benches);
