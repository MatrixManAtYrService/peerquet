//! The dev commands. `cargo xtask <name>`; the Nix shell has each under its
//! bare name.
//!
//!   dist       build the browser bundle into dist/
//!   fixtures   write the sample Parquet file into fixtures/
//!   dev        dist + fixtures + their manifest and pointer, then serve both at http://127.0.0.1:8787/
//!   check      formatting, lints and tests

use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{Context, Result, bail};

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .to_path_buf()
}

fn cargo(args: &[&str]) -> Result<()> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let status = Command::new(cargo)
        .args(args)
        .current_dir(root())
        .status()?;
    if !status.success() {
        bail!("cargo {} failed", args.join(" "));
    }
    Ok(())
}

/// The wasm module and its JS glue in dist/pkg/, the page beside them.
/// wasm-bindgen runs as a library, so its version is always the one the
/// module was built against.
fn dist() -> Result<()> {
    cargo(&[
        "build",
        "--package",
        "peerquet-web",
        "--target",
        "wasm32-unknown-unknown",
        "--release",
    ])?;
    let dist = root().join("dist");
    let wasm = root().join("target/wasm32-unknown-unknown/release/peerquet_web.wasm");
    let mut bindgen = wasm_bindgen_cli_support::Bindgen::new();
    bindgen
        .input_path(&wasm)
        .web(true)?
        .out_name("peerquet")
        .generate(dist.join("pkg"))?;
    for entry in std::fs::read_dir(root().join("web"))? {
        let entry = entry?;
        std::fs::copy(entry.path(), dist.join(entry.file_name()))?;
    }
    let size = std::fs::metadata(dist.join("pkg/peerquet_bg.wasm"))?.len();
    println!(
        "dist/ ready; the wasm module is {:.1} MB",
        size as f64 / 1048576.0
    );
    Ok(())
}

/// fixtures/events.parquet: 2M rows shaped like a swarm history (a torrent
/// id, an hour, scrambled seeder and leecher counts), sorted by (tid, ts) in 100k-row groups and
/// zstd-compressed, as the ATor store writes its files.
#[tokio::main(flavor = "current_thread")]
async fn fixtures() -> Result<()> {
    let dir = root().join("fixtures");
    std::fs::create_dir_all(&dir)?;
    let out = dir.join("events.parquet");
    let ctx = datafusion::prelude::SessionContext::new();
    let sql = format!(
        "copy (
           select (value / 2000)::int as tid,
                  to_timestamp_seconds(1766000000 + (value % 2000) * 3600) as ts,
                  ((value * 2654435761) % 4294967291 % 500)::int as seeders,
                  ((value * 2246822519) % 4294967291 % 60)::int as leechers
           from generate_series(0, 1999999) order by 1, 2
         ) to '{}' stored as parquet
         options ('format.compression' 'zstd(3)', 'format.max_row_group_size' '100000')",
        out.display()
    );
    ctx.sql(&sql)
        .await?
        .collect()
        .await
        .context("writing the fixture")?;
    println!(
        "{}: {:.1} MB",
        out.display(),
        std::fs::metadata(&out)?.len() as f64 / 1048576.0
    );
    Ok(())
}

fn dev() -> Result<()> {
    dist()?;
    if !root().join("fixtures/events.parquet").exists() {
        fixtures()?;
    }
    let cli = ["run", "--package", "peerquet-cli", "--"];
    cargo(&[&cli[..], &["manifest", "fixtures"]].concat())?;
    // Addresses relative to the pointer, so the page works on any port.
    let pointer = [
        "pointer",
        "fixtures",
        "--base",
        "data/",
        "--tracker",
        "tracker",
        "--out",
        "dist/pointer.json",
    ];
    cargo(&[&cli[..], &pointer[..]].concat())?;
    cargo(&[
        "run",
        "--package",
        "peerquet-cli",
        "--",
        "serve",
        "--site",
        "dist",
        "--data",
        "fixtures",
    ])
}

fn check() -> Result<()> {
    cargo(&["fmt", "--all", "--check"])?;
    cargo(&[
        "clippy",
        "--workspace",
        "--all-targets",
        "--",
        "-D",
        "warnings",
    ])?;
    cargo(&["test", "--workspace"])
}

fn main() -> Result<()> {
    match std::env::args().nth(1).as_deref() {
        Some("dist") => dist(),
        Some("fixtures") => fixtures(),
        Some("dev") => dev(),
        Some("check") => check(),
        _ => bail!("usage: cargo xtask <dist | fixtures | dev | check>"),
    }
}
