//! `peerquet manifest <dir>`: describe a folder so readers can check what
//! they fetch from it (see publish.rs).
//! `peerquet serve`: the page at /, the data files under /data/ (both as
//! static files with HTTP range support), and a tracker at /tracker (see
//! tracker.rs).
//! `peerquet seed <dir>`: serve the folder to peers over WebRTC (see
//! seed.rs).
//! `peerquet tracker`: the tracker alone.
//! `peerquet pointer <dir>`: the small file that tells readers which
//! snapshot is current, and `peerquet keygen` for a key to sign it with
//! (see pointer.rs).

use std::net::SocketAddr;
use std::path::PathBuf;

use anyhow::Result;
use axum::Router;
use clap::{Parser, Subcommand};
use tower_http::services::ServeDir;

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write a folder's manifest and block hashes into its .peerquet/ folder.
    Manifest {
        dir: PathBuf,
        /// The snapshot's name (default: the folder's).
        #[arg(long)]
        name: Option<String>,
        /// Also list each file: its first piece number, its length in
        /// blocks and in bytes, and its path, in piece order.
        #[arg(long)]
        list: bool,
    },
    /// Serve a built page and a folder of data files.
    Serve {
        /// The built page (the output of `cargo xtask dist`).
        #[arg(long, env = "PEERQUET_SITE", default_value = "dist")]
        site: PathBuf,
        /// The folder served at /data/.
        #[arg(long, default_value = "fixtures")]
        data: PathBuf,
        #[arg(long, default_value = "127.0.0.1:8787")]
        listen: SocketAddr,
    },
    /// Serve a folder `peerquet manifest` has described to peers, over
    /// WebRTC, for as long as it runs.
    Seed {
        dir: PathBuf,
        /// Where readers find peers (a WebTorrent tracker's ws: or wss: URL).
        /// Repeatable.
        #[arg(long = "tracker", required = true)]
        trackers: Vec<String>,
        /// The UDP port to listen on (default: any). Fix it to open it in a
        /// firewall or forward it.
        #[arg(long, default_value_t = 0)]
        udp_port: u16,
        /// An address this machine is reachable at that it can't see for
        /// itself (the public side of a port forward). Repeatable.
        #[arg(long = "public")]
        public: Vec<std::net::IpAddr>,
        #[arg(long, default_value_t = 200)]
        max_peers: usize,
    },
    /// Write the pointer to a folder's current snapshot: what a page is given.
    Pointer {
        /// A folder `peerquet manifest` has described.
        dir: PathBuf,
        /// Where readers find peers (a WebTorrent tracker's wss: URL). Repeatable.
        #[arg(long = "tracker")]
        trackers: Vec<String>,
        /// Where the folder is served over HTTP, ending in `/`. Repeatable:
        /// each is a mirror. May be relative to where the pointer is served.
        #[arg(long = "base")]
        bases: Vec<String>,
        /// A STUN server for readers behind NAT (stun:host:port). Repeatable.
        #[arg(long = "stun")]
        stun: Vec<String>,
        /// The pointer's sequence number (default: the time now, in seconds).
        #[arg(long)]
        seq: Option<u64>,
        /// A key file from `peerquet keygen`, to sign the pointer with.
        #[arg(long)]
        key: Option<PathBuf>,
        /// Where to write it (default: standard output).
        #[arg(long)]
        out: Option<PathBuf>,
    },
    /// Make a key for signing pointers: the secret goes in the file, and the
    /// public key (what pages are given) is printed.
    Keygen { file: PathBuf },
    /// Run only a tracker, where browsers reading the same snapshot find
    /// each other.
    Tracker {
        #[arg(long, default_value = "127.0.0.1:8788")]
        listen: SocketAddr,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Cmd::Manifest { dir, name, list } => {
            let published = peerquet_cli::publish::publish(&dir, name)?;
            if list {
                let layout = peerquet_core::manifest::Layout::new(&published.manifest)
                    .ok_or_else(|| anyhow::anyhow!("too many blocks to number"))?;
                for f in &layout.files {
                    println!("{}\t{}\t{}\t{}", f.first, f.blocks, f.length, f.path);
                }
            }
            let bytes: u64 = published.manifest.files.values().map(|f| f.length).sum();
            println!("{} files, {bytes} bytes", published.manifest.files.len());
            println!("{}", peerquet_store::verified::hex(&published.id));
        }
        Cmd::Serve { site, data, listen } => {
            let app = Router::new()
                .nest_service("/data", ServeDir::new(data))
                .nest("/tracker", peerquet_cli::tracker::router())
                .fallback_service(ServeDir::new(site));
            let listener = tokio::net::TcpListener::bind(listen).await?;
            println!("http://{}/", listener.local_addr()?);
            axum::serve(listener, app).await?;
        }
        Cmd::Pointer {
            dir,
            trackers,
            bases,
            stun,
            seq,
            key,
            out,
        } => {
            let options = peerquet_cli::pointer::Options {
                trackers,
                bases,
                stun,
                seq,
                key: key.as_deref(),
            };
            let json = peerquet_cli::pointer::pointer(&dir, options)?.to_json();
            match out {
                Some(path) => std::fs::write(path, json)?,
                None => print!("{json}"),
            }
        }
        Cmd::Seed {
            dir,
            trackers,
            udp_port,
            public,
            max_peers,
        } => {
            let options = peerquet_cli::seed::Options {
                dir,
                trackers,
                udp_port,
                public,
                max_peers,
            };
            peerquet_cli::seed::seed(options).await?;
        }
        Cmd::Keygen { file } => println!("{}", peerquet_cli::pointer::keygen(&file)?),
        Cmd::Tracker { listen } => {
            let listener = tokio::net::TcpListener::bind(listen).await?;
            println!("ws://{}/", listener.local_addr()?);
            axum::serve(listener, peerquet_cli::tracker::router()).await?;
        }
    }
    Ok(())
}
