//! `peerquet serve`: the page at /, the data files under /data/, both as
//! static files with HTTP range support.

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
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Cmd::Serve { site, data, listen } => {
            let app = Router::new()
                .nest_service("/data", ServeDir::new(data))
                .fallback_service(ServeDir::new(site));
            let listener = tokio::net::TcpListener::bind(listen).await?;
            println!("http://{}/", listener.local_addr()?);
            axum::serve(listener, app).await?;
        }
    }
    Ok(())
}
