//! One process that takes part in a dataset, driven by the commands it reads.
//!
//! It shows what an application process does with the cache: it registers the names
//! it hosts datasets under, attaches the datasets, and then reads and changes them
//! through a handle. The commands come as JSON lines on the standard input, and every
//! one is answered by one JSON line on the standard output, which is how a test or a
//! script drives several of these processes at once.
//!
//! ```text
//! cargo run --features cache --example cache_node -- --config node.toml
//! ```
//!
//! ```text
//! {"id": 1, "do": "put", "key": "apple", "value": "3"}
//! {"id": 1, "at_micros": 42, "took_micros": 3, "ok": {"cursor": "…/7", "commit": "cache"}}
//! ```

mod answer;
mod attach;
mod bulk;
mod command;
mod dump;
mod execute;
mod identity_files;
mod latency;
mod many;
mod measured;
mod node_config;
mod output;
mod parts;
mod principal_entry;
mod process;
mod reply_error;
mod serving;
mod status_report;
mod text_entry;

use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Instant;

use tokio::io::AsyncBufReadExt;

use answer::Answer;
use answer::now_micros;
use attach::attach;
use command::Command;
use execute::execute;
use node_config::NodeConfig;
use output::print;
use reply_error::ReplyError;
use serving::Serving;

/// Log what the process does to standard error, when `RUST_LOG` asks for it.
pub fn log() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_writer(std::io::stderr)
        .try_init();
}

/// Say why the process could not start, and end with a failure.
pub fn failed(error: impl std::fmt::Display) -> ExitCode {
    print(&serde_json::json!({
        "failed": { "kind": "setup", "message": error.to_string() }
    }));
    ExitCode::FAILURE
}

/// Take part in the dataset, then answer commands until the input ends.
pub async fn run(config: NodeConfig) -> ExitCode {
    let attaching = Instant::now();
    let process = match attach(&config).await {
        Ok(process) => process,
        Err(error) => return failed(error),
    };
    print(&serde_json::json!({
        "serving": Serving::now(
            std::process::id(),
            process.boot,
            process
                .registration
                .as_ref()
                .map(|registration| registration.session()),
            process.mode,
            process.cache.spec().dataset.clone(),
            process.owned.clone(),
            attaching.elapsed().as_micros() as u64,
        )
    }));

    let mut commands = tokio::io::BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = commands.next_line().await.unwrap_or(None) {
        if line.trim().is_empty() {
            continue;
        }
        let begun = now_micros();
        match serde_json::from_str::<Command>(&line) {
            Ok(command) => execute(&process, command, begun).await,
            Err(error) => print(&Answer::done(
                0,
                begun,
                Err::<(), _>(ReplyError {
                    kind: "usage",
                    message: error.to_string(),
                }),
            )),
        }
    }
    // The input ended. The process lets go of its names, instead of leaving the
    // directory to wait for its lease to run out.
    if let Some(registration) = process.registration {
        let _ = registration.close().await;
    }
    ExitCode::SUCCESS
}

fn main() -> ExitCode {
    // The one argument is `--config <file>`.
    let mut arguments = std::env::args().skip(1);
    let config = match (arguments.next().as_deref(), arguments.next()) {
        (Some("--config"), Some(config)) => PathBuf::from(config),
        _ => {
            eprintln!("usage: cache_node --config <node.toml>");
            return ExitCode::FAILURE;
        }
    };
    log();
    let config = match NodeConfig::load(&config) {
        Ok(config) => config,
        Err(error) => return failed(error),
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("the runtime starts");
    runtime.block_on(run(config))
}
