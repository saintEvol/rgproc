//! Running `gprocd` once, as an operator does between the `serve` runs of the voters.

use std::path::Path;
use std::process::Output;
use std::time::Duration;

/// How long one management command gets to end.
const ENDS: Duration = Duration::from_secs(60);

/// Run `gprocd` `subcommand` once, with the configuration `config` and `arguments`, and
/// give how it ended.
///
/// A command that does not end by itself is ended here, which fails the test: nothing
/// is left behind to hold the output the runner waits for.
pub(crate) async fn gprocd(subcommand: &str, config: &Path, arguments: &[&str]) -> Output {
    tokio::time::timeout(ENDS, async {
        tokio::process::Command::new(env!("CARGO_BIN_EXE_gprocd"))
            .arg(subcommand)
            .arg("--config")
            .arg(config)
            .args(arguments)
            // The command logs warnings, or what `RGPROC_TEST_NODE_LOG` asks for.
            .env(
                "RUST_LOG",
                std::env::var("RGPROC_TEST_NODE_LOG").unwrap_or_else(|_| "warn".into()),
            )
            .kill_on_drop(true)
            .output()
            .await
            .expect("`gprocd` starts")
    })
    .await
    .expect("`gprocd` ends by itself")
}

/// What a `gprocd` run said on stderr, for an assertion about why it failed.
pub(crate) fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

/// What a `gprocd` run said on stdout.
pub(crate) fn stdout(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).into_owned()
}
