//! The caller example process: one run, one report.

use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::process::Command;

use crate::support::example_binary::example_binary;
use crate::support::kameo_pair::Pair;

/// How long one run of the caller may take.
const RUN_TIMEOUT: Duration = Duration::from_secs(30);

/// The caller process of the example.
pub(crate) struct CallerProcess;

impl CallerProcess {
    /// Run the caller once with `arguments`, and return the one report it prints.
    pub(crate) async fn run(pair: &Pair, arguments: &[&str]) -> Value {
        let child = Command::new(example_binary("kameo_caller"))
            .arg("--config")
            .arg(&pair.caller_config)
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            // What it logs goes where the test logs go.
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("the caller process starts");
        let output = tokio::time::timeout(RUN_TIMEOUT, child.wait_with_output())
            .await
            .expect("the caller ends on its own")
            .expect("the caller process runs");
        let stdout = String::from_utf8_lossy(&output.stdout);
        let printed: Vec<&str> = stdout.lines().filter(|line| !line.is_empty()).collect();
        let [report] = printed[..] else {
            panic!(
                "the caller prints one report; it ended with {:?} and printed {printed:?}",
                output.status
            );
        };
        serde_json::from_str(report)
            .unwrap_or_else(|error| panic!("the report is one JSON line ({error}): {report}"))
    }
}
