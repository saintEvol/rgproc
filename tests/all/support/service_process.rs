//! The service example process, run as a deployment runs it, and the lines it prints.

use std::collections::VecDeque;
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::AsyncBufReadExt;
use tokio::io::BufReader;
use tokio::io::Lines;
use tokio::process::Child;
use tokio::process::ChildStdout;
use tokio::process::Command;

use crate::support::example_binary::example_binary;
use crate::support::kameo_pair::Pair;
use crate::support::signal::signal;

/// How long the service may take to print one line.
const LINE_TIMEOUT: Duration = Duration::from_secs(20);

/// The service process, from the moment it reports that it holds its name.
pub(crate) struct ServiceProcess {
    child: Child,
    lines: Lines<BufReader<ChildStdout>>,
    /// What it printed before that report, which is still to be read.
    unread: VecDeque<Value>,
    /// Its process start, as it reported it: its peer, its boot id and its session.
    pub(crate) start: Value,
}

impl ServiceProcess {
    /// Start the service with the files of `pair`, and wait until it holds its name.
    pub(crate) async fn start(pair: &Pair) -> Self {
        let mut child = Command::new(example_binary("kameo_service"))
            .arg("--config")
            .arg(&pair.service_config)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("the service process starts");
        let stdout = child.stdout.take().expect("its output is read");
        let mut lines = BufReader::new(stdout).lines();

        // Another thread of the process may report an event before `main` reports the
        // name. Whatever comes first is kept.
        let mut unread = VecDeque::new();
        let start = loop {
            let line = line(&mut lines).await;
            if let Some(start) = line.get("serving") {
                break start.clone();
            }
            unread.push_back(line);
        };
        Self {
            child,
            lines,
            unread,
            start,
        }
    }

    /// The next line the service prints: an event of its manager.
    pub(crate) async fn next(&mut self) -> Value {
        if let Some(line) = self.unread.pop_front() {
            return line;
        }
        line(&mut self.lines).await
    }

    /// Stop the service as a deployment does: it withdraws and closes its session.
    pub(crate) async fn stop(mut self) {
        signal(
            self.child.id().expect("the service is still running"),
            "TERM",
        )
        .await;
        let _ = self.child.wait().await;
    }
}

/// Read the next line the service prints.
async fn line(lines: &mut Lines<BufReader<ChildStdout>>) -> Value {
    let line = tokio::time::timeout(LINE_TIMEOUT, lines.next_line())
        .await
        .expect("the service prints a line")
        .expect("the output of the service can be read")
        .expect("the service is still running");
    serde_json::from_str(&line)
        .unwrap_or_else(|error| panic!("the service prints a JSON line ({error}): {line}"))
}
