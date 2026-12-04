//! One example process, driven over its input and read on its output.

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::process::Child;
use tokio::process::ChildStdin;
use tokio::process::ChildStdout;
use tokio::process::Command;

use crate::support::example_binary::example_binary;

/// How long a process gets to answer one command.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(120);

/// How long a process gets to start.
const START_TIMEOUT: Duration = Duration::from_secs(60);

/// The example process `cache_node`, with its input and output.
pub(crate) struct Node {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}

impl Node {
    /// Start a process from the configuration file.
    pub(crate) fn spawn(config: &Path) -> Self {
        let mut child = Command::new(example_binary("cache_node"))
            .args(["--config"])
            .arg(config)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .expect("the example process starts");
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().expect("its output is read"));
        Self {
            child,
            stdin,
            stdout,
        }
    }

    /// The process id, for the outside look at the process.
    pub(crate) fn pid(&self) -> u32 {
        self.child.id().expect("the process runs")
    }

    /// How much memory the process occupies right now, in bytes.
    ///
    /// For the most it occupied over a while, a [`ResidentWatch`](super::ResidentWatch)
    /// is started when the while begins.
    pub(crate) fn resident_bytes(&self) -> u64 {
        resident_bytes(self.pid())
    }

    /// Read the first line the process prints: that it serves, or why it could not.
    pub(crate) async fn started(&mut self) -> Result<Value, String> {
        let line = self.line().await;
        let report: Value = serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("the process reports itself ({error}): {line}"));
        if let Some(serving) = report.get("serving") {
            return Ok(serving.clone());
        }
        Err(report["failed"]["message"]
            .as_str()
            .unwrap_or(&line)
            .to_owned())
    }

    /// Read what the process says when it takes part in its dataset.
    pub(crate) async fn serving(&mut self) -> Value {
        self.started()
            .await
            .expect("the process takes part in its dataset")
    }

    /// Give a command, and read its answer.
    pub(crate) async fn ask(&mut self, command: Value) -> Value {
        self.send(command).await;
        let answer = self.answer().await;
        assert!(answer.get("ok").is_some(), "the command is done: {answer}");
        answer
    }

    async fn send(&mut self, command: Value) {
        let stdin = self.stdin.as_mut().expect("the input is open");
        let mut line = serde_json::to_vec(&command).expect("the command is JSON");
        line.push(b'\n');
        stdin.write_all(&line).await.expect("the command is given");
        stdin.flush().await.expect("the command is on its way");
    }

    async fn answer(&mut self) -> Value {
        let line = self.line().await;
        serde_json::from_str(&line)
            .unwrap_or_else(|error| panic!("the process answers with JSON ({error}): {line}"))
    }

    async fn line(&mut self) -> String {
        let mut line = String::new();
        let read = tokio::time::timeout(ANSWER_TIMEOUT, self.stdout.read_line(&mut line))
            .await
            .expect("the process answers in time");
        read.expect("the output of the process can be read");
        assert!(!line.is_empty(), "the process is still running");
        line.trim_end().to_owned()
    }

    /// Stop the process as its input ends, and wait for it.
    pub(crate) async fn stop(mut self) {
        self.stdin.take();
        let _ = tokio::time::timeout(START_TIMEOUT, self.child.wait()).await;
    }

    /// Kill the process at once, as a crash or a power loss does, and wait until it is
    /// gone. Nothing of the process survives it: not the session it holds, and not what
    /// renewed it.
    pub(crate) async fn crash(&mut self) {
        self.child
            .start_kill()
            .expect("a process that takes part is still running");
        let _ = tokio::time::timeout(START_TIMEOUT, self.child.wait()).await;
        assert!(
            self.child
                .try_wait()
                .expect("the process is asked")
                .is_some(),
            "a killed process is gone"
        );
    }
}

/// How much memory the process occupies, in bytes, as the system sees it.
pub(super) fn resident_bytes(pid: u32) -> u64 {
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &pid.to_string()])
        .output()
        .expect("`ps` reports the memory of a process");
    String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse::<u64>()
        .unwrap_or(0)
        * 1024
}
