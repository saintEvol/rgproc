//! Doing what one command asks, and answering it.

use std::time::Duration;
use std::time::Instant;

use super::answer::Answer;
use super::answer::answer;
use super::bulk;
use super::command::Command;
use super::command::cursor;
use super::dump::Dump;
use super::latency;
use super::many::Many;
use super::measured::Measured;
use super::output::print;
use super::process::Process;
use super::reply_error::ReplyError;
use super::status_report::StatusReport;
use super::text_entry::TextEntry;
use super::text_entry::text;

/// Do what a command asks, and answer it.
pub(crate) async fn execute(process: &Process, command: Command, begun: u64) {
    let cache = &process.cache;
    match command {
        Command::Put { id, key, value } => answer(
            id,
            begun,
            cache.put(key.into_bytes(), value.into_bytes()).await,
        ),
        Command::Delete { id, key } => answer(id, begun, cache.delete(key.into_bytes()).await),
        Command::Get { id, key } => answer(
            id,
            begun,
            cache.get(key.as_bytes()).await.map(|value| value.map(text)),
        ),
        Command::GetMany { id, keys } => {
            let keys: Vec<Vec<u8>> = keys.into_iter().map(String::into_bytes).collect();
            let asked: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
            answer(
                id,
                begun,
                cache.get_many(&asked).await.map(|read| Many {
                    values: read
                        .values
                        .iter()
                        .map(|value| value.as_ref().map(text))
                        .collect(),
                    cursor: read.cursor,
                }),
            )
        }
        Command::Dump { id } => {
            let dumped = cache.entries().map(|entries| Dump {
                cursor: cache.status().applied,
                entries: entries
                    .into_iter()
                    .map(|entry| TextEntry {
                        key: text(entry.key),
                        value: text(entry.value),
                    })
                    .collect(),
            });
            answer(id, begun, dumped)
        }
        Command::Status { id } => answer(id, begun, Ok(StatusReport::of(&cache.status()))),
        Command::WaitReady { id, timeout_ms } => {
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            answer(
                id,
                begun,
                cache
                    .wait_ready(deadline)
                    .await
                    .map(|()| StatusReport::of(&cache.status())),
            )
        }
        Command::WaitApplied {
            id,
            cursor: asked,
            timeout_ms,
        } => {
            let waited = match cursor(&asked) {
                Err(error) => {
                    print(&Answer::done(
                        id,
                        begun,
                        Err::<(), _>(ReplyError {
                            kind: "usage",
                            message: error.to_string(),
                        }),
                    ));
                    return;
                }
                Ok(cursor) => cursor,
            };
            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
            answer(
                id,
                begun,
                cache
                    .wait_applied(waited, deadline)
                    .await
                    .map(|()| StatusReport::of(&cache.status())),
            )
        }
        Command::Load {
            id,
            count,
            value_size,
            prefix,
        } => {
            let prefix = if prefix.is_empty() {
                "key-".to_owned()
            } else {
                prefix
            };
            answer(
                id,
                begun,
                bulk::load(cache, &prefix, count, value_size).await,
            )
        }
        Command::MeasureReads { id, key, count } => {
            let before = cache.status().traffic;
            let mut nanos = Vec::with_capacity(count as usize);
            let mut found = false;
            for _ in 0..count {
                let started = Instant::now();
                match cache.get(key.as_bytes()).await {
                    Ok(value) => {
                        found = value.is_some();
                        nanos.push(started.elapsed().as_nanos() as u64);
                    }
                    Err(error) => {
                        answer::<Measured>(id, begun, Err(error));
                        return;
                    }
                }
            }
            answer(
                id,
                begun,
                Ok(Measured {
                    found,
                    latency: latency::Latency::of(nanos),
                    sent: cache.status().traffic.since(before),
                }),
            );
        }
    }
}
