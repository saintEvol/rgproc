//! One integration test binary. Every test file lives under `tests/all/` and is
//! registered here.

#[cfg(feature = "cache")]
mod cache;
#[cfg(feature = "server")]
mod directory;
#[cfg(all(feature = "server", feature = "kameo-remote"))]
mod kameo;
mod state_machine;
mod support;
