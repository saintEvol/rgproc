//! Vendored from OpenRaft `examples/dir-transfer/src` at commit
//! `5ded220b5cebc1aef353845dfef28056490159e2` (MIT OR Apache-2.0).
//!
//! The files of this module are kept as upstream wrote them, apart from the path of their
//! sibling imports, so that they can be compared with, and replaced from, the source.
//! See `third_party/openraft/README.md`.
//!
mod frame;
mod frame_producer;
mod transport;
mod writer;

pub use frame::DirFrame;
pub use frame::DirManifest;
pub use frame::MAX_CHUNK_SIZE;
pub use frame::MAX_FILE_NAME_BYTES;
pub use frame::ManifestEntry;
pub use frame::PROTOCOL_VERSION;
pub use frame_producer::DirFrameProducer;
pub use transport::FrameSink;
pub use transport::FrameSource;
pub use transport::recv_dir;
pub use transport::send_dir;
pub use writer::DirWriter;
