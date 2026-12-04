//! Where cargo put the example processes.

use std::path::Path;
use std::path::PathBuf;

/// The built example process `name`, such as `kameo_service`.
///
/// Cargo tells the test where the binary of the directory node is; the examples are
/// built into the same directory.
pub(crate) fn example_binary(name: &str) -> PathBuf {
    Path::new(env!("CARGO_BIN_EXE_gprocd"))
        .parent()
        .expect("the binary of the directory node has a directory")
        .join("examples")
        .join(name)
}
