use rgproc::cache::CacheRuntime;
use rgproc::registration::Registration;

/// One process of the tests, as far as datasets go: its own runtime, and its own
/// session with the directory when it holds names.
///
/// The data channel between two of these is the real one: mutually authenticated
/// HTTPS over the loopback interface, between two listeners.
pub(crate) struct CacheProcess {
    pub(crate) runtime: CacheRuntime,
    registration: Option<Registration>,
}

impl CacheProcess {
    /// Start a process that holds no name.
    pub(crate) fn onlooker(runtime: CacheRuntime) -> Self {
        Self {
            runtime,
            registration: None,
        }
    }

    /// Start a process that holds names through `registration`.
    pub(crate) fn holder(runtime: CacheRuntime, registration: Registration) -> Self {
        Self {
            runtime,
            registration: Some(registration),
        }
    }

    /// The session the process holds its names through.
    pub(crate) fn registration(&self) -> &Registration {
        self.registration
            .as_ref()
            .expect("this process holds names")
    }
}
