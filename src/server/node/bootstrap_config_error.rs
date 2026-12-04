/// Why a bootstrap configuration could not be read.
#[derive(Debug)]
pub enum BootstrapConfigError {
    Io(std::io::Error),
    Toml(toml::de::Error),
}

impl std::fmt::Display for BootstrapConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => write!(f, "the configuration file cannot be read: {error}"),
            Self::Toml(error) => write!(f, "the configuration is not valid: {error}"),
        }
    }
}

impl std::error::Error for BootstrapConfigError {}

impl From<std::io::Error> for BootstrapConfigError {
    fn from(error: std::io::Error) -> Self {
        Self::Io(error)
    }
}
