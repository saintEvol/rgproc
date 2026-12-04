//! The seeds of a client: the addresses it asks before any node told it where the
//! leader is.

use crate::client::ConnectError;
use crate::host_port::is_host_port;

/// The seeds a client is given, or why it can have none.
///
/// A seed is the client listener of one directory node, as `host:port`. It goes into a
/// request as it is, so an address that is anything else names no node.
pub(crate) fn seeds_of(
    seeds: impl IntoIterator<Item = impl Into<String>>,
) -> Result<Vec<String>, ConnectError> {
    let seeds: Vec<String> = seeds.into_iter().map(Into::into).collect();
    if seeds.is_empty() {
        return Err(ConnectError::NoSeeds);
    }
    for seed in &seeds {
        if !is_host_port(seed) {
            return Err(ConnectError::InvalidSeed { seed: seed.clone() });
        }
    }
    Ok(seeds)
}

#[cfg(test)]
mod tests {
    use crate::client::ConnectError;

    use super::seeds_of;

    #[test]
    fn a_seed_is_a_host_and_a_port_and_nothing_else() {
        // The seeds are kept as they are given, in their order.
        assert_eq!(
            seeds_of(["127.0.0.1:7000", "directory.example:443"]).expect("both are addresses"),
            vec![
                "127.0.0.1:7000".to_owned(),
                "directory.example:443".to_owned()
            ]
        );

        // None at all is said apart from one that is no address, and that one is named.
        assert!(matches!(
            seeds_of(Vec::<String>::new()),
            Err(ConnectError::NoSeeds)
        ));
        for seed in [
            "directory.example",
            "directory.example:https",
            "directory.example:443/elsewhere",
            "user@directory.example:443",
            "directory.example:99999",
            "directory.example:443 ",
        ] {
            assert!(
                matches!(
                    seeds_of(["127.0.0.1:7000", seed]),
                    Err(ConnectError::InvalidSeed { seed: said }) if said == seed
                ),
                "{seed:?} names no node"
            );
        }
    }
}
