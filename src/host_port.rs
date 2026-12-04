//! Whether a text names a node that can be dialed: `host:port`, and nothing else.

use std::net::Ipv4Addr;
use std::net::Ipv6Addr;

/// The longest a label of a name may be, and the longest a name may be, as the
/// library that checks server names wants them.
const LABEL: usize = 63;
const NAME: usize = 253;

/// Whether `text` is a `host:port` address that goes into a URL as it is.
///
/// The host is a name made of letters, digits, `-`, `.` and `_`, or an IPv6 address
/// in brackets; the port is decimal, with nothing in front of it. Anything else is
/// refused, be it a path, a query, a fragment, a user, or a character a reader of URLs
/// would take for one of those, or an address no URL is made of: one that passes
/// here names exactly this host at this port, wherever it is put.
///
/// A name is read by more than one reader, and each has its ways, all refused here:
///
/// - A label written in punycode may be decoded into other letters.
/// - An empty label, as before a trailing dot, is no label at all for a reader that
///   drops it, and what is then the last label decides.
/// - A last label that is a number makes the host an IPv4 address, which a browser
///   reads with leading zeros as octal, with a leading `0x` as hex, with fewer than
///   four parts, or as one number. A number is a run of digits, or `0x` and hex digits
///   after it: a label that merely starts with one, as `1node`, is a name.
/// - The library that checks server names takes no label that starts or ends with a
///   hyphen, none longer than 63 characters, no name longer than 253, and no `~`.
///
/// So a name is letters, digits, `-`, `.` and `_`, without empty labels, punycode or a
/// hyphen at the edge of a label, and if its last label is a number the host is an
/// IPv4 address written in decimal, in four parts, with no leading zero. An IPv6
/// address comes in brackets and may not name a zone.
pub(crate) fn is_host_port(text: &str) -> bool {
    let (host, port) = if let Some(bracketed) = text.strip_prefix('[') {
        // An IPv6 address holds colons of its own: in brackets it ends at the first
        // closing one, and the port follows.
        let Some(end) = bracketed.find(']') else {
            return false;
        };
        let Some(port) = bracketed[end + 1..].strip_prefix(':') else {
            return false;
        };
        (&bracketed[..end], port)
    } else {
        let Some((host, port)) = text.rsplit_once(':') else {
            return false;
        };
        (host, port)
    };
    let port = !port.is_empty()
        && port.bytes().all(|byte| byte.is_ascii_digit())
        && port.parse::<u16>().is_ok();
    let host = if text.starts_with('[') {
        host.parse::<Ipv6Addr>().is_ok()
    } else {
        let named = !host.is_empty()
            && host.len() <= NAME
            && host
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-._".contains(&byte));
        let labels = host.split('.').collect::<Vec<_>>();
        // No label is empty, too long, punycode, or edged with a hyphen.
        let labelled = labels.iter().all(|label| {
            !label.is_empty()
                && label.len() <= LABEL
                && !label.starts_with('-')
                && !label.ends_with('-')
                && !label.to_ascii_lowercase().starts_with("xn--")
        });
        // A last label that is a number has the host read as an IPv4 address: it has
        // to be one, written the one way every reader takes the same.
        let numbered = labels.last().is_some_and(|label| is_number(label));
        let address = !numbered || host.parse::<Ipv4Addr>().is_ok();
        named && labelled && address
    };
    host && port
}

/// Whether a reader of URLs takes `label` for a number: a run of digits, or `0x` and
/// hex digits after it.
fn is_number(label: &str) -> bool {
    let digits = label
        .strip_prefix("0x")
        .or_else(|| label.strip_prefix("0X"))
        .map_or(label, |rest| rest);
    let hex = digits.len() != label.len();
    (hex || !digits.is_empty())
        && digits.bytes().all(|byte| {
            if hex {
                byte.is_ascii_hexdigit()
            } else {
                byte.is_ascii_digit()
            }
        })
}

#[cfg(test)]
mod tests {
    use super::LABEL;
    use super::NAME;
    use super::is_host_port;

    #[test]
    fn an_address_is_a_host_and_a_port_and_nothing_else() {
        assert!(is_host_port("127.0.0.1:7000"));
        assert!(is_host_port("directory.example:443"));
        assert!(is_host_port("[::1]:7000"));
        assert!(!is_host_port("directory.example"));
        assert!(!is_host_port("directory.example:https"));
        assert!(!is_host_port(":443"));
        // What would end up in a URL as a path, a query, a fragment or a user names
        // no node of its own.
        assert!(!is_host_port("directory.example:443/elsewhere"));
        assert!(!is_host_port("directory.example:443?x=1"));
        assert!(!is_host_port("directory.example?elsewhere:443"));
        assert!(!is_host_port("directory.example#elsewhere:443"));
        assert!(!is_host_port("elsewhere:443@directory.example"));
        assert!(!is_host_port("user@directory.example:443"));
        assert!(!is_host_port("directory/elsewhere.example:443"));
        assert!(!is_host_port("directory example:443"));
        assert!(!is_host_port("directory.example\\elsewhere:443"));
        assert!(!is_host_port("directory.example:443 "));
        assert!(!is_host_port("directory.example:99999"));
        // An address no URL is made of, though it reads as a host and a port: a port
        // with a sign or empty, an IPv6 address outside brackets, a second colon, or a
        // character that means something else in a URL.
        assert!(!is_host_port("directory.example:+443"));
        assert!(!is_host_port("directory.example: "));
        assert!(!is_host_port("::1:7000"));
        assert!(!is_host_port("directory.example:443:443"));
        assert!(!is_host_port("directory|elsewhere:443"));
        assert!(!is_host_port("directory.example:443\u{0}"));
        assert!(!is_host_port("[::1]7000"));
        assert!(!is_host_port("[directory.example]:443"));
        // An IPv6 address, and a well-formed one.
        assert!(is_host_port("[2001:db8::1]:443"));
        assert!(is_host_port("[::ffff:127.0.0.1]:443"));
        assert!(!is_host_port("[:::]:7000"));
        assert!(!is_host_port("[1.2.3.4:5]:7000"));
        assert!(!is_host_port("[1:2:3:4:5:6:7:8:9]:7000"));
        assert!(!is_host_port("[fe80::1%lo0]:443"));
        assert!(!is_host_port("[::1]:443:443"));
    }

    #[test]
    fn an_ipv4_address_is_written_one_way_and_a_name_that_is_not_one_is_a_name() {
        // Written in decimal, in four parts, with no leading zero: anything else a
        // reader of URLs may take for another machine.
        assert!(is_host_port("127.0.0.1:7000"));
        assert!(!is_host_port("010.0.0.1:7000"));
        assert!(!is_host_port("192.168.001.010:7000"));
        assert!(!is_host_port("127.1:7000"));
        assert!(!is_host_port("2130706433:7000"));
        assert!(!is_host_port("0x7f.0.0.1:7000"));
        assert!(!is_host_port("node.1:443"));
        assert!(!is_host_port("node.0x1:443"));
        assert!(!is_host_port("node.0x:443"));
        assert!(!is_host_port("1.2.3.0x1:443"));
        assert!(!is_host_port("0x7f000001:443"));
        assert!(!is_host_port("0X7f000001:443"));
        assert!(!is_host_port("1.2:443"));
        assert!(!is_host_port("09:443"));

        // A last label that is a number, and nothing less, has the host read as an
        // address. A label that merely starts with a digit, or with `0x`, is a name,
        // as every reader of URLs takes it.
        assert!(is_host_port("3.example:443"));
        assert!(is_host_port("1node:7000"));
        assert!(is_host_port("node1:443"));
        assert!(is_host_port("0xnode:443"));
        assert!(is_host_port("1e2:443"));
    }

    #[test]
    fn a_name_is_what_every_reader_of_it_takes_the_same() {
        // No empty label: it is skipped by whoever reads the URL.
        assert!(!is_host_port("1.2.:443"));
        assert!(!is_host_port("example..com:443"));
        assert!(!is_host_port(".example:443"));
        assert!(!is_host_port("example.com.:443"));
        // No punycode: it may be decoded into other letters.
        assert!(!is_host_port("xn--bcher-kva.example:443"));
        assert!(!is_host_port("XN--NODE1.example:443"));
        // The library that checks server names takes no hyphen at the edge of a label,
        // and no `~`.
        assert!(!is_host_port("-node.example:443"));
        assert!(!is_host_port("node-.example:443"));
        assert!(is_host_port("node-1.example:443"));
        assert!(is_host_port("node_1.example:443"));
        assert!(!is_host_port("node~1.example:443"));
        // Nor a label longer than 63 characters, nor a name longer than 253.
        assert!(is_host_port(&format!("{}:443", "a".repeat(LABEL))));
        assert!(!is_host_port(&format!("{}:443", "a".repeat(LABEL + 1))));
        let head = "a.".repeat(84) + "a";
        let tail = format!("{}.{}", "b".repeat(LABEL), "c");
        assert_eq!(head.len() + 1 + tail.len() + 18, NAME);
        assert!(is_host_port(&format!(
            "{head}.{tail}{}:443",
            "c".repeat(18)
        )));
        assert!(!is_host_port(&format!(
            "{head}.{tail}{}:443",
            "c".repeat(19)
        )));
    }
}
