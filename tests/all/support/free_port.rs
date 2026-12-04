//! A TCP port that was free a moment ago.

/// Listen on the loopback interface with an assigned port, and give the port up.
pub(crate) fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("the loopback interface assigns a port")
        .local_addr()
        .expect("a bound listener has an address")
        .port()
}
