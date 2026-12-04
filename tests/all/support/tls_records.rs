//! The TLS records of one direction of a connection, as far as their headers say.
//!
//! The proxy cannot read what is encrypted, but the five-byte header of every record
//! is in the clear, and with it the kind of record. That is enough to tell a request
//! from the handshake before it, and a response from either, without guessing from
//! pauses.

use bytes::Bytes;

/// The content type of a TLS record that carries application data: an HTTP message,
/// and in TLS 1.3 everything after the first hello, the end of the handshake included.
pub(super) const APPLICATION_DATA: u8 = 23;

const HEADER_BYTES: usize = 5;

/// The records seen so far on one direction of a connection.
#[derive(Default)]
pub(super) struct Records {
    /// What came in and was not taken as whole records yet.
    buffer: Vec<u8>,
    /// How many bytes the record that is under way takes in all, header included.
    under_way: Option<usize>,
}

impl Records {
    /// Take `bytes` in, and give the content type of every record whose header they
    /// complete: each record is given once, as soon as its header is in.
    pub(super) fn take(&mut self, bytes: &Bytes) -> Vec<u8> {
        self.buffer.extend_from_slice(bytes);
        let mut kinds = Vec::new();
        loop {
            match self.under_way {
                // A record whose header was seen is waited for whole, and said no more.
                Some(need) if self.buffer.len() >= need => {
                    self.buffer.drain(..need);
                    self.under_way = None;
                }
                Some(_) => break,
                None => {
                    if self.buffer.len() < HEADER_BYTES {
                        break;
                    }
                    let kind = self.buffer[0];
                    let length = u16::from_be_bytes([self.buffer[3], self.buffer[4]]) as usize;
                    let need = HEADER_BYTES + length;
                    kinds.push(kind);
                    if self.buffer.len() >= need {
                        self.buffer.drain(..need);
                    } else {
                        self.under_way = Some(need);
                    }
                }
            }
        }
        kinds
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use super::APPLICATION_DATA;
    use super::Records;

    fn record(kind: u8, length: u16) -> Vec<u8> {
        let mut record = vec![kind, 0x03, 0x03];
        record.extend_from_slice(&length.to_be_bytes());
        record.extend(std::iter::repeat_n(0, length as usize));
        record
    }

    #[test]
    fn every_record_is_given_once_however_its_bytes_arrive() {
        let mut records = Records::default();
        let mut stream = record(22, 3);
        stream.extend(record(APPLICATION_DATA, 40));
        stream.extend(record(APPLICATION_DATA, 300));

        let mut seen = Vec::new();
        while !stream.is_empty() {
            let cut = 7.min(stream.len());
            let (head, rest) = stream.split_at(cut);
            seen.extend(records.take(&Bytes::copy_from_slice(head)));
            stream = rest.to_vec();
        }
        seen.extend(records.take(&Bytes::copy_from_slice(&stream)));
        assert_eq!(seen, vec![22, APPLICATION_DATA, APPLICATION_DATA]);
        // Nothing is left over: a later record is told from none.
        assert!(records.take(&Bytes::from_static(&[])).is_empty());
    }
}
