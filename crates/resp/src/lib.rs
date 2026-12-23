//! Version-specific null encodings. No engine types escape to the transport.
use rr_sessions::Outcome;
#[derive(Clone, Copy)]
pub enum Protocol {
    Resp2,
    Resp3,
}
pub fn null_frame(version: Protocol, out: &Outcome<'_>) -> Option<&'static [u8]> {
    match (version, out) {
        (Protocol::Resp3, Outcome::NullValue | Outcome::AbortedWatch) => Some(b"_\r\n"),
        (_, Outcome::AbortedWatch) => Some(b"*-1\r\n"),
        (_, Outcome::NullValue) => Some(b"$-1\r\n"),
        _ => None,
    }
}

mod wire;
pub use wire::{
    FastFrame, SmallFrame, declared_len, open_value, parse_buffer, parse_fast_get_set,
    parse_small_frame_into, read, send, write, write_bulk, write_bulk_header,
};
