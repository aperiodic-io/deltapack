pub mod client;
pub mod codec;
pub mod log;
#[cfg(feature = "server")]
pub mod server;
/// OTLP exports as JSON rows, and the trace ids `collect` lists (`deltapack log show`).
#[cfg(feature = "show")]
pub mod show;
/// OTLP exports split to fit a backend's body limit (`collect --forward-max-body`).
#[cfg(feature = "show")]
pub mod split;
pub mod store;

/// Request header: keep this body as a base for my next request. Its value is `?1`.
pub const KEEP: &str = "dpd1-keep";
/// Response header: the server kept the request's body, under this lowercase hex SHA-256.
pub const KEPT: &str = "dpd1-kept";
/// Response header sent alongside `dpd1-kept`: the highest DPD1 version the server accepts (`2`).
pub const VERSION: &str = "dpd1-version";
/// Response header on a refused delta: the [`codec::Error::code`] token. The request was not
/// forwarded, so the client can send it again in full.
pub const ERROR: &str = "dpd1-error";
/// The `content-encoding` of a delta body.
pub const ENCODING: &str = "dpd1";

/// Lowercase hex, as `dpd1-kept` carries a hash.
pub fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes.iter().flat_map(|b| [DIGITS[usize::from(b >> 4)] as char, DIGITS[usize::from(b & 15)] as char]).collect()
}
