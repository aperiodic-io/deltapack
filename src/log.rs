//! DPK1 (SPEC.md §7): a log of bodies, each stored as a DPD1 delta against one of the records
//! before it. Gateway request logs and trace spans re-send the whole prompt every call, so a record
//! costs about its new bytes. Every record is checked by SHA-256 when read back.
//!
//! ```
//! use deltapack::log::{Reader, Writer};
//! let mut w = Writer::new(Vec::new(), 8)?;
//! w.append(b"req 1", bytes::Bytes::from_static(br#"{"messages":["hi"]}"#))?;
//! w.append(b"req 2", bytes::Bytes::from_static(br#"{"messages":["hi","more"]}"#))?;
//! let mut r = Reader::open(std::io::Cursor::new(w.into_inner()), 64 << 20)?;
//! assert_eq!(r.get(1)?, br#"{"messages":["hi","more"]}"#);
//! assert_eq!(r.records()[1].meta, b"req 2");
//! # Ok::<(), std::io::Error>(())
//! ```

use std::collections::{HashMap, VecDeque};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use bytes::Bytes;

use crate::codec::{self, Hash};

const MAGIC: &[u8; 4] = b"DPK1";
/// Version 1: unsealed, records hold full DPD1 deltas (with base hash).
const VERSION_V1: u8 = 1;
/// Version 2: sealed, records hold full DPD1 deltas (with base hash).
const VERSION_SEALED_V2: u8 = 2;
/// Version 3: unsealed, records hold compact deltas (no magic or base hash).
const VERSION_COMPACT: u8 = 3;
/// Version 4: sealed, records hold compact deltas (no magic or base hash).
const VERSION_SEALED_COMPACT: u8 = 4;

/// A sealed file's salt and key id, from its header.
type Sealed = ([u8; 16], [u8; 8]);
/// Reading one record rebuilds at most this many bodies, and at most `MAX_CHAIN_BYTES` of them; the
/// writer then stores a record whole. Small spans chain for at most 64 records; multi-MB requests
/// restart sooner.
/// ponytail: fixed bounds; a knob if random reads (or ratio) need another trade-off
const MAX_DEPTH: usize = 64;
const MAX_CHAIN_BYTES: usize = if cfg!(test) { 1_048_576 } else { 1_073_741_824 }; // 1 MiB, 1 GiB
/// Unkeyed sliding window scanned per record, even when the file's `window` is larger for keyed
/// sessions.
const RECENT_WINDOW: usize = 16;
/// Maximum zstd encodes in the slow path when no candidate shares half its bytes at the edges.
const MAX_FALLBACK_TRIES: usize = 4;
/// Bounds on the session-keyed base index.
const MAX_KEYED: usize = 4096;
const MAX_KEYED_BYTES: usize = 64 << 20;

/// (records back to the base, depth, bytes its chain rebuilds, the delta)
type Encoded = (u64, usize, usize, Vec<u8>);

/// Appends records to a DPK1 file. Write it through a `BufWriter`; the file is readable up to
/// the last complete record at any time, so flush when a record must survive a crash.
#[derive(Debug)]
pub struct Writer<W: Write> {
    out: W,
    window: usize,
    recent: VecDeque<Arc<Recent>>,
    keyed: Keyed,
    next: u64,
    #[cfg(feature = "encrypt")]
    seal: Option<seal::Sealer>,
}

#[derive(Debug)]
struct Recent {
    index: u64,
    body: Bytes,
    /// bodies, and their bytes, rebuilt to read this record
    depth: usize,
    chain: usize,
}

#[derive(Debug)]
struct Keyed {
    map: HashMap<Hash, Arc<Recent>>,
    order: VecDeque<Hash>,
    bytes: usize,
    max_bytes: usize,
}

impl Default for Keyed {
    fn default() -> Self {
        Keyed { map: HashMap::new(), order: VecDeque::new(), bytes: 0, max_bytes: MAX_KEYED_BYTES }
    }
}

impl Keyed {
    fn insert(&mut self, key: Hash, rec: Arc<Recent>, max_entries: usize) {
        let len = rec.body.len();
        if len > self.max_bytes {
            return;
        }
        if let Some(old) = self.map.insert(key, rec) {
            self.bytes -= old.body.len();
            self.order.retain(|k| *k != key);
        }
        self.bytes += len;
        self.order.push_back(key);
        while self.map.len() > max_entries || self.bytes > self.max_bytes {
            let Some(k) = self.order.pop_front() else { break };
            if let Some(removed) = self.map.remove(&k) {
                self.bytes -= removed.body.len();
            }
        }
    }
}

impl<W: Write> Writer<W> {
    /// `window`: how many of the latest records a new one may delta against (the header's `window`
    /// bound). Unkeyed records scan at most the last 16; keyed records (`append_keyed`) may reach
    /// back up to `window`.
    pub fn new(mut out: W, window: usize) -> io::Result<Self> {
        out.write_all(MAGIC)?;
        out.write_all(&[VERSION_COMPACT])?;
        write_varint(&mut out, window as u64)?;
        Ok(Writer {
            out,
            window,
            recent: VecDeque::new(),
            keyed: Keyed::default(),
            next: 0,
            #[cfg(feature = "encrypt")]
            seal: None,
        })
    }

    /// A writer whose records are sealed with `key` (version 4): a reader needs the key to rebuild
    /// them; their meta stays readable, so that a file is indexed (and `ls`ed) without it.
    #[cfg(feature = "encrypt")]
    pub fn new_sealed(mut out: W, window: usize, key: &Key) -> io::Result<Self> {
        let salt = seal::salt();
        out.write_all(MAGIC)?;
        out.write_all(&[VERSION_SEALED_COMPACT])?;
        write_varint(&mut out, window as u64)?;
        out.write_all(&salt)?;
        out.write_all(&key.id())?;
        let seal = Some(seal::Sealer::new(key, &salt));
        Ok(Writer { out, window, recent: VecDeque::new(), keyed: Keyed::default(), next: 0, seal })
    }

    /// Appends `body` with its `meta` (stored as is: a timestamp, an id, a path) and returns its index.
    pub fn append(&mut self, meta: &[u8], body: Bytes) -> io::Result<u64> {
        self.append_keyed(meta, body, None, &[])
    }

    /// Appends `body` with optional session hints: `base_hint` is the SHA-256 of an exact base body
    /// (for a request that arrived as a DPD1 delta), and `keys` are session identifiers (such as
    /// OTLP trace ids or a request's [`session_prefix_key`]) whose latest records are tried first.
    pub fn append_keyed(
        &mut self,
        meta: &[u8],
        body: Bytes,
        base_hint: Option<&Hash>,
        keys: &[&[u8]],
    ) -> io::Result<u64> {
        let hash = codec::hash(&body);
        let encode = |base: Option<&Recent>| match base {
            Some(r) => (self.next - r.index, r.depth + 1, r.chain, codec::encode_compact(&r.body, &body, &hash)),
            None => (0, 0, 0, codec::encode_compact(b"", &body, &hash)),
        };
        let in_window = |r: &Recent| self.next - r.index <= self.window as u64;
        let fits = |r: &Recent| r.depth + 1 < MAX_DEPTH && r.chain + body.len() <= MAX_CHAIN_BYTES;

        // Keyed candidates first (DPD1 base_hint, then session keys), deduplicated by record.
        let mut keyed_candidates: Vec<Arc<Recent>> = Vec::new();
        let mut push_keyed = |key: &Hash| {
            if let Some(r) = self.keyed.map.get(key)
                && in_window(r)
                && !keyed_candidates.iter().any(|c| Arc::ptr_eq(c, r))
            {
                keyed_candidates.push(r.clone());
            }
        };
        if let Some(hint) = base_hint {
            push_keyed(hint);
        }
        let hashed_keys: Vec<Hash> = keys.iter().map(|k| codec::hash(k)).collect();
        for k in &hashed_keys {
            push_keyed(k);
        }

        // Edge-shared fast path across keyed candidates and the recent window. Checking before
        // `fits` means a conversation that hit `MAX_DEPTH` restarts whole rather than jumping to
        // an older record or another session.
        let best = keyed_candidates
            .iter()
            .chain(self.recent.iter())
            .map(|r| (codec::shared(&r.body, &body), r.as_ref()))
            .max_by_key(|(shared, _)| *shared);

        let (back, depth, chain, delta) = match best {
            Some((shared, r)) if shared * 2 >= body.len() => {
                if fits(r) {
                    encode(Some(r))
                } else {
                    encode(None)
                }
            }
            _ => 'tried: {
                let mut smallest: Option<Encoded> = None;
                let mut tried = 0;
                let fallback = keyed_candidates
                    .iter()
                    .chain(self.recent.iter().rev().filter(|r| !keyed_candidates.iter().any(|k| Arc::ptr_eq(k, r))));
                for r in fallback {
                    if !fits(r) {
                        continue;
                    }
                    let e = encode(Some(r));
                    tried += 1;
                    if e.3.len() * 64 <= body.len() {
                        break 'tried e;
                    }
                    if smallest.as_ref().is_none_or(|s| e.3.len() < s.3.len()) {
                        smallest = Some(e);
                    }
                    if tried >= MAX_FALLBACK_TRIES {
                        break;
                    }
                }
                let whole = encode(None);
                match smallest {
                    Some(s) if s.3.len() < whole.3.len() => s,
                    _ => whole,
                }
            }
        };
        #[cfg(feature = "encrypt")]
        let delta = match &self.seal {
            Some(s) => s.seal(self.next, back, meta, &delta)?,
            None => delta,
        };
        write_varint(&mut self.out, back)?;
        write_varint(&mut self.out, meta.len() as u64)?;
        self.out.write_all(meta)?;
        write_varint(&mut self.out, delta.len() as u64)?;
        self.out.write_all(&delta)?;
        let index = self.next;
        self.next += 1;
        let chain = chain + body.len();
        if self.window != 0 {
            let rec = Arc::new(Recent { index, body, depth, chain });
            self.recent.push_back(rec.clone());
            if self.recent.len() > self.window.min(RECENT_WINDOW) {
                self.recent.pop_front();
            }
            let keyed_cap = self.window.min(MAX_KEYED);
            self.keyed.insert(hash, rec.clone(), keyed_cap);
            for k in hashed_keys {
                self.keyed.insert(k, rec.clone(), keyed_cap);
            }
        }
        Ok(index)
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()
    }

    pub fn into_inner(self) -> W {
        self.out
    }
}

/// Extracts a conversation key from a plain JSON LLM request body: hashes the leading bytes up to
/// the end of the first user message (or the first message in `"messages"`, `"input"`, or
/// `"contents"`). Returns `None` for bodies that do not carry such an array.
pub fn session_prefix_key(body: &[u8]) -> Option<Hash> {
    let start = find_array(body, b"\"messages\"")
        .or_else(|| find_array(body, b"\"input\""))
        .or_else(|| find_array(body, b"\"contents\""))?;
    let first_start = skip_ws(body, start);
    let first_end = scan_json_object(body, first_start)?;
    let first = &body[first_start..first_end];
    let mut end = first_end;
    if contains(first, b"\"system\"") || contains(first, b"\"developer\"") {
        let after = skip_ws(body, first_end);
        if body.get(after) == Some(&b',') {
            let second_start = skip_ws(body, after + 1);
            if let Some(second_end) = scan_json_object(body, second_start) {
                end = second_end;
            }
        }
    }
    Some(codec::hash(&body[..end]))
}

fn find_array(body: &[u8], key: &[u8]) -> Option<usize> {
    let mut i = 0;
    while i + key.len() <= body.len() {
        if &body[i..i + key.len()] == key {
            let colon = skip_ws(body, i + key.len());
            if body.get(colon) == Some(&b':') {
                let bracket = skip_ws(body, colon + 1);
                if body.get(bracket) == Some(&b'[') {
                    return Some(bracket + 1);
                }
            }
        }
        i += 1;
    }
    None
}

fn skip_ws(body: &[u8], mut i: usize) -> usize {
    while body.get(i).is_some_and(u8::is_ascii_whitespace) {
        i += 1;
    }
    i
}

fn scan_json_object(body: &[u8], start: usize) -> Option<usize> {
    if body.get(start) != Some(&b'{') {
        return None;
    }
    let (mut depth, mut in_str, mut escaped) = (0usize, false, false);
    for (offset, &b) in body[start..].iter().enumerate() {
        if in_str {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_str = false;
            }
        } else {
            match b {
                b'"' => in_str = true,
                b'{' => depth += 1,
                b'}' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(start + offset + 1);
                    }
                }
                _ => {}
            }
        }
    }
    None
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack.windows(needle.len()).any(|w| w == needle)
}

/// One record's place in the file, read without decoding it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub meta: Vec<u8>,
    /// Records back to its base; 0: none (the record is stored whole).
    pub back: u64,
    /// Bytes the record's delta takes in the file.
    pub stored: u64,
    offset: u64,
}

/// Reads a DPK1 file. `open` indexes it; records are decoded only when asked for.
#[derive(Debug)]
pub struct Reader<R> {
    src: BufReader<R>,
    compact: bool,
    max_body: usize,
    records: Vec<Record>,
    /// The file ends inside a record (its writer stopped mid-write): the records before it are whole.
    pub truncated: bool,
    /// A sealed file's salt and key id; and its opener, once given the key.
    sealed: Option<Sealed>,
    #[cfg(feature = "encrypt")]
    opener: Option<seal::Sealer>,
}

impl<R: Read + Seek> Reader<R> {
    /// Indexes the file. `max_body` caps any body it will rebuild, as the server's limit does.
    pub fn open(src: R, max_body: usize) -> io::Result<Self> {
        let mut src = BufReader::new(src);
        let len = src.seek(SeekFrom::End(0))?;
        src.seek(SeekFrom::Start(0))?;
        let (window, compact, sealed) = header(&mut src)?;
        let (records, truncated) = index(&mut src, len, window)?;
        Ok(Reader {
            src,
            compact,
            max_body,
            records,
            truncated,
            sealed,
            #[cfg(feature = "encrypt")]
            opener: None,
        })
    }

    /// Whether the file's records are sealed: rebuilding them needs [`Reader::with_key`].
    pub fn is_sealed(&self) -> bool {
        self.sealed.is_some()
    }

    /// Gives a sealed file its key; refused when the key is not the one it was sealed with, and
    /// when the file is not sealed (one written without a key could have replaced a sealed one).
    #[cfg(feature = "encrypt")]
    pub fn with_key(mut self, key: &Key) -> io::Result<Self> {
        let (salt, id) = self.sealed.ok_or_else(|| invalid("the file is not sealed"))?;
        if id != key.id() {
            return Err(invalid("the file was sealed with another key"));
        }
        self.opener = Some(seal::Sealer::new(key, &salt));
        Ok(self)
    }

    pub fn records(&self) -> &[Record] {
        &self.records
    }

    /// Record `i`'s body, rebuilt from its chain of bases and checked by SHA-256.
    pub fn get(&mut self, i: usize) -> io::Result<Vec<u8>> {
        if i >= self.records.len() {
            return Err(io::Error::new(io::ErrorKind::NotFound, "no such record"));
        }
        let mut body = Vec::new();
        for &j in chain(&self.records, i).iter().rev() {
            body = self.rebuild(j, &body)?;
        }
        Ok(body)
    }

    /// Every record in order, each body rebuilt once: holds only bodies still needed by later
    /// records (not the whole `window` or file).
    pub fn scan(&mut self, mut f: impl FnMut(&Record, &[u8]) -> io::Result<()>) -> io::Result<()> {
        let last = last_uses(&self.records);
        let mut live: HashMap<usize, Vec<u8>> = HashMap::new();
        for i in 0..self.records.len() {
            let body = self.in_order(i, &last, &mut live)?;
            f(&self.records[i], &body)?;
            if last[i] != 0 {
                live.insert(i, body);
            }
        }
        Ok(())
    }

    /// Record `i`'s body, using `live` for bases still held and dropping a base once its last
    /// dependent has been rebuilt.
    fn in_order(&mut self, i: usize, last: &[usize], live: &mut HashMap<usize, Vec<u8>>) -> io::Result<Vec<u8>> {
        match self.records[i].back as usize {
            0 => self.rebuild(i, b""),
            back => {
                let base_idx = i - back;
                if last[base_idx] == i {
                    let base = live.remove(&base_idx).expect("base kept until last use");
                    self.rebuild(i, &base)
                } else {
                    self.rebuild(i, &live[&base_idx])
                }
            }
        }
    }

    fn rebuild(&mut self, i: usize, base: &[u8]) -> io::Result<Vec<u8>> {
        let Record { offset, stored, .. } = self.records[i];
        self.src.seek(SeekFrom::Start(offset))?;
        let mut delta = vec![0; stored as usize];
        self.src.read_exact(&mut delta)?;
        if self.sealed.is_some() {
            #[cfg(feature = "encrypt")]
            {
                delta = self.unseal(i, delta)?;
            }
            #[cfg(not(feature = "encrypt"))]
            return Err(sealed_needs_the_encrypt_feature());
        }
        let (header, frame) = if self.compact {
            codec::parse_compact(&delta, self.max_body).map_err(invalid)?
        } else {
            let (header, frame) = codec::parse(&delta, self.max_body).map_err(invalid)?;
            if header.base != codec::hash(base) {
                return Err(invalid(codec::Error::Corrupt));
            }
            (header, frame)
        };
        codec::apply(base, &header, frame).map_err(invalid)
    }
}

impl<R: Read + Seek> Reader<R> {
    /// Record `i`'s stored bytes, opened with the key; an error without it, or when they (or the
    /// record's place or meta) are not what was sealed.
    #[cfg(feature = "encrypt")]
    fn unseal(&self, i: usize, sealed: Vec<u8>) -> io::Result<Vec<u8>> {
        let opener = self.opener.as_ref().ok_or_else(|| invalid("the file is sealed: give its key"))?;
        let r = &self.records[i];
        opener.open(i as u64, r.back, &r.meta, &sealed)
    }
}

#[cfg(not(feature = "encrypt"))]
fn sealed_needs_the_encrypt_feature() -> io::Error {
    invalid("the file is sealed: this build reads no sealed files")
}

/// The file header: its magic and version, then the window; for a sealed file, its salt and key id.
fn header(src: &mut impl Read) -> io::Result<(u64, bool, Option<Sealed>)> {
    let mut magic = [0; 5];
    src.read_exact(&mut magic).map_err(|_| invalid("not a DPK1 file"))?;
    if &magic[..4] != MAGIC {
        return Err(invalid("not a DPK1 file"));
    }
    let (compact, sealed) = match magic[4] {
        VERSION_V1 => (false, false),
        VERSION_SEALED_V2 => (false, true),
        VERSION_COMPACT => (true, false),
        VERSION_SEALED_COMPACT => (true, true),
        _ => return Err(invalid("unsupported DPK1 version")),
    };
    let window = read_varint(src)?.ok_or_else(|| invalid("truncated header"))?;
    if !sealed {
        return Ok((window, compact, None));
    }
    let mut salt_id = [0; 24];
    src.read_exact(&mut salt_id).map_err(|_| invalid("truncated header"))?;
    let (salt, id) = salt_id.split_at(16);
    Ok((window, compact, Some((salt.try_into().expect("16 bytes"), id.try_into().expect("8 bytes")))))
}

/// A key that seals DPK1 records: 32 bytes, written as 64 hex digits (`openssl rand -hex 32`).
#[cfg(feature = "encrypt")]
#[derive(Clone)]
pub struct Key([u8; 32]);

#[cfg(feature = "encrypt")]
impl Key {
    pub fn new(bytes: [u8; 32]) -> Self {
        Key(bytes)
    }

    /// From 64 hex digits, surrounding whitespace ignored (a key file's contents).
    pub fn from_hex(s: &str) -> io::Result<Self> {
        let s = s.trim().as_bytes();
        let digit = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
        let bad = || io::Error::new(io::ErrorKind::InvalidInput, "a key is 64 hex digits");
        if s.len() != 64 {
            return Err(bad());
        }
        let mut key = [0; 32];
        for (k, pair) in key.iter_mut().zip(s.chunks(2)) {
            *k = digit(pair[0]).zip(digit(pair[1])).map(|(h, l)| h * 16 + l).ok_or_else(bad)?;
        }
        Ok(Key(key))
    }

    /// The first 8 bytes of the key's SHA-256: names the key in a file, reveals nothing of it.
    pub fn id(&self) -> [u8; 8] {
        codec::hash(&self.0)[..8].try_into().expect("8 bytes")
    }
}

#[cfg(feature = "encrypt")]
impl std::fmt::Debug for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Key({})", crate::hex(&self.id()))
    }
}

/// Sealing records: ChaCha20-Poly1305 under a key of the file's own, HKDF-SHA256(key, salt); the
/// nonce is the record's index, and the record's index, base and meta are authenticated with it.
#[cfg(feature = "encrypt")]
mod seal {
    use chacha20poly1305::aead::{Aead, KeyInit, OsRng, Payload, rand_core::RngCore};
    use chacha20poly1305::{ChaCha20Poly1305, Nonce};

    use super::{Key, invalid};

    pub fn salt() -> [u8; 16] {
        let mut salt = [0; 16];
        OsRng.fill_bytes(&mut salt);
        salt
    }

    pub struct Sealer(ChaCha20Poly1305);

    impl std::fmt::Debug for Sealer {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("Sealer")
        }
    }

    impl Sealer {
        pub fn new(key: &Key, salt: &[u8; 16]) -> Self {
            let mut file_key = [0; 32];
            hkdf::Hkdf::<sha2::Sha256>::new(Some(salt), &key.0)
                .expand(b"DPK1 sealed records", &mut file_key)
                .expect("32 bytes is a valid HKDF-SHA256 length");
            Sealer(ChaCha20Poly1305::new(&file_key.into()))
        }

        pub fn seal(&self, index: u64, back: u64, meta: &[u8], delta: &[u8]) -> std::io::Result<Vec<u8>> {
            let aad = aad(index, back, meta);
            self.0.encrypt(&nonce(index), Payload { msg: delta, aad: &aad }).map_err(|_| invalid("sealing failed"))
        }

        pub fn open(&self, index: u64, back: u64, meta: &[u8], sealed: &[u8]) -> std::io::Result<Vec<u8>> {
            let aad = aad(index, back, meta);
            self.0
                .decrypt(&nonce(index), Payload { msg: sealed, aad: &aad })
                .map_err(|_| invalid("a sealed record does not open: altered, moved, or another key's"))
        }
    }

    pub(super) fn nonce(index: u64) -> Nonce {
        let mut n = [0; 12];
        n[..8].copy_from_slice(&index.to_le_bytes());
        n.into()
    }

    /// What a record's seal also vouches for: its index, its base, its meta.
    fn aad(index: u64, back: u64, meta: &[u8]) -> Vec<u8> {
        [&index.to_le_bytes()[..], &back.to_le_bytes(), meta].concat()
    }
}

/// Every record's place from `src`'s position to `len`, payloads skipped; and whether the file ends
/// inside a record (the records before it are whole).
fn index(src: &mut (impl Read + Seek), len: u64, window: u64) -> io::Result<(Vec<Record>, bool)> {
    let mut records = Vec::new();
    while src.stream_position()? != len {
        match next_record(src, len, records.len() as u64, window)? {
            Some(record) => records.push(record),
            None => return Ok((records, true)),
        }
    }
    Ok((records, false))
}

/// Record `n`'s header, its payload skipped; `None` when the file ends inside it.
fn next_record(src: &mut (impl Read + Seek), len: u64, n: u64, window: u64) -> io::Result<Option<Record>> {
    let Some(back) = read_varint(src)? else { return Ok(None) };
    if back > n || back > window {
        return Err(invalid("a record names a base it cannot have"));
    }
    let Some(meta_len) = read_varint(src)? else { return Ok(None) };
    // a meta longer than the rest of the file: the file ends inside it
    if (len - src.stream_position()?).checked_sub(meta_len).is_none() {
        return Ok(None);
    }
    let mut meta = vec![0; meta_len as usize];
    src.read_exact(&mut meta)?;
    let Some(stored) = read_varint(src)? else { return Ok(None) };
    let offset = src.stream_position()?;
    if stored > len - offset {
        return Ok(None);
    }
    src.seek(SeekFrom::Start(offset + stored))?;
    Ok(Some(Record { meta, back, stored, offset }))
}

/// Record `i`, its base, its base's base, … down to one stored whole. `open` admitted only records
/// with `back <= index`, so each step goes strictly down and stays in bounds.
fn chain(records: &[Record], i: usize) -> Vec<usize> {
    let mut chain = vec![i];
    let mut at = i;
    while records[at].back != 0 {
        at -= records[at].back as usize;
        chain.push(at);
    }
    chain
}

/// For each record `i`, the highest index `j > i` that names `i` as its base, or `0` if none.
fn last_uses(records: &[Record]) -> Vec<usize> {
    let mut last = vec![0; records.len()];
    for (i, r) in records.iter().enumerate() {
        if r.back > 0 {
            last[i - r.back as usize] = i;
        }
    }
    last
}

/// Every record in order with its body, each rebuilt once, as [`Reader::scan`] reads them. After an
/// error it yields nothing more.
#[derive(Debug)]
pub struct Records<R> {
    reader: Reader<R>,
    next: usize,
    last: Vec<usize>,
    live: HashMap<usize, Vec<u8>>,
    failed: bool,
}

impl<R: Read + Seek> IntoIterator for Reader<R> {
    type Item = io::Result<(Record, Vec<u8>)>;
    type IntoIter = Records<R>;

    fn into_iter(self) -> Records<R> {
        let last = last_uses(&self.records);
        Records { reader: self, next: 0, last, live: HashMap::new(), failed: false }
    }
}

impl<R: Read + Seek> Iterator for Records<R> {
    type Item = io::Result<(Record, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let i = self.next;
        if self.failed || i >= self.reader.records.len() {
            return None;
        }
        self.next += 1;
        match self.reader.in_order(i, &self.last, &mut self.live) {
            Ok(body) => {
                if self.last[i] != 0 {
                    self.live.insert(i, body.clone());
                }
                Some(Ok((self.reader.records[i].clone(), body)))
            }
            Err(e) => {
                self.failed = true;
                Some(Err(e))
            }
        }
    }
}

fn invalid(e: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    // Kani: the same kind without its message (a boxed `dyn Error` is beyond what CBMC models in
    // memory); no proof checks the message
    if cfg!(kani) {
        return io::ErrorKind::InvalidData.into();
    }
    io::Error::new(io::ErrorKind::InvalidData, e)
}

fn write_varint(out: &mut impl Write, v: u64) -> io::Result<()> {
    let mut buf = Vec::with_capacity(10);
    codec::write_varint(&mut buf, v);
    out.write_all(&buf)
}

/// A canonical varint from a stream; `None` when the stream ends inside it.
fn read_varint(src: &mut impl Read) -> io::Result<Option<u64>> {
    let mut buf = Vec::with_capacity(10);
    let mut byte = [0];
    loop {
        if src.read(&mut byte)? == 0 {
            return Ok(None);
        }
        buf.push(byte[0]);
        if byte[0] & 0x80 == 0 || buf.len() == 10 {
            return codec::read_varint(&buf).map(|(v, _)| Some(v)).map_err(invalid);
        }
    }
}

/// Kani proofs over every input of a bounded size: the reader's parsing and index arithmetic never
/// panic, and admit only what SPEC.md §7 allows. zstd and SHA-256 (in `rebuild`) are C and assembly
/// Kani does not model; the property tests and the `log` fuzz target cover them.
#[cfg(kani)]
mod proofs {
    use super::*;
    use std::io::Cursor;

    #[kani::proof]
    #[kani::unwind(12)]
    fn a_varint_from_a_stream_is_the_codecs_or_ends_early() {
        let bytes: [u8; 11] = kani::any();
        let len: usize = kani::any_where(|&l: &usize| l <= 11);
        match read_varint(&mut &bytes[..len]) {
            Ok(Some(v)) => {
                let mut again = Vec::new();
                codec::write_varint(&mut again, v);
                assert!(again[..] == bytes[..again.len()], "the canonical encoding it read");
            }
            // the stream ended inside it: every byte read was a continuation byte
            Ok(None) => assert!(len < 10 && bytes[..len].iter().all(|b| b & 0x80 != 0)),
            Err(e) => assert!(e.kind() == io::ErrorKind::InvalidData),
        }
    }

    /// Any bytes (up to 5: one record's header and payload), any record count and window: a record
    /// is admitted only if it fits the file and names a base the count and window allow. `index`
    /// pushes only what this returns, with the count so far, so every index it builds holds this.
    #[kani::proof]
    #[kani::unwind(7)]
    fn a_record_is_admitted_only_if_it_fits_the_file_and_the_window() {
        let bytes: [u8; 5] = kani::any();
        let len: usize = kani::any_where(|&l: &usize| l <= 5);
        let (n, window): (u64, u64) = (kani::any(), kani::any());
        let mut src = Tiny { bytes, len, pos: 0 };
        if let Ok(Some(r)) = next_record(&mut src, len as u64, n, window) {
            assert!(r.back <= n && r.back <= window);
            assert!(r.offset + r.stored <= len as u64);
            assert!(src.pos as u64 == r.offset + r.stored, "the next record starts after this one");
        }
    }

    /// A file of up to 5 bytes, read a byte at a time: what `Cursor` does, in less for CBMC to model.
    struct Tiny {
        bytes: [u8; 5],
        len: usize,
        pos: usize,
    }

    impl Read for Tiny {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if buf.is_empty() || self.pos >= self.len {
                return Ok(0);
            }
            buf[0] = self.bytes[self.pos];
            self.pos += 1;
            Ok(1)
        }
    }

    impl Seek for Tiny {
        fn seek(&mut self, to: SeekFrom) -> io::Result<u64> {
            match to {
                SeekFrom::Start(p) if p <= self.len as u64 => self.pos = p as usize,
                SeekFrom::Current(0) => {}
                _ => return Err(io::Error::from(io::ErrorKind::InvalidInput)),
            }
            Ok(self.pos as u64)
        }
    }

    /// Any index `open` can admit: the chain behind any record ends at one stored whole, in bounds.
    #[kani::proof]
    #[kani::unwind(6)]
    fn a_chain_walks_down_to_a_whole_record() {
        const N: usize = 4;
        let backs: [u64; N] = kani::any();
        let records: Vec<Record> = (0..N)
            .map(|i| {
                kani::assume(backs[i] <= i as u64);
                Record { meta: Vec::new(), back: backs[i], stored: 0, offset: 0 }
            })
            .collect();
        let i: usize = kani::any_where(|&i: &usize| i < N);
        let c = chain(&records, i);
        assert!(c[0] == i && records[*c.last().unwrap()].back == 0);
        for w in c.windows(2) {
            assert!(w[1] < w[0] && w[0] - w[1] == records[w[0]].back as usize);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "encrypt")]
    mod sealed {
        use super::*;
        use std::io::Cursor;

        fn key(b: u8) -> Key {
            Key::new([b; 32])
        }

        fn sealed_file(k: &Key, records: &[(&[u8], &[u8])]) -> Vec<u8> {
            let mut w = Writer::new_sealed(Vec::new(), 4, k).unwrap();
            for (meta, body) in records {
                w.append(meta, Bytes::copy_from_slice(body)).unwrap();
            }
            w.into_inner()
        }

        const RECORDS: [(&[u8], &[u8]); 3] = [
            (b"m0", b"the prompt, turn one"),
            (b"m1", b"the prompt, turn one; turn two"),
            (b"m2", b"the prompt, turn one; turn two; turn three"),
        ];

        #[test]
        fn a_sealed_file_reads_back_with_its_key_only() {
            let file = sealed_file(&key(1), &RECORDS);
            assert_eq!(file[4], VERSION_SEALED_COMPACT);
            assert!(!file.windows(10).any(|w| w == b"the prompt"), "no body in the clear");
            let r = Reader::open(Cursor::new(&file), 1 << 20).unwrap();
            assert!(r.is_sealed());
            assert_eq!(
                r.records().iter().map(|r| &r.meta[..]).collect::<Vec<_>>(),
                [b"m0", b"m1", b"m2"],
                "meta in the clear"
            );
            let mut without = r;
            assert!(without.get(0).unwrap_err().to_string().contains("give its key"));
            let wrong = Reader::open(Cursor::new(&file), 1 << 20).unwrap().with_key(&key(2));
            assert!(wrong.unwrap_err().to_string().contains("another key"));
            let mut r = Reader::open(Cursor::new(&file), 1 << 20).unwrap().with_key(&key(1)).unwrap();
            for (i, (_, body)) in RECORDS.iter().enumerate() {
                assert_eq!(r.get(i).unwrap(), *body);
            }
            let mut scanned = Vec::new();
            r.scan(|_, b| {
                scanned.push(b.to_vec());
                Ok(())
            })
            .unwrap();
            assert_eq!(scanned, RECORDS.map(|r| r.1.to_vec()));
            assert!(r.records()[1].back > 0, "sealed records still delta");
        }

        #[test]
        fn a_key_is_refused_for_a_file_not_sealed() {
            let mut w = Writer::new(Vec::new(), 4).unwrap();
            w.append(b"m", Bytes::from_static(b"plain")).unwrap();
            let r = Reader::open(Cursor::new(w.into_inner()), 1 << 20).unwrap();
            assert!(!r.is_sealed());
            assert!(r.with_key(&key(1)).unwrap_err().to_string().contains("not sealed"));
        }

        #[test]
        fn each_record_has_a_nonce_of_its_own() {
            // the same delta and meta at two indexes: never the same keystream
            let sealer = seal::Sealer::new(&key(1), &[7; 16]);
            let (a, b) = (sealer.seal(0, 0, b"m", b"same").unwrap(), sealer.seal(1, 0, b"m", b"same").unwrap());
            assert_ne!(a[..4], b[..4], "the ciphertexts differ, not only the tags");
            assert_eq!(seal::nonce(0).as_slice(), [0; 12]);
            assert_eq!(
                seal::nonce(0x0102).as_slice(),
                [2, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
                "u64le(index), then 4 zero bytes"
            );
        }

        #[test]
        fn a_sealed_reader_shows_no_key_in_its_debug() {
            let file = sealed_file(&key(0xab), &RECORDS);
            let r = Reader::open(Cursor::new(file), 1 << 20).unwrap().with_key(&key(0xab)).unwrap();
            let shown = format!("{r:?}");
            assert!(shown.contains("Sealer"), "{shown}");
            assert!(!shown.contains("171, 171") && !shown.contains("abab"), "no key bytes: {shown}");
        }

        #[test]
        fn an_altered_moved_or_relabelled_record_does_not_open() {
            let file = sealed_file(&key(1), &RECORDS);
            let read = |f: Vec<u8>, i: usize| {
                Reader::open(Cursor::new(f), 1 << 20).and_then(|r| r.with_key(&key(1))).and_then(|mut r| r.get(i))
            };
            let r = Reader::open(Cursor::new(&file), 1 << 20).unwrap();
            let (off, meta_at) = (r.records()[0].offset as usize, r.records()[0].offset as usize - 3);
            let mut flipped = file.clone();
            flipped[off] ^= 1;
            assert!(read(flipped, 0).unwrap_err().to_string().contains("does not open"));
            let mut relabelled = file.clone();
            relabelled[meta_at] = b'X'; // "m0" -> "X0": the meta is vouched for
            assert!(read(relabelled, 0).unwrap_err().to_string().contains("does not open"));
            // the same bytes under another index or base: the place is vouched for too
            let sealer = seal::Sealer::new(&key(1), &[7; 16]);
            let sealed = sealer.seal(0, 0, b"m", b"delta").unwrap();
            assert_eq!(sealer.open(0, 0, b"m", &sealed).unwrap(), b"delta");
            assert!(sealer.open(1, 0, b"m", &sealed).is_err(), "another index");
            assert!(sealer.open(0, 1, b"m", &sealed).is_err(), "another base");
            assert!(seal::Sealer::new(&key(1), &[8; 16]).open(0, 0, b"m", &sealed).is_err(), "another salt");
            let salt = file[6..22].to_vec();
            let mut other_salt = file.clone();
            other_salt[6] ^= 1; // another file's salt: another file key
            assert!(read(other_salt, 0).is_err());
            assert_eq!(salt.len(), 16);
        }

        #[test]
        fn a_key_is_64_hex_digits() {
            let k = Key::from_hex(&format!("  {}\n", "0f".repeat(32))).unwrap();
            assert_eq!(k.0, [0x0f; 32]);
            assert_eq!(Key::from_hex(&"AB".repeat(32)).unwrap().0, [0xab; 32]);
            for bad in ["", "0f", &"0f".repeat(31), &"0f".repeat(33), &format!("{}zz", "0f".repeat(31))] {
                assert!(Key::from_hex(bad).is_err(), "{bad:?}");
            }
            assert_ne!(key(1).id(), key(2).id());
            assert_eq!(format!("{:?}", key(1)), format!("Key({})", crate::hex(&key(1).id())), "the id, not the key");
        }

        #[test]
        fn every_sealed_file_gets_its_own_salt() {
            let (a, b) = (sealed_file(&key(1), &RECORDS[..1]), sealed_file(&key(1), &RECORDS[..1]));
            assert_ne!(a[6..22], b[6..22]);
            assert_ne!(a, b, "the same record, sealed twice, differs");
        }

        #[test]
        fn a_truncated_sealed_header_is_refused() {
            let file = sealed_file(&key(1), &[]);
            assert_eq!(file.len(), 6 + 24);
            for cut in 6..file.len() {
                assert!(Reader::open(Cursor::new(&file[..cut]), 1 << 20).is_err(), "{cut}");
            }
            assert!(Reader::open(Cursor::new(&file), 1 << 20).unwrap().records().is_empty());
        }

        #[test]
        fn v2_sealed_files_with_base_hash_still_read_back() {
            let k = key(9);
            let salt = [42u8; 16];
            let sealer = seal::Sealer::new(&k, &salt);
            let body = b"legacy sealed body";
            let delta = codec::encode_v1(b"", &codec::hash(b""), body, &codec::hash(body));
            let sealed = sealer.seal(0, 0, b"m0", &delta).unwrap();
            let mut file = b"DPK1\x02\x04".to_vec();
            file.extend_from_slice(&salt);
            file.extend_from_slice(&k.id());
            write_varint(&mut file, 0).unwrap();
            write_varint(&mut file, 2).unwrap();
            file.extend_from_slice(b"m0");
            write_varint(&mut file, sealed.len() as u64).unwrap();
            file.extend_from_slice(&sealed);
            let mut r = Reader::open(Cursor::new(&file), 1 << 20).unwrap().with_key(&k).unwrap();
            assert_eq!(r.get(0).unwrap(), body);
        }
    }
    use crate::hex;
    use proptest::prelude::*;
    use std::io::Cursor;

    /// A gateway's request after `turns` turns: a 20 KB system prompt of its own that does not
    /// compress by itself (hex of hashes), then the turns.
    fn request(name: &str, turns: usize) -> Bytes {
        let system: String = (0..300).map(|i| hex(&codec::hash(format!("{name}{i}").as_bytes()))).collect();
        let msgs: String = (0..turns).map(|i| format!(r#"{{"role":"user","content":"{name} turn {i}"}},"#)).collect();
        Bytes::from(format!(r#"{{"system":"{system}","messages":[{msgs}{{}}]}}"#))
    }

    fn write(window: usize, records: &[(Vec<u8>, Bytes)]) -> Vec<u8> {
        let mut w = Writer::new(Vec::new(), window).unwrap();
        for (i, (meta, body)) in records.iter().enumerate() {
            assert_eq!(w.append(meta, body.clone()).unwrap(), i as u64);
        }
        w.flush().unwrap();
        w.into_inner()
    }

    fn open(file: &[u8]) -> io::Result<Reader<Cursor<&[u8]>>> {
        Reader::open(Cursor::new(file), 1 << 26)
    }

    fn scanned(file: &[u8]) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let mut out = Vec::new();
        open(file)?.scan(|r, body| {
            out.push((r.meta.clone(), body.to_vec()));
            Ok(())
        })?;
        Ok(out)
    }

    #[test]
    fn interleaved_conversations_cost_about_their_new_bytes() {
        let mut records = Vec::new();
        for turn in 1..=10 {
            for name in ["a", "b", "c"] {
                records.push((format!("{name}{turn}").into_bytes(), request(name, turn)));
            }
        }
        let file = write(4, &records);
        let raw: usize = records.iter().map(|(_, b)| b.len()).sum();
        let first_turns: usize = records[..3].iter().map(|(_, b)| b.len()).sum();
        assert!(file.len() < first_turns + 200 * records.len(), "{} bytes for {raw}", file.len());
        let r = open(&file).unwrap();
        assert!(r.records()[3..].iter().all(|r| r.back == 3), "each finds its own conversation");
        let back: Vec<_> = scanned(&file).unwrap();
        assert_eq!(back, records.iter().map(|(m, b)| (m.clone(), b.to_vec())).collect::<Vec<_>>());
    }

    #[test]
    fn a_reader_iterates_its_records_in_order_as_scan_reads_them() {
        let records: Vec<_> =
            (1..=6).flat_map(|t| ["a", "b"].map(|n| (format!("{n}{t}").into_bytes(), request(n, t)))).collect();
        let file = write(2, &records);
        let iterated: Vec<(Vec<u8>, Vec<u8>)> =
            open(&file).unwrap().into_iter().map(|r| r.map(|(rec, body)| (rec.meta, body)).unwrap()).collect();
        assert_eq!(iterated, scanned(&file).unwrap());
        let mut bad = file.clone();
        *bad.last_mut().unwrap() ^= 0xff;
        let mut it = open(&bad).unwrap().into_iter();
        assert_eq!(it.by_ref().take(11).filter(Result::is_ok).count(), 11);
        assert!(it.next().unwrap().is_err(), "the corrupt last record");
        assert!(it.next().is_none(), "and nothing after it");
    }

    #[test]
    fn spans_whose_ids_come_first_still_find_their_trace() {
        // ids at the front: a span shares ~30 edge bytes with its own trace's last span, and more
        // with another trace's span at the same turn (their last turns end alike)
        let span = |t: usize, s: usize| {
            let prompt = String::from_utf8(request(&format!("t{t}"), s + 1).to_vec()).unwrap();
            let last_turn = "tell me more ".repeat(s); // ends the same in every trace
            Bytes::from(format!(r#"{{"trace_id":"t{t}","span_id":"s{s}","prompt":{prompt:?},"turn":"{last_turn}"}}"#))
        };
        let records: Vec<_> = (0..6).flat_map(|s| (0..3).map(move |t| (vec![], span(t, s)))).collect();
        let file = write(4, &records);
        let r = open(&file).unwrap();
        assert!(r.records()[3..].iter().all(|r| r.back == 3), "{:?}", r.records());
        assert_eq!(scanned(&file).unwrap().len(), records.len());
    }

    #[test]
    fn any_record_is_read_on_its_own() {
        let records: Vec<_> = (1..=100).map(|t| (vec![], request("a", t))).collect();
        let file = write(1, &records);
        let mut r = open(&file).unwrap();
        for i in [99, 0, 64, 65, 37] {
            assert_eq!(r.get(i).unwrap(), records[i].1, "record {i}");
        }
        assert_eq!(r.get(100).unwrap_err().kind(), io::ErrorKind::NotFound);
        // against the one before (the window's edge), whole where the byte budget restarts a chain
        assert!(
            r.records()[1..].iter().all(|r| r.back <= 1) && r.records().iter().filter(|r| r.back == 1).count() > 90
        );
        assert_eq!(scanned(&file).unwrap().len(), 100);
    }

    #[test]
    fn a_resent_context_deltas_against_the_base_sharing_the_most_not_the_newest_small_enough() {
        let context: String = (0..1600).map(|i| hex(&codec::hash(format!("p{i}").as_bytes()))).collect();
        let (cut, junk) = (context.len() * 99 / 100, "j".repeat(1000));
        let old = Bytes::from(context.clone()); // all of the context
        let new = Bytes::from(format!("{}{junk}", &context[..cut])); // 99% of it: small, not smallest
        let target = Bytes::from(format!("{context} and a new turn"));
        let file = write(4, &[(vec![], old), (vec![], new), (vec![], target)]);
        let r = open(&file).unwrap();
        assert_eq!(r.records()[2].back, 2);
        assert!(r.records()[2].stored < 200, "{} bytes", r.records()[2].stored);
    }

    #[test]
    fn with_no_base_making_it_small_the_smallest_delta_wins_and_the_newest_on_a_tie() {
        let random = |tag: &str, n: usize| -> String {
            (0..n).map(|i| hex(&codec::hash(format!("{tag}{i}").as_bytes()))).collect()
        };
        // the target shares half its bytes with `half`, in the middle (its edges are its own), and
        // nothing with `other`: no delta comes under 1/64 of it
        let shared = random("shared", 64);
        let half = Bytes::from(format!("{}{shared}{}", random("h1", 32), random("h2", 32)));
        let other = Bytes::from(random("other", 128));
        let target = Bytes::from(format!("{}{shared}{}", random("t1", 32), random("t2", 32)));
        let file = write(4, &[(vec![], half.clone()), (vec![], other.clone()), (vec![], target.clone())]);
        assert_eq!(open(&file).unwrap().records()[2].back, 2, "the base it shares half with");
        // two bases equally good: the newer one (a shorter way back)
        let file = write(4, &[(vec![], half.clone()), (vec![], half), (vec![], other), (vec![], target)]);
        assert_eq!(open(&file).unwrap().records()[3].back, 2);
    }

    #[test]
    fn flush_reaches_the_underlying_writer() {
        #[derive(Default)]
        struct Flushes(Vec<u8>, usize);
        impl Write for Flushes {
            fn write(&mut self, b: &[u8]) -> io::Result<usize> {
                self.0.extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                self.1 += 1;
                Ok(())
            }
        }
        let mut w = Writer::new(Flushes::default(), 1).unwrap();
        w.append(b"", Bytes::from_static(b"x")).unwrap();
        w.flush().unwrap();
        assert_eq!(w.into_inner().1, 1);
    }

    #[test]
    fn a_long_trace_keeps_its_own_chain() {
        // 100 spans per trace, interleaved: at depth 64 each trace restarts whole rather than
        // jumping to another trace
        let span = |n: &str, t: usize| Bytes::from((0..t).map(|i| format!("{n}{i} ")).collect::<String>());
        let records: Vec<_> = (1..=100).flat_map(|t| ["a", "b", "c"].map(|n| (vec![], span(n, t)))).collect();
        let file = write(4, &records);
        let r = open(&file).unwrap();
        assert!(r.records()[3..].iter().all(|r| r.back == 3 || r.back == 0), "{:?}", r.records());
        assert_eq!(r.records()[64 * 3].back, 0, "restarts at depth 64");
        assert_eq!(r.records()[65 * 3].back, 3, "resumes its own chain after restart");
    }

    #[test]
    fn a_conversation_writes_a_whole_record_at_most_every_64() {
        let records: Vec<_> =
            (0..200).map(|i| (vec![], Bytes::from(format!("prefix {}", "x".repeat(i + 1))))).collect();
        let file = write(16, &records);
        let r = open(&file).unwrap();
        let mut since_whole = 0;
        for rec in r.records() {
            if rec.back == 0 {
                since_whole = 0;
            } else {
                since_whole += 1;
                assert!(since_whole < 64, "chain exceeded 64 records");
            }
        }
        assert_eq!(r.records()[64].back, 0);
        assert_eq!(r.records()[128].back, 0);
        assert_eq!(r.records()[192].back, 0);
    }

    #[test]
    fn reading_a_record_rebuilds_a_bounded_chain() {
        // by bytes: ~20 KB bodies against a (test-sized) 1 MiB budget
        let records: Vec<_> = (1..=100).map(|t| (vec![], request("a", t))).collect();
        let file = write(1, &records);
        let r = open(&file).unwrap();
        let restart = r.records().iter().skip(1).position(|r| r.back == 0).unwrap() + 1;
        let chain: usize = records[..restart + 1].iter().map(|(_, b)| b.len()).sum();
        assert!(chain > MAX_CHAIN_BYTES, "restarted at {restart}, its chain would rebuild {chain} bytes");
        assert!(chain - records[restart].1.len() <= MAX_CHAIN_BYTES);
        // by records: tiny bodies never reach the byte budget
        let records: Vec<_> = (0..MAX_DEPTH + 1).map(|i| (vec![], Bytes::from(format!("x{i}")))).collect();
        let file = write(1, &records);
        let r = open(&file).unwrap();
        assert_eq!(r.records()[MAX_DEPTH].back, 0, "a chain stops at {MAX_DEPTH} records");
        assert!(r.records()[1..MAX_DEPTH].iter().all(|r| r.back == 1));
    }

    #[test]
    fn an_unrelated_body_is_stored_whole_and_a_window_of_0_stores_all_whole() {
        let file = write(4, &[(vec![], request("a", 1)), (vec![], Bytes::from_static(b"tiny"))]);
        assert_eq!(open(&file).unwrap().records()[1].back, 0, "it shares no byte with the base");
        let file = write(0, &[(vec![], request("a", 1)), (vec![], request("a", 2))]);
        assert!(open(&file).unwrap().records().iter().all(|r| r.back == 0));
        assert_eq!(scanned(&file).unwrap()[1].1, request("a", 2));
    }

    #[test]
    fn the_layout_is_the_spec() {
        let file = write(8, &[(b"m".to_vec(), Bytes::from_static(b"hello"))]);
        assert_eq!(&file[..6], b"DPK1\x03\x08");
        // back 0, meta "m", then the compact delta (version 2, target hash, varints, zstd frame)
        assert_eq!(&file[6..9], b"\x00\x01m");
        assert_eq!(file[9] as usize, file.len() - 10);
        assert_eq!(file[10], 2, "DPD1 version 2");
        assert_eq!(&file[11..43], &codec::hash(b"hello"));
    }

    #[test]
    fn v1_files_with_base_hash_still_read_back_and_check_their_base() {
        // hand-built DPK1 v1 file with full DPD1 deltas (both v1 and v2 deltas inside)
        let b0 = b"hello world";
        let b1 = b"hello brave world";
        let d0 = codec::encode_v1(b"", &codec::hash(b""), b0, &codec::hash(b0));
        let d1 = codec::encode(b0, &codec::hash(b0), b1, &codec::hash(b1));
        let mut file = b"DPK1\x01\x04".to_vec();
        for (back, d) in [(0u64, &d0), (1u64, &d1)] {
            write_varint(&mut file, back).unwrap();
            write_varint(&mut file, 0).unwrap();
            write_varint(&mut file, d.len() as u64).unwrap();
            file.extend_from_slice(d);
        }
        let mut r = open(&file).unwrap();
        assert_eq!(r.get(0).unwrap(), b0);
        assert_eq!(r.get(1).unwrap(), b1);
        assert_eq!(scanned(&file).unwrap(), vec![(vec![], b0.to_vec()), (vec![], b1.to_vec())]);
        // corrupting the base hash in a v1 record is still refused
        let d1_pos = 6 + 3 + d0.len() + 3;
        file[d1_pos + 5] ^= 1;
        assert!(open(&file).unwrap().get(1).is_err());
    }

    #[test]
    fn keyed_sessions_find_their_base_beyond_the_recent_window() {
        // 32 sessions interleaved (> 16 recent window): each turn 2 finds its own session 32 back
        let mut w = Writer::new(Vec::new(), 64).unwrap();
        let mut bodies = Vec::new();
        for turn in 1..=2 {
            for s in 0..32usize {
                let body = request(&format!("s{s}"), turn);
                let key = format!("trace-{s:032x}");
                w.append_keyed(b"", body.clone(), None, &[key.as_bytes()]).unwrap();
                bodies.push(body);
            }
        }
        let file = w.into_inner();
        let r = open(&file).unwrap();
        assert!(r.records()[32..].iter().all(|rec| rec.back == 32), "every session found its own base 32 back");
        assert_eq!(scanned(&file).unwrap().into_iter().map(|(_, b)| b).collect::<Vec<_>>(), bodies);
    }

    #[test]
    fn dpd1_base_hint_finds_the_named_base_beyond_the_recent_window() {
        let mut w = Writer::new(Vec::new(), 64).unwrap();
        let mut first_hashes = Vec::new();
        let mut bodies = Vec::new();
        for s in 0..24usize {
            let body = request(&format!("h{s}"), 1);
            first_hashes.push(codec::hash(&body));
            w.append_keyed(b"", body.clone(), None, &[]).unwrap();
            bodies.push(body);
        }
        for (s, bh) in first_hashes.iter().enumerate() {
            let body = request(&format!("h{s}"), 2);
            w.append_keyed(b"", body.clone(), Some(bh), &[]).unwrap();
            bodies.push(body);
        }
        let file = w.into_inner();
        let r = open(&file).unwrap();
        assert!(r.records()[24..].iter().all(|rec| rec.back == 24), "every DPD1 delta used its named base");
        assert_eq!(scanned(&file).unwrap().into_iter().map(|(_, b)| b).collect::<Vec<_>>(), bodies);
    }

    #[test]
    fn session_prefix_key_identifies_a_conversation_across_turns() {
        let a1 =
            br#"{"model":"claude","system":"be helpful","messages" : [ {"role":"user","content":"fix } \"parser\""}]}"#;
        let a2 = br#"{"model":"claude","system":"be helpful","messages" : [ {"role":"user","content":"fix } \"parser\""},{"role":"assistant","content":"ok"}]}"#;
        let a3 =
            br#"{"model":"claude","system":"be helpful","messages" : [ {"role":"user","content":"fix } \"lexer\""}]}"#;
        let b1 = br#"{"model":"claude","system":"be helpful","messages" : [ {"role":"user","content":"fix lexer"}]}"#;
        assert_eq!(session_prefix_key(a1), session_prefix_key(a2));
        assert!(session_prefix_key(a1).is_some());
        assert_ne!(session_prefix_key(a1), session_prefix_key(a3), "differs after embedded brace in string");
        assert_ne!(session_prefix_key(a1), session_prefix_key(b1));
        // OpenAI style: system or developer message first, then user message
        let o1 = br#"{"model":"gpt-4o","messages":[{"role":"system","content":"be helpful"},{"role":"user","content":"one"}]}"#;
        let o2 = br#"{"model":"gpt-4o","messages":[{"role":"system","content":"be helpful"},{"role":"user","content":"one"},{"role":"assistant","content":"hi"}]}"#;
        let o3 = br#"{"model":"gpt-4o","messages":[{"role":"system","content":"be helpful"},{"role":"user","content":"two"}]}"#;
        assert_eq!(session_prefix_key(o1), session_prefix_key(o2));
        assert_ne!(session_prefix_key(o1), session_prefix_key(o3));
        let dev1 = br#"{"input":[{"role":"developer","content":"sys"},{"role":"user","content":"u1"}]}"#;
        let dev2 = br#"{"input":[{"role":"developer","content":"sys"},{"role":"user","content":"u2"}]}"#;
        assert!(session_prefix_key(dev1).is_some());
        assert_ne!(session_prefix_key(dev1), session_prefix_key(dev2));
        let gem = br#"{"contents":[{"role":"user","parts":[{"text":"hi"}]}]}"#;
        assert!(session_prefix_key(gem).is_some());
        for bad in [
            &b"not json at all"[..],
            br#"{"messages":[123]}"#,
            br#"{"messages":[{"a":"unclosed"#,
            br#"{"messages":123}"#,
        ] {
            assert_eq!(session_prefix_key(bad), None, "{:?}", String::from_utf8_lossy(bad));
        }
    }

    #[test]
    fn last_uses_tracks_when_each_base_is_last_needed() {
        let recs: Vec<Record> =
            [0, 1, 1, 3, 0].into_iter().map(|back| Record { meta: vec![], back, stored: 0, offset: 0 }).collect();
        // rec 0 used by 1 and 3 -> last_use[0] = 3; rec 1 used by 2 -> last_use[1] = 2; 2,3,4 unused
        assert_eq!(last_uses(&recs), vec![3, 2, 0, 0, 0]);
        // scan a file where one base (record 0) is used by two later records (1 and 2)
        let base = request("branch", 1);
        let s = String::from_utf8_lossy(&base);
        let c1 = Bytes::from(format!("{} alpha", &s[..s.len() - 40]));
        let c2 = Bytes::from(format!("{s} beta"));
        let file = write(4, &[(vec![], base.clone()), (vec![], c1.clone()), (vec![], c2.clone())]);
        let r = open(&file).unwrap();
        assert_eq!(r.records()[1].back, 1);
        assert_eq!(r.records()[2].back, 2);
        assert_eq!(
            scanned(&file).unwrap(),
            vec![(vec![], base.to_vec()), (vec![], c1.to_vec()), (vec![], c2.to_vec())]
        );
    }

    #[test]
    fn fallback_is_capped_at_four_recent_candidates() {
        let random = |tag: &str, n: usize| -> String {
            (0..n).map(|i| hex(&codec::hash(format!("{tag}{i}").as_bytes()))).collect()
        };
        let shared = random("mid", 64);
        let base = Bytes::from(format!("{}{shared}{}", random("b1", 32), random("b2", 32)));
        let target = Bytes::from(format!("{}{shared}{}", random("t1", 32), random("t2", 32)));
        let filler = |k: usize| Bytes::from(random(&format!("f{k}"), 128));
        // 3 fillers between base and target -> base is 4th newest -> found in fallback
        let recs4 = vec![
            (vec![], base.clone()),
            (vec![], filler(1)),
            (vec![], filler(2)),
            (vec![], filler(3)),
            (vec![], target.clone()),
        ];
        assert_eq!(open(&write(16, &recs4)).unwrap().records()[4].back, 4);
        // 4 fillers between base and target -> base is 5th newest -> outside the 4-try fallback cap
        let recs5 = vec![
            (vec![], base),
            (vec![], filler(1)),
            (vec![], filler(2)),
            (vec![], filler(3)),
            (vec![], filler(4)),
            (vec![], target),
        ];
        assert_eq!(open(&write(16, &recs5)).unwrap().records()[5].back, 0);
    }

    #[test]
    fn keyed_index_evicts_oldest_past_cap_and_updates_in_place() {
        let mut keyed = Keyed { max_bytes: 35, ..Keyed::default() };
        let mk =
            |index: u64, len: usize| Arc::new(Recent { index, body: Bytes::from(vec![0u8; len]), depth: 0, chain: 0 });
        let k1 = codec::hash(b"k1");
        let k2 = codec::hash(b"k2");
        let k3 = codec::hash(b"k3");
        keyed.insert(k1, mk(0, 37), 4); // over max_bytes: skipped
        assert!(keyed.map.is_empty());
        keyed.insert(k1, mk(0, 35), 4); // exactly max_bytes: kept
        assert_eq!((keyed.map.len(), keyed.bytes), (1, 35));
        keyed.insert(k1, mk(0, 10), 2);
        keyed.insert(k2, mk(1, 20), 2);
        keyed.insert(k1, mk(2, 15), 2); // update k1 in place (total 35 == max_bytes)
        assert_eq!((keyed.map.len(), keyed.bytes), (2, 35));
        keyed.insert(k3, mk(3, 5), 2); // evicts k2 (oldest), keeps updated k1
        assert!(!keyed.map.contains_key(&k2));
        assert_eq!(keyed.map[&k1].index, 2);
        assert_eq!((keyed.map.len(), keyed.bytes), (2, 20));
        // byte-budget eviction with count room to spare
        keyed.insert(k2, mk(4, 25), 4); // 20 + 25 = 45 > 35 -> evicts k1 (15), leaves k3 (5) + k2 (25) = 30
        assert!(!keyed.map.contains_key(&k1));
        assert_eq!((keyed.map.len(), keyed.bytes), (2, 30));
        assert_eq!(keyed.order.len(), 2);
    }

    #[test]
    fn a_file_cut_short_keeps_every_whole_record() {
        let records: Vec<_> = (1..=5).map(|t| (b"meta".to_vec(), request("a", t))).collect();
        let file = write(2, &records);
        let ends: Vec<usize> = (0..=5).map(|n| write(2, &records[..n]).len()).collect();
        for cut in 6..file.len() {
            let whole = ends.iter().rposition(|&e| e <= cut).unwrap();
            let r = open(&file[..cut]).unwrap();
            assert_eq!((r.records().len(), r.truncated), (whole, ends[whole] != cut), "cut at {cut}");
        }
        assert_eq!(scanned(&file[..file.len() - 1]).unwrap().len(), 4);
    }

    #[test]
    fn what_is_not_a_dpk1_file_is_refused() {
        for bad in [&b""[..], b"DPK", b"DPD1\x01\x00", b"DPK1\x02\x00", b"DPK1\x01"] {
            assert_eq!(open(bad).unwrap_err().kind(), io::ErrorKind::InvalidData, "{bad:?}");
        }
        // a record naming a base before the first record, or beyond the window
        assert!(open(b"DPK1\x01\x02\x01\x00\x00").is_err());
        let mut file = write(1, &[(vec![], request("a", 1)), (vec![], request("a", 2))]);
        file.extend_from_slice(b"\x02\x00\x00");
        assert!(open(&file).is_err(), "back 2 over a window of 1");
    }

    #[test]
    fn a_record_rebuilt_against_the_wrong_base_is_refused() {
        // record 2 deltas against 1; point it at 0 instead (same window, a valid back)
        let records: Vec<_> = [request("a", 1), request("b", 1), request("b", 2)].map(|b| (vec![], b)).to_vec();
        let mut file = write(2, &records);
        assert_eq!(open(&file).unwrap().records()[2].back, 1);
        let back_at = write(2, &records[..2]).len(); // record 2 starts with its back varint
        file[back_at] = 2;
        let err = open(&file).unwrap().get(2).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(scanned(&file).is_err());
    }

    #[test]
    fn a_body_over_the_readers_limit_is_refused() {
        let file = write(1, &[(vec![], request("a", 1))]);
        let mut r = Reader::open(Cursor::new(&file[..]), 100).unwrap();
        assert_eq!(r.get(0).unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        #[test]
        fn any_records_round_trip(
            window in 0usize..4,
            bodies in proptest::collection::vec(
                (proptest::collection::vec(any::<u8>(), 0..8), proptest::collection::vec(any::<u8>(), 0..300)),
                0..20,
            ),
        ) {
            // records that share bytes, as a log's do: each extends a random earlier one
            let mut records: Vec<(Vec<u8>, Bytes)> = Vec::new();
            for (i, (meta, tail)) in bodies.into_iter().enumerate() {
                let head = if i > 0 { records[tail.len() % i].1.to_vec() } else { vec![] };
                records.push((meta, Bytes::from([head, tail].concat())));
            }
            let file = write(window, &records);
            let mut r = open(&file).unwrap();
            prop_assert!(!r.truncated);
            for (i, (meta, body)) in records.iter().enumerate() {
                prop_assert_eq!(&r.records()[i].meta, meta);
                prop_assert_eq!(&r.get(i).unwrap(), body);
            }
            let expected: Vec<_> = records.iter().map(|(m, b)| (m.clone(), b.to_vec())).collect();
            prop_assert_eq!(scanned(&file).unwrap(), expected);
        }

        #[test]
        fn a_corrupted_file_never_yields_a_wrong_body(
            at in any::<proptest::sample::Index>(),
            flip in 1u8..,
        ) {
            let records: Vec<_> = (1..=3).map(|t| (vec![], request("a", t))).collect();
            let mut file = write(2, &records);
            let i = at.index(file.len());
            file[i] ^= flip;
            if let Ok(mut r) = open(&file) {
                let n = r.records().len();
                for (j, (_, expected)) in records.iter().enumerate().take(n) {
                    if let Ok(body) = r.get(j) {
                        prop_assert_eq!(&body, expected, "byte {} flipped", i);
                    }
                }
            }
        }
    }
}
