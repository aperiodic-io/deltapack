// DPD1 v1 (zstd reference = the base's middle) against a v2 (reference = the whole base) and
// fiber's prefix codec, on corpora of [u32 session][u32 len][body] (little endian), as fiber's
// bench/session/fetch_traces.py and bench/codecs/fetch_corpora.py write them.
//
//   cargo run --release -- <corpus.bin> single|inter [variant index]    CHECK=1 also decodes
//
// docs/prefix-codec.md has the results. A proof of concept outside the workspace: nothing here
// reaches the crate.
use deltapack::codec;
use sha2::{Digest, Sha256};
use std::time::Instant;
use zstd_safe::{CCtx, CParameter, DCtx, DParameter};

fn varint(out: &mut Vec<u8>, mut v: u64) { while v >= 0x80 { out.push(v as u8 | 0x80); v >>= 7; } out.push(v as u8); }
fn wlog(span: usize, max: u32) -> u32 { (usize::BITS - span.max(2).saturating_sub(1).leading_zeros()).clamp(10, max) }
fn cp(a: &[u8], b: &[u8]) -> usize { a.iter().zip(b).take_while(|(x, y)| x == y).count() }
fn cs(a: &[u8], b: &[u8]) -> usize { a.iter().rev().zip(b.iter().rev()).take_while(|(x, y)| x == y).count() }

fn zc(reference: &[u8], lit: &[u8], ldm: bool, crc: bool, maxw: u32) -> Vec<u8> {
    let mut c = CCtx::create();
    for p in [CParameter::CompressionLevel(3), CParameter::WindowLog(wlog(reference.len() + lit.len(), maxw)),
              CParameter::EnableLongDistanceMatching(ldm), CParameter::ChecksumFlag(crc)] { c.set_parameter(p).unwrap(); }
    c.set_pledged_src_size(Some(lit.len() as u64)).unwrap();
    if !reference.is_empty() { c.ref_prefix(reference).unwrap(); }
    let mut f = Vec::with_capacity(zstd_safe::compress_bound(lit.len()));
    c.compress2(&mut f, lit).unwrap();
    f
}
fn zd(reference: &[u8], f: &[u8], n: usize) -> Vec<u8> {
    let mut d = DCtx::create();
    d.set_parameter(DParameter::WindowLogMax(30)).unwrap();
    if !reference.is_empty() { d.ref_prefix(reference).unwrap(); }
    let mut o = Vec::with_capacity(n.max(1));
    assert_eq!(d.decompress(&mut o, f).unwrap(), n);
    o
}

fn check() -> bool { std::env::var_os("CHECK").is_some() }
#[derive(Clone, Copy, PartialEq)]
enum Enc { V1, V2, V2Target, V2NoHash, Prefix }

// One encoded record: stored bytes (excluding DPK1 meta framing), with a decode check.
fn encode(e: Enc, base: &[u8], t: &[u8]) -> Vec<u8> {
    match e {
        Enc::V1 => codec::encode(base, &codec::hash(base), t, &codec::hash(t)),
        Enc::V2 | Enc::V2Target | Enc::V2NoHash => {
            let p = cp(base, t);
            let s = cs(&base[p..], &t[p..]);
            let lit = &t[p..t.len() - s];
            let mut out = vec![];
            if e == Enc::V2 { out.extend_from_slice(b"DPD1\x02"); out.extend_from_slice(&Sha256::digest(base)); out.extend_from_slice(&Sha256::digest(t)); }
            if e == Enc::V2Target { out.extend_from_slice(b"DPK\x03"); out.extend_from_slice(&Sha256::digest(t)); }
            for v in [p, s, t.len()] { varint(&mut out, v as u64); }
            let f = zc(base, lit, true, false, 30);
            // check: the literal decodes against the whole base
            if check() { assert_eq!(zd(base, &f, lit.len()), lit); }
            out.extend_from_slice(&f);
            out
        }
        Enc::Prefix => {
            let f = zc(base, t, base.len() > (1 << 20), true, 30);
            if check() { assert_eq!(zd(base, &f, t.len()), t); }
            f
        }
    }
}

struct Rec { body: Vec<u8>, depth: usize, idx: u64 }
// A writer log: window of recent bodies, deltapack's base choice, chains cut at max_depth.
struct Log { e: Enc, window: usize, max_depth: usize, recent: std::collections::VecDeque<Rec>, next: u64, depth_max: usize }
impl Log {
    fn new(e: Enc, window: usize, max_depth: usize) -> Log { Log { e, window, max_depth, recent: Default::default(), next: 0, depth_max: 0 } }
    fn append(&mut self, t: &[u8]) -> usize {
        let fits: Vec<&Rec> = self.recent.iter().filter(|r| r.depth + 1 < self.max_depth).collect();
        let shared = |b: &[u8]| { let p = cp(b, t); p + cs(&b[p..], &t[p..]) };
        let best = fits.iter().map(|r| (shared(&r.body), *r)).max_by_key(|x| x.0);
        let (back, depth, d) = match best {
            Some((sh, r)) if sh * 2 >= t.len() => (self.next - r.idx, r.depth + 1, encode(self.e, &r.body, t)),
            _ => {
                let mut small: Option<(u64, usize, Vec<u8>)> = None;
                let mut hit = None;
                for r in fits.iter().rev() {
                    let d = encode(self.e, &r.body, t);
                    if d.len() * 64 <= t.len() { hit = Some((self.next - r.idx, r.depth + 1, d)); break; }
                    if small.as_ref().is_none_or(|s| d.len() < s.2.len()) { small = Some((self.next - r.idx, r.depth + 1, d)); }
                }
                hit.unwrap_or_else(|| {
                    let whole = encode(self.e, b"", t);
                    match small { Some(s) if s.2.len() < whole.len() => s, _ => (0, 0, whole) }
                })
            }
        };
        let mut hdr = vec![]; varint(&mut hdr, back); varint(&mut hdr, 0); varint(&mut hdr, d.len() as u64);
        self.depth_max = self.depth_max.max(depth);
        self.recent.push_back(Rec { body: t.to_vec(), depth, idx: self.next });
        if self.recent.len() > self.window { self.recent.pop_front(); }
        self.next += 1;
        hdr.len() + d.len()
    }
}

fn load(p: &str) -> Vec<(u32, Vec<u8>)> {
    let b = std::fs::read(p).unwrap();
    let mut i = 0; let mut v = vec![];
    while i < b.len() {
        let s = u32::from_le_bytes(b[i..i + 4].try_into().unwrap());
        let n = u32::from_le_bytes(b[i + 4..i + 8].try_into().unwrap()) as usize;
        v.push((s, b[i + 8..i + 8 + n].to_vec())); i += 8 + n;
    }
    v
}

// inter64r: 64 sessions open, next event from a random open one (xorshift, fixed seed)
fn inter(ev: &[(u32, Vec<u8>)], open_n: usize) -> Vec<usize> {
    let mut by: Vec<Vec<usize>> = vec![];
    for (i, (s, _)) in ev.iter().enumerate() { let s = *s as usize; if by.len() <= s { by.resize(s + 1, vec![]); } by[s].push(i); }
    let mut queue: std::collections::VecDeque<std::collections::VecDeque<usize>> = by.into_iter().filter(|v| !v.is_empty()).map(Into::into).collect();
    let mut open: Vec<std::collections::VecDeque<usize>> = vec![];
    let mut x: u64 = 0x9E3779B97F4A7C15; let mut out = vec![];
    loop {
        while open.len() < open_n { match queue.pop_front() { Some(q) => open.push(q), None => break } }
        if open.is_empty() { break; }
        x ^= x << 13; x ^= x >> 7; x ^= x << 17;
        let k = (x % open.len() as u64) as usize;
        out.push(open[k].pop_front().unwrap());
        if open[k].is_empty() { open.swap_remove(k); }
    }
    out
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let ev = load(&a[1]);
    let mode = a[2].as_str();
    let raw: usize = ev.iter().map(|e| e.1.len()).sum();
    let variants: &[(&str, Enc, usize, usize)] = &[
        ("dpd1-v1 window16 depth4096 (today)", Enc::V1, 16, 4096),
        ("dpd1-v1 prev depth64", Enc::V1, 1, 64),
        ("dpd1-v2 window16 depth4096", Enc::V2, 16, 4096),
        ("dpd1-v2 window16 depth64", Enc::V2, 16, 64),
        ("dpd1-v2 prev depth64", Enc::V2, 1, 64),
        ("dpk-v2 target-hash-only prev depth64", Enc::V2Target, 1, 64),
        ("dpd1-v2-nohash prev depth64", Enc::V2NoHash, 1, 64),
        ("fiber prefix prev depth64 (no copy)", Enc::Prefix, 1, 64),
    ];
    let only: Option<usize> = a.get(3).map(|s| s.parse().unwrap());
    for (vi, (name, e, w, d)) in variants.iter().enumerate() {
        if only.is_some_and(|o| o != vi) { continue; }
        let t0 = Instant::now();
        let mut stored = 0usize; let dmax;
        if mode == "single" {
            let mut logs: std::collections::HashMap<u32, Log> = Default::default();
            for (s, b) in &ev { stored += logs.entry(*s).or_insert_with(|| Log::new(*e, *w, *d)).append(b); }
            dmax = logs.values().map(|l| l.depth_max).max().unwrap();
        } else {
            let mut l = Log::new(*e, *w, *d);
            for i in inter(&ev, 64) { stored += l.append(&ev[i].1); }
            dmax = l.depth_max;
        }
        let el = t0.elapsed().as_secs_f64();
        println!("{mode}\t{name}\tratio {:.1}\tenc {:.1} MB/s\tdepth max {dmax}", raw as f64 / stored as f64, raw as f64 / el / 1e6);
    }
}
