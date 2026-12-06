# Fiber's trace codec, and what deltapack should take from it (2026-12-06)

Status: proposal. Nothing here is built in the crate; the numbers come from `bench/dpd1-v2/`, a
proof of concept outside the workspace.

## The answer

**Yes, take its one idea, not its format.** Fiber's trial (`results/codecs.md` in
aperiodic-io/fiber, 2026-12-04) found that zstd with the *whole* previous event as its prefix
stores 1.3 to 2.1× fewer bytes than deltapack on every trace corpus it ran. The reason is
narrow: DPD1 gives its zstd frame only the base's *middle* (`B[prefix .. len(B) - suffix]`) as a
reference. A new turn that repeats something older in the conversation (a file shown earlier,
the tool list, the system prompt) finds nothing to copy.

Change that one line, keep the rest of DPD1 (the prefix and suffix copies, the SHA-256s, the
window), and deltapack stores **2.0× more on SWE-agent traces** (49 → 99×), within 4% of
Fiber's codec. Three steps, in this order:

1. **DPD1 version 2: the zstd reference is the whole base.** A codec change: new version
   byte, both versions readable. The large win. It costs encode CPU (below).
2. **Cut chains at 64 records, not 4,096.** A writer constant, no format change. Costs 3–4% of
   ratio; a random read rebuilds at most 64 bodies, not 1,052.
3. **Choose a base by session, not only from the last 16 records.** The writer's base choice
   (and the reader's memory rule). This is where deltapack's own files are lost, because
   `collect` and `server --record-dir` write many conversations into one file. Not measured as
   built; estimated below.

What not to take: Fiber dropped the prefix and suffix copies and the hashes because its broker
already checksums and frames events. Deltapack's copies pay for themselves (below) and its
SHA-256s are the product's integrity promise (SPEC.md §3, §7). Fiber's root pointer
(`back` to the chain's root) serves retention inside a log; deltapack retains whole files.

## Why deltapack loses today

Fiber's measurement, reproduced here (`bench/dpd1-v2`, Claude Code corpus: today 13.1× and
5.6×, Fiber's codec 16.5× and 4.0×, the same as its table):

| corpus, one log a session | Fiber prefix | deltapack today |
|---|---:|---:|
| SWE-agent requests | 104.5× | 48.9× |
| the same as OTLP spans | 97.6× | 55.2× |
| OpenHands | 148.7× | 116.3× |
| Toucan (MCP) | 40.1× | 29.4× |
| Claude Code | 16.6× | 13.1× |

Fiber's notes on deltapack, each checked against the code here:

- **The reference is the middle only** (`codec::encode`: `reference = &base[prefix..base.len() -
  suffix]`). An LLM request is the previous request plus a turn, so the common prefix is nearly
  all of it and the middle is a few bytes. The literal (the new turn) is compressed against
  almost nothing.
- **64 bytes of hashes a record** (base and target SHA-256). On Claude Code's short sessions a
  stored record is about 0.5 KiB, so this is 10%.
- **Chains up to 4,096 records** (`log::MAX_DEPTH`): Fiber measured up to 1,707 in a random
  interleave. A `log get` of one record rebuilds that many bodies.
- **The base search falls back to trying every base in the window** when none shares half its
  bytes at the edges: encode drops to 9–25 MB/s with p99s up to 25 ms in a random interleave.

And where deltapack is right: **with many sessions in one log in random order, base search
over a window beats Fiber's previous-event codec** (20.0× against 10.8× on SWE-agent). Fiber
answered that by giving each session its own log, which its broker can do. Deltapack's files
cannot, today (step 3).

## Measured: the three variants

One VM (4 vCPUs, Linux 6.18, release build), one run a row pinned to one CPU. Ratios are
exact (bytes do not move between runs); encode MB/s is one run, so read it as ±10%. Every
encoded record is decoded and compared once with `CHECK=1` (all pass); the timed pass does not
decode. A record's stored size includes DPK1's `back`, `meta_len` and `delta_len` varints and an
empty meta.

Corpora are Fiber's, built by its scripts: **swe-full** (300 SWE-agent runs, 8,150 requests,
399 MB, each repeating the conversation), **swe-mask** (the same with old tool outputs elided,
246 MB) and **claude-code** (1,017 short Claude Code sessions, 4,690 requests, 92 MB, no system
prompt or tools in the bodies).

### One log a session (a DPD1 client; a writer keyed by session)

| variant | swe-full | swe-mask | claude-code | enc MB/s (swe-full) | depth max |
|---|---:|---:|---:|---:|---:|
| **today**: v1, window 16, chains 4,096 | 49.0 | 41.4 | 13.1 | 180 | 261 |
| v1, previous record only, chains 64 | 47.5 | 46.4 | 13.1 | 474 | 63 |
| **v2**, window 16, chains 4,096 | **98.6** | 56.5 | 15.8 | 153 | 261 |
| **v2**, window 16, chains 64 (steps 1+2) | 94.8 | 55.8 | 15.8 | 155 | 63 |
| v2, previous record only, chains 64 | 92.7 | 54.5 | 15.8 | 268 | 63 |
| v2, target hash only (no base hash) | 98.9 | 58.0 | 16.2 | 315 | 63 |
| v2 with no hashes (to size them) | 106.6 | 62.3 | 16.7 | 361 | 63 |
| Fiber's codec (whole previous record, no copies) | 102.8 | 59.6 | 16.5 | 504 | 63 |

- **v2 doubles the ratio on long sessions** (swe-full 49 → 99), +36% where old tool outputs are
  elided, +21% on Claude Code's 4-call sessions.
- **The copies are worth keeping.** With hashes removed to compare like with like, v2 stores 4%
  more than Fiber's codec (106.6 against 102.8): the prefix and suffix copies cost nothing in
  ratio, and DPD1 §6's case for them (no zstd pass over unchanged context on the decode side)
  still holds.
- **The hashes are the remaining gap**: 15% on swe-full (92.7 against 106.6), 6% on Claude Code. Half of it is the
  base hash, which a DPK1 reader does not need (it already checked that body's target hash when
  it rebuilt it). Dropping it is a DPK1 record change (below, deferred).
- **The window still earns its keep with one log a session**: v2 with window 16 beats
  previous-only by 0–6%, at about half the encode speed.

### 64 sessions in one log, in random order (`collect` and `server --record-dir` today)

| variant | swe-full | swe-mask | claude-code | enc MB/s (swe-full) | depth max |
|---|---:|---:|---:|---:|---:|
| **today**: v1, window 16, chains 4,096 | 20.0 | 17.8 | 5.6 | 22 | 1,052 |
| v2, window 16, chains 4,096 | 21.6 | 18.5 | 5.7 | 18 | 1,033 |
| v2, window 16, chains 64 | 20.9 | 17.8 | 5.5 | 19 | 63 |
| v2 / Fiber, previous record only | 10.8 | 10.4 | 4.0 | 100–160 | 63 |
| **v2 keyed by session** (step 3, estimated) | ~93–99 | ~54–57 | ~16 | ~150–270 | 63 |

- **v2 alone does nothing here** (+3–8%): in a random interleave the window rarely holds the
  same session's previous record, so there is nothing for a better reference to find.
- **The keyed row is estimated, not measured**: each session's records form the same chains as
  in the table above, so the deltas are the same bytes; only `back` grows (distances past 127
  take a second varint byte, 8 KB on swe-full). It assumes the writer knows each record's
  session, which is the open part of step 3.
- Every window-16 row here encodes at 16–22 MB/s: the fallback that tries all 16 bases.

## Step 1: DPD1 version 2

SPEC.md §3, as a new version:

```
version = %x02
...
The frame is compressed with B (the whole base) as its raw-content prefix.
```

Everything else in §3 stays: the header layout, the copies, `target_len`, both hashes, the
checks. A receiver of version 2 passes `base` where version 1 passes `base[prefix ..
len(B) - suffix]`.

- **Window.** The frame's window must reach back over the whole base: `len(B) + literal`.
  Keep §3's 2^27 cap; an encoder whose base and literal exceed it writes version 1 (a
  128 MiB request body is rare, and every reader reads both). Raising the cap to 2^30, as Fiber
  did for wasm's 32-bit libzstd, is possible but buys nothing measured.
- **Long-distance matching.** `codec::compress` turns it on for every frame. Fiber turns it on
  only when the prefix is over 1 MiB (level 3 indexes about the last MiB of a prefix without
  it), because it slows small frames. Not measured here; try it, it is likely part of the gap
  between v2-without-hashes (361 MB/s) and Fiber's codec (504 MB/s).
- **Discovery over HTTP.** A version-1 server answers a version-2 delta `unsupported-version`;
  the client sends it again in full and, per §2.5, gives up that base. Without a signal every
  conversation with an old server would pay a round trip. Add a response header next to
  `dpd1-kept`, `dpd1-version: 2`, and send version 2 only to a server that sent it. One line in
  `server.rs`, one field in `client::Client`.
- **DPK1 needs no new file version.** A record holds a DPD1 delta, and the delta carries its own
  version byte: a version-1 file can hold version-2 deltas. An old reader refuses such a record
  with `unsupported-version`, loudly, not as garbage. The writer always writes version 2 (except
  over the window cap).
- **Every implementation.** `src/codec.rs` (encode and decode, one slice each), `go/codec.go`
  (`WithEncoderDictRaw` and `WithDecoderDictRaw` already take any raw reference), `ts/src/index.ts`
  (the decoder's `dictionary:` is already a raw-content prefix), the Python bindings (they wrap
  the crate). Version-1 decoding stays in all four.
- **Tests first.** A property that a v2 delta of a target whose literal repeats an earlier part
  of the base is smaller than the v1 delta (the case this is for); the existing round-trip,
  corrupted-delta and `the_wire_layout_is_the_spec` tests for both versions; the fuzz targets
  over both version bytes. The Kani proof of the header parser is unchanged (same layout).
- **Cost.** Encode is 0.55–0.85× today's speed (153 against 180 MB/s with the window; 268
  against 474 previous-only): zstd now indexes the whole base, not a few bytes. Decode does
  not index its prefix, so it costs about the same.

## Step 2: chains of 64

`log::MAX_DEPTH` from 4,096 to 64. No format change: readers already follow any chain.

- 3–4% of ratio (98.6 → 94.8 on swe-full; 21.6 → 20.9 interleaved).
- `Reader::get` of one record rebuilds at most 64 bodies, not up to 1,052 (measured
  interleaved).
- A test first: a writer given 200 records of one conversation writes a whole record (`back =
  0`) at most every 64.

## Step 3: a base by session

The window picks the base by bytes shared at the edges among the last 16 records. With one log
a session that is the previous record; with 64 sessions in random order it usually is not in
the window at all. Fiber's conclusion holds here too: **no codec rescues a log that mixes
sessions; the base must come from the same session.** For deltapack's writers that means:

- **`server --record-dir`, when the request arrived as a DPD1 delta**: the client named its
  base. Use that body's record as the base. Exact and free: the server already looked it up.
- **OTLP exports (`collect`)**: the trace ids already parsed into the meta's sixth field. The
  base candidates are the latest record of each trace id the new one carries, then the window.
  An export that mixes sessions is the weak case (a batch span processor flushing many
  conversations); `split.rs` can already cut an export by trace, if the numbers say it is worth
  it.
- **Plain requests (`server` without DPD1)**: candidates are the latest record whose body
  starts with the same bytes up to the first message's end (a hash of the system prompt and
  first user message), then the window.

The writer then keeps a map from key to its latest record, bounded by count and bytes as
`store` bounds its bases. The format needs one change in practice, not in its text:

- **`back` may go past 16.** §7 bounds `back` by the file's `window`, a varint in the header.
  The writer declares a large window (say 4,096) and still picks from its keyed candidates.
- **`Reader::scan` keeps bodies by last use, not the last `window`.** `open` already indexes
  every record's `back`, so it knows when each body is last needed. Memory becomes the open
  sessions' latest bodies. An old reader stays correct but holds up to `window` bodies.

This is the step that changes deltapack's own files (20× → an estimated 90×+ on SWE-agent
traffic), and the one with the open question: how often real exports and proxied traffic can
be keyed. Measure it on recorded traffic before building more than the DPD1-named-base case,
which is exact.

## Deferred

- **DPK1 records without the base hash** (+3–7%: 92.7 → 98.9 swe-full, 15.8 → 16.2 Claude
  Code). The reader knows the base by position and already checked its target hash. It is a
  new record layout, so a new file version (and a new sealed version beside it). Bundle it with
  the next change that needs a file version.
- **A cheaper fallback.** Trying all 16 bases when none shares half its bytes is what costs
  16–22 MB/s interleaved. With step 3 it should be rare; cap it at a few bases if not.

## Reproducing

```bash
# the corpora, with aperiodic-io/fiber checked out (pyarrow, fsspec and aiohttp for the first)
python3 fiber/bench/session/fetch_traces.py corpora
git clone --depth 1 https://huggingface.co/datasets/choucsan/mimo-claude-code-traces-1k corpora/mimo
python3 fiber/bench/codecs/fetch_corpora.py corpora none claude-code
```

```bash
cd bench/dpd1-v2 && cargo build --release
```

```bash
for c in swe-full swe-mask claude-code; do for m in single inter; do taskset -c 1 bench/dpd1-v2/target/release/dpbench corpora/$c.bin $m; done; done
```

The variants are the rows of the tables above, in order; `CHECK=1` also decodes every v2 and
prefix record and compares it.
