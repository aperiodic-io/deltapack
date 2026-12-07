# DPD1: request bodies as deltas against the previous request

Versions 1 and 2. Status: stable wire format for Deltapack 0.x; changes need a new version byte.

LLM APIs are called with the whole conversation in every request, so request *k+1* is request *k*
plus a turn. DPD1 lets an HTTP client send it as an edit of a body the server already holds, and
lets the server rebuild the exact bytes before its handler sees them. It needs no session or
connection state: a base is named by its SHA-256, and a client only uses a base the server
confirmed it kept.

The key words MUST, MUST NOT, SHOULD and MAY are used as in RFC 2119.

## 1. Headers

| Header | Direction | Value | Meaning |
|---|---|---|---|
| `dpd1-keep` | request | `?1` | Keep this request's body (after rebuilding, if it is a delta) as a base. |
| `dpd1-kept` | response | lowercase hex SHA-256, 64 characters | The server kept the request's body under this hash. |
| `dpd1-version` | response | `2` | The server accepts version-2 deltas (§3). Sent alongside `dpd1-kept`. |
| `content-encoding: dpd1` | request | | The body is a delta (§3). It MUST be the only content coding. |
| `dpd1-error` | response | a token (§4) | The server refused the delta. It did not pass the request on. |

## 2. Exchange

1. A client sends a request in full with `dpd1-keep: ?1`.
2. A server that implements DPD1 keeps the body and answers with `dpd1-kept: <sha256>` (and
   `dpd1-version: 2` if it implements version 2). A server that does not, ignores the header, and
   the client never sends it a delta. This is how support is discovered.
3. For a later request, the client MAY send a delta against any body whose hash a response named
   in `dpd1-kept`. It SHOULD pick the one that shares the most bytes with the new body. It SHOULD
   send version 2 only to a server that advertised `dpd1-version: 2` (otherwise version 1). It
   SHOULD send the body in full when the delta would not be smaller.
4. The server rebuilds the body and checks its SHA-256 (§3), then hands the handler the rebuilt
   body. It sets `content-length` and removes `content-encoding: dpd1` and `dpd1-keep`. The handler
   cannot tell the request was a delta.
5. If the server refuses a delta (§4), it MUST NOT have passed the request on. The client SHOULD
   send the same request again in full, and MUST NOT use that base again.

A server MAY drop a base at any time (memory budget, TTL, restart). That costs the client one
full-size request, never an error.

## 3. Delta body

```
delta      = "DPD1" version base target prefix suffix target_len frame
version    = %x01 / %x02
base       = 32 bytes, SHA-256 of the base body
target     = 32 bytes, SHA-256 of the rebuilt body
prefix     = varint   ; bytes copied from the start of the base
suffix     = varint   ; bytes copied from the end of the base
target_len = varint   ; length of the rebuilt body
frame      = one Zstandard frame (RFC 8878)
varint     = canonical unsigned LEB128, at most 10 bytes, at most 2^64 - 1
```

With `B` the base, the body is

```
T = B[0 .. prefix] ++ literal ++ B[len(B) - suffix .. len(B)]
```

where `literal` is the content of `frame`, `target_len - prefix - suffix` bytes long.

- In **version 1** (`%x01`), the frame is compressed with `B[prefix .. len(B) - suffix]` (the span of
  the base the literal replaces) as its raw-content prefix (`ZSTD_CCtx_refPrefix`). Content that
  moved or survived inside the edited span is still found.
- In **version 2** (`%x02`), the frame is compressed with `B` (the whole base) as its raw-content
  prefix (`ZSTD_CCtx_refPrefix`). A new turn that repeats something earlier in the conversation (a
  file shown earlier, the tool list, the system prompt) still copies it from `B`.

An encoder SHOULD set the zstd window to cover the reference plus the literal, up to 2^27 bytes,
and SHOULD enable long-distance matching when the reference exceeds 1 MiB. When `len(B) +
len(literal)` exceeds 2^27 bytes, a version-2 encoder writes version 1 instead so the frame fits the
2^27 window cap.

A receiver MUST reject:

- a magic other than `DPD1`, or a version it does not implement (`unsupported-version`);
- a truncated header, a non-canonical or overlong varint, or `prefix + suffix > target_len`
  (`malformed`);
- `target_len` over its size limit, or a delta body over it (`too-large`);
- a base it does not hold under the request's scope (§5) (`unknown-base`);
- `prefix + suffix > len(B)` (`malformed`);
- a frame that does not decode, with that prefix, to exactly `target_len - prefix - suffix` bytes,
  or that needs a window over 2^27 bytes; and a rebuilt body whose SHA-256 is not `target`
  (`corrupt`).

A receiver MUST bound the memory it allocates for a delta by its size limit, before decompressing.

## 4. Errors

| `dpd1-error` | Status | Cause |
|---|---|---|
| `unknown-base` | 409 | The base was never kept, was dropped, or belongs to another scope. |
| `too-large` | 413 | The body, rebuilt or as sent, exceeds the server's limit. |
| `malformed` | 400 | The delta does not parse, or does not fit its base. |
| `unsupported-version` | 400 | The version byte is not one the server implements (1 or 2). |
| `corrupt` | 400 | The frame does not decode, or the rebuilt body does not hash to `target`. |

## 5. Scope and security

- **Scope.** A server MUST keep bases per tenant, and MUST look a base up only under the scope of
  the request that names it. The reference implementation derives the scope from the
  `authorization` and `x-api-key` headers (configurable). This makes a hash a capability only for
  the tenant that sent the body. Without scoping, a hit would confirm to anyone that someone else
  sent a given body.
- **Integrity, not authenticity.** SHA-256 over the rebuilt body guarantees the server forwards
  exactly what the client hashed. It says nothing about who sent it. Run DPD1 over TLS, behind the
  same authentication as the API.
- **Compression side channel.** A delta's size depends on how the new body differs from the base.
  An observer of encrypted traffic who can also inject content into a conversation (a fetched page,
  a tool result) learns more than from a plain request, as with any compression of secrets mixed
  with attacker-chosen data (CRIME, BREACH). Bases never cross scopes, which keeps one tenant's
  content out of another's deltas. Where the residual risk matters, do not enable DPD1 for that
  traffic.
- **Memory.** A server bounds kept bases by a byte budget and a TTL. It also bounds each rebuild by
  its size limit, and the zstd window by 2^27.

## 6. Relation to other standards

DPD1 is `Compression Dictionary Transport` (RFC 9842, `dcz`) turned around: the dictionary is the
client's own previous request, not a response the server served. A provider that offers `dcz` for
request bodies with the previous request as dictionary would make DPD1 unnecessary. The
`prefix`/`suffix` copy saves a zstd pass over the unchanged context, which `dcz` would compress
again on every request.

## 7. DPK1: a log of bodies stored as deltas

A gateway's request log and a trace pipeline's spans re-send the whole prompt on every call, as the
requests themselves do. DPK1 stores such a log as a file of delta bodies (§3), each against one of
the records before it, so a record costs about its new bytes and every one is checked by SHA-256
when it is read.

```
file    = "DPK1" version window record*
version = %x01 / %x03
window  = varint            ; how many of the latest records a record may name as its base
record  = back meta_len meta delta_len delta
back    = varint            ; records back to the base; 0: the base is the empty body
meta    = meta_len bytes    ; stored as is (a time, an id, a method and path)
delta   = delta_len bytes   ; version 1: a DPD1 body (§3); version 3: a compact delta (below)
```

Every record is a delta. One stored whole is a delta against the empty body (`back = 0`).

In **version 3** (`%x03`, and its sealed counterpart **version 4**, `%x04`), each record's `delta`
is a **compact delta** that omits the `"DPD1"` magic and the 32-byte `base` hash (the reader
already knows the base by `back` and already verified that base's `target` SHA-256 when rebuilding
it):

```
compact_delta = version target prefix suffix target_len frame
version       = %x01 / %x02
target        = 32 bytes, SHA-256 of the rebuilt body
prefix        = varint
suffix        = varint
target_len    = varint
frame         = one Zstandard frame (RFC 8878)
```

A reader rebuilds record *i* from the record `back` before it, and so on down to one with `back = 0`.
It MUST reject a file whose magic or version it does not know, and a `back` greater than *i* or
than `window`. For versions 1 and 2, it MUST reject a record whose delta's `base` hash is not that
of the body it rebuilt for the base. For all versions, it MUST reject whatever §3 rejects (rebuilt
with the reader's own size limit), including a rebuilt body whose SHA-256 does not match `target`.
A file that ends inside a record holds the records before it: a writer that stopped mid-write loses
only the record it was writing.

Because `open` indexes every record's `back`, a reader scanning in order only needs to keep a
rebuilt body until the last record that names it as a base, rather than holding the last `window`
bodies unconditionally.

A writer SHOULD bound the chain behind any record, so reading one rebuilds a bounded number of
bodies. The reference writer starts again with a whole record once a chain would rebuild 64 records
or 1 GiB. `meta` is not covered by any hash. Put what must be verified in the body.

Only bodies are stored. `deltapack server --record-dir` and `deltapack collect` store a body decoded
from gzip, deflate, br, zstd and snappy, and write as `meta`, separated by spaces: the time (Unix ms), the method, the path, the
content type (spaces removed) and the encoding the body is still in, `-` for none or absent. Never
a header. For an OTLP/gRPC Export call the body is its one message, decompressed, the path its gRPC
method and the content type `application/grpc`. For an OTLP trace or log export (the path
`/v1/traces`, `/v1/logs` or their gRPC methods) both write a sixth field: the export's 16-byte
trace ids in lowercase hex, comma-separated, each once, in order of first appearance; `-` for none;
`?` when the body is still encoded, is not an export (or is JSON that does not start with its
`{`), or holds more than 64, or a JSON trace id is escaped. In OTLP/JSON a trace id
is read after each `"traceId"` key, so a link's may be listed too: the list names every trace the
record may hold, never fewer. Readers MUST accept five fields. A file that is not sealed (below) holds everything in it in the
clear: protect it as you would the requests, and keep one file per tenant where a tenant's records
must be deletable on their own (deleting one record means rewriting those that delta against it).

### Sealed files (versions 2 and 4)

A sealed file's bodies are readable only with its key: 32 bytes the operator holds, written as 64
hex digits.

```
file    = "DPK1" version window salt key_id record*
version = %x02 / %x04
salt    = 16 bytes          ; random, one per file
key_id  = 8 bytes           ; the first 8 bytes of SHA-256(key): names the key, reveals nothing of it
record  = back meta_len meta delta_len sealed
sealed  = delta_len bytes   ; ChaCha20-Poly1305(file_key, nonce, aad, delta), its 16-byte tag last
```

`file_key` is HKDF-SHA256 with the salt as salt, the key as input key material and
`"DPK1 sealed records"` as info, 32 bytes. Record *i* (counted from 0) is sealed with the 12-byte
nonce `u64le(i) || 0x00000000` and the associated data `u64le(i) || u64le(back) || meta`, so a record
moved to another place, given another base or another meta does not open. `delta` is what a
version-1 record holds (for version 2) or a compact delta (for version 4). A reader MUST check
`key_id` against its key, and MUST reject a record that does not open. `meta` is not sealed: a
sealed file is indexed and listed without its key, and its trace ids (above) are readable, as is
each record's size (`delta_len`). Nothing commits to how many records a file holds: records cut
from its end are not detected (a file cut by a crash is read up to its last whole record, as any
DPK1 file is); a record cut from elsewhere breaks every record after it. A reader given a key MUST
refuse a file that is not sealed, since one written without the key could have replaced a sealed
one. A sealed record's delta is against its base's body as an unsealed record's is, so sealing
costs 16 bytes a record and keeps the ratio.
