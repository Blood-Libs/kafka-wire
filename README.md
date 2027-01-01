# `kafka_wire` — Pure Blood Apache Kafka Binary Wire Protocol Codec

<!-- blood-libs:header:start -->
<p align="left"><a href="https://github.com/Blood-Libs/kafka-wire/actions/workflows/ci.yml"><img src="https://github.com/Blood-Libs/kafka-wire/actions/workflows/ci.yml/badge.svg" alt="CI"></a> <img src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/badges/blood-v0026.svg" alt="Blood v0.0.26"> <img src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/badges/caps-empty.svg" alt="caps: []"> <img src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/badges/unsafe-zero.svg" alt="0 unsafe"> <img src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/badges/wasm-freestanding.svg" alt="wasm32 0 imports"> <img src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/badges/license-mit.svg" alt="MIT"> <a href="https://nerdofertas.com/"><img src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/badges/sponsor-nerd-ofertas.svg" alt="sponsor: Nerd Ofertas"></a></p>

> **Install (`Blood v0.0.26`):** `blood pkg add github:Blood-Libs/kafka-wire@v0.1.0 --name kafka_wire`
> **Docs & Benchmarks:** [blood-libs.github.io/kafka-wire/](https://blood-libs.github.io/kafka-wire/) · **Catalog:** [Blood-Libs Catalog](https://github.com/Blood-Libs/.github/blob/main/CATALOG.md) · **All 340 benchmarks:** [Blood-Libs/benchmarks](https://github.com/Blood-Libs/benchmarks) · **Category:** Web, HTTP & Wire Protocols

| Target | Blood `v0.0.26` | Rust `1.101` | Delta |
|---|---:|---:|---|
| Native x86_64 | 0.234 ms | 0.405 ms | **Blood 1.73× faster** |
| WASM32 `Oz` gz | 42.4 KiB | 650.3 KiB | -93% |
| Native ELF / RSS | 221.3 KiB / 1928 KiB | 487.7 KiB / 2668 KiB | -55% ELF |
| LLVM Tests | 28/28 passed (1.07s) | N/A | `0 failed` |
<!-- blood-libs:header:end -->

Complete, sans-I/O, clean-room implementation of the **Apache Kafka Binary Wire Protocol** in pure
**Blood `v0.0.26`** — covering **Request/Response Headers v0–v2**, **KIP-482 Flexible Versions**
(compact strings/bytes/arrays, unsigned LEB128 varints, strictly-ordered tagged fields), **9 core
versioned Kafka RPC APIs** (both classic and flexible wire encodings), and **KIP-98 RecordBatch v2**
(`magic = 2`) with **Castagnoli CRC32C** verification via `std.hash.crc32c`.

- **Pure & freestanding:** `caps: []`, `0 unsafe`, `0 extern service`, zero external dependencies
  (`std` only), zero disk/network I/O — runs identically on native LLVM, BIR VM, and freestanding
  `wasm32-unknown-unknown` (`0` host imports).
- **Zero-allocation hot paths:** `Reader` (`@derive(Copy)` over `[u8]` using
  `std.bytes.load_{u,i}{16,32,64}_be` with 1-byte/2-byte varint fast paths), `RequestHeaderView`,
  `ResponseHeaderView`, `RecordBatchReader`, `RecordView`, `RecordHeaderIter`, and
  `skip_tagged_fields` perform **0 heap allocations** (proven with `@budget(max_heap_allocs: 0)`
  tests).
- **Single-pass writers:** `Writer` and `RecordBatchEncoder` encode directly into reusable
  `std.bytes.Bytes` buffers, back-patching `batch_length`, `records_count`, TCP frame lengths, and
  `crc32c` in place without intermediate copies.
- **Byte-for-byte wire compatibility:** Verified against the Apache Kafka binary protocol
  specification (`kafka.apache.org/protocol`, KIP-98, KIP-482, KIP-511) and official wire vectors
  from `tychedelia/kafka-protocol-rs` (`0.19.0`).

## Installation

Add `kafka_wire` to your `package.blood`:

```blood
Package {
    name: "my_kafka_client"
    src: "."
    deps: [
        Dep { name: "kafka_wire", git: "https://github.com/Blood-Libs/kafka-wire", tag: "v0.1.0", caps: [] }
    ]
    caps: []
}
```

## Quick Start

### Encode & Decode a Flexible Request Frame (`ApiVersions v3`)

```blood
let hdr: kafka_wire.RequestHeader = kafka_wire.RequestHeader.new(
    kafka_wire.ApiKey.ApiVersions.to_i16(),
    3i16,
    42i32,
    .Some("blood-client"),
)
let req: kafka_wire.ApiVersionsRequest = kafka_wire.ApiVersionsRequest {
    client_software_name: "kafka-wire",
    client_software_version: "0.1.0",
    tagged_fields: [],
}

let w: kafka_wire.Writer = kafka_wire.Writer.with_capacity(128u64)
let frame_pos: u64 = w.begin_frame()
hdr.encode(mut w, kafka_wire.ApiVersionsRequest.header_version(3i16))?
req.encode(mut w, 3i16)?
w.finish_frame(frame_pos)?

let r: kafka_wire.Reader = kafka_wire.Reader.new(w.as_bytes())
let frame: [u8] = r.read_frame()?
let fr: kafka_wire.Reader = kafka_wire.Reader.new(frame)
let dec_hdr: kafka_wire.RequestHeader = kafka_wire.RequestHeader.decode(mut fr, 2i16)?
let dec_req: kafka_wire.ApiVersionsRequest = kafka_wire.ApiVersionsRequest.decode(mut fr, 3i16)?
fr.ensure_empty()?
```

### Build & Zero-Alloc Iterate a CRC32C-Verified `RecordBatch v2`

```blood
let w: kafka_wire.Writer = kafka_wire.Writer.with_capacity(256u64)
let meta: kafka_wire.RecordBatchMeta = kafka_wire.RecordBatchMeta {
    base_offset: 1000i64,
    partition_leader_epoch: 7i32,
    timestamp_type: .CreateTime,
    is_transactional: false,
    is_control_batch: false,
    has_delete_horizon: false,
    base_timestamp: 1_735_600_000_000i64,
    producer_id: 99i64,
    producer_epoch: 1i16,
    base_sequence: 0i32,
}
let rec: kafka_wire.Record = kafka_wire.Record {
    attributes: 0i8,
    timestamp_delta: 0i64,
    offset_delta: 0i32,
    key: .Some(std.bytes.of_str("order-42")),
    value: .Some(std.bytes.of_str("{\"status\":\"paid\"}")),
    headers: [kafka_wire.RecordHeader { key: "trace-id", value: .Some(std.bytes.of_str("abc-123")) }],
}
kafka_wire.RecordBatchEncoder.encode(mut w, meta, [rec])?

let br: kafka_wire.Reader = kafka_wire.Reader.new(w.as_bytes())
let batch: kafka_wire.RecordBatchReader = kafka_wire.RecordBatchReader.decode(mut br)?
let hdr: kafka_wire.RecordBatchHeader = batch.header()
loop {
    let .Some(rv) = batch.next_record()? else { break }
    let abs_offset: i64 = rv.offset(hdr)
    let abs_ts: i64 = rv.timestamp(hdr)
    let hit: kafka_wire.RecordHeaderIter = rv.headers()
    loop {
        let .Some(h) = hit.next()? else { break }
        let _k: [u8] = h.key
    }
}
```

## Module Overview

| File | Responsibility |
|---|---|
| `error.blood` | Zero-alloc `@derive(Copy, Eq, Show)` `KafkaError` & complete `KafkaErrorCode` (`-1`, `0..=136`, retriability) |
| `wire.blood` | `Limits`, `Uuid`, `Span`, `TaggedField`, ZigZag/LEB128 varints, `@derive(Copy)` `Reader`, single-pass `Writer`, TCP framing |
| `headers.blood` | `ApiKey` (`0..=94`), flexible-version lookup, zero-alloc `RequestHeaderView`/`ResponseHeaderView`, owned `RequestHeader` (v0–v2) & `ResponseHeader` (v0–v1) |
| `records.blood` | KIP-98 `RecordBatch v2` (`magic=2`, 61B header, CRC32C via `std.hash.crc32c`), zero-alloc `RecordBatchReader`/`RecordView`/`RecordHeaderIter`, owned `RecordBatch`, single-pass `RecordBatchEncoder` |
| `messages_broker.blood` | `ApiVersions` (v0–v3) and `Metadata` (v0–v12, incl. `topic_id` UUID in v10–v12) |
| `messages_data.blood` | `Produce` (v3–v9) and `Fetch` (v4–v12, incl. tagged fields `diverging_epoch`, `current_leader`, `snapshot_id`) |
| `messages_groups.blood` | `ListOffsets` (v1–v7), `OffsetCommit` (v2–v8), `OffsetFetch` (v1–v8), `FindCoordinator` (v0–v4), `Heartbeat` (v0–v4) |

## Feature Parity vs Apache Kafka Protocol & `kafka-protocol-rs 0.19.0`

| Feature | Status | Notes |
|---|---|---|
| Big-endian primitives (`i8`, `i16`, `i32`, `i64`, `u32`, `f64`, `bool`, `Uuid`) | Full | Zero-copy `std.bytes.load_*_be` |
| `VarInt` (32-bit ZigZag), `VarLong` (64-bit ZigZag), `UnsignedVarInt` (KIP-482) | Full | 1B/2B fast paths + strict overflow guards |
| Classic & Compact (`len + 1`) strings, nullable strings, bytes, arrays | Full | Zero-copy view & owned helpers |
| KIP-482 Tagged Fields (ascending tag-order validation, zero-alloc skip) | Full | Enforced on both decode and encode |
| TCP length-prefixed framing (`INT32` size prefix + `max_frame_size`) | Full | `read_frame`, `begin_frame`/`finish_frame`, `encode_frame` |
| `RequestHeader` (v0–v2, classic `INT16` `client_id` in v2) & `ResponseHeader` (v0–v1) | Full | Includes KIP-511 (`ApiVersionsResponse` always uses header v0) |
| `ApiKey` (`0..=94`) & `KafkaErrorCode` (`-1`, `0..=136`) | Full | Includes `flexible_version`, header version helpers, `is_retriable` |
| `ApiVersions` (Req/Resp v0–v3) | Full | Includes v3 tagged fields 0..3 (`supported_features`, `finalized_features*`, `zk_migration_ready`) |
| `Metadata` (Req/Resp v0–v12) | Full | Includes `brokers`, `cluster_id`, `controller_id`, `topic_id` UUID (v10+), `leader_epoch` (v7+), `offline_replicas` (v5+) |
| `Produce` (Req/Resp v3–v9) | Full | Includes `transactional_id`, raw `records`, `record_errors` & `error_message` (v8–v9) |
| `Fetch` (Req/Resp v4–v12) | Full | Includes `isolation_level`, `session_id`/`epoch`, `forgotten_topics_data`, `aborted_transactions`, `preferred_read_replica` (v11+), v12 tagged fields |
| `ListOffsets` (v1–v7), `OffsetCommit` (v2–v8), `OffsetFetch` (v1–v8), `FindCoordinator` (v0–v4), `Heartbeat` (v0–v4) | Full | Classic & flexible versions (incl. `OffsetFetch v8` batched `groups` and `FindCoordinator v4` batched `coordinators`) |
| `RecordBatch v2` (KIP-98, `magic = 2`, 61-byte header, Castagnoli CRC32C) | Full | Zero-alloc reader/iterator + single-pass auto-CRC encoder |
| RecordBatch compression codecs (`Gzip`, `Snappy`, `Lz4`, `Zstd`) | Detection only | Header codec bits decoded & exposed; payload decompression delegated to caller to keep `caps: []` and zero dependencies |
| Legacy MessageSet v0/v1 (`magic = 0`/`1`) | Out of scope | Only KIP-98 RecordBatch v2 (`magic = 2`) |
| TCP sockets, TLS, SASL network state machines | Out of scope | Pure sans-I/O `caps: []` wire library by design |

## Known Limitations

- **Compressed RecordBatches:** `RecordBatchReader.decode` verifies the Castagnoli CRC32C over the
  entire batch body and exposes `batch.compression()` (`None`, `Gzip`, `Snappy`, `Lz4`, `Zstd`) and
  `batch.raw_records_bytes()`. Calling `next_record()` on a compressed batch returns
  `KafkaError.UnsupportedCompression { codec }`; callers can decompress
  `raw_records_bytes()` with their chosen codec and iterate records directly.
- **API version bounds:** Each message codec validates the exact supported version window listed in
  the table above (returning `KafkaError.UnsupportedVersion` outside that range). Higher KRaft-only
  versions (e.g., `Produce v10–v13`, `Fetch v13–v18`) can be added in future minor releases.
- **No I/O or runtime dependencies:** Socket framing, connection multiplexing, and broker discovery
  state machines belong in a transport layer on top of `kafka_wire`.

## Verification

```sh
blood check
blood lint
blood test --engine vm
```

<!-- blood-libs:benchmarks:start -->
## Benchmarks (Blood `v0.0.26` / pkg `v0.1.0` vs Rust `1.101`)

Measured on Linux x86_64 (AMD Ryzen 9 9950X3D, Ubuntu 24.04 Docker, Clang 18.1.3, LLD/`wasm-ld` 18.1.3, `rustc 1.101.0`, Node.js v22.24.0 V8, `wasm-opt` 108, `gzip -9 -n`) against `bytes` 1.10 + `kafka-protocol` 0.19.0 using identical fixtures, identical FNV-1a 64-bit output checksums (`14125109845434068801`), ABBA interleaving, and `5×` liveness gates. Full harness and all 134 libraries: [`Blood-Libs/benchmarks`](https://github.com/Blood-Libs/benchmarks).

**Workload:** 130-kafka-wire Benchmark Workload (Apache Kafka Binary Wire Protocol + RecordBatch v2 CRC32C)

| Metric | Blood `v0.0.26` (`0 unsafe`) | Rust `1.101` (`lto=fat`) | Comparison |
|---|---:|---:|---|
| **Native x86_64 speed** (median, 15 ABBA) | 0.234 ms/call | 0.405 ms/call | **Blood 1.73× faster** |
| **Native Peak RSS** (`/usr/bin/time -v`) | 1928 KiB | 2668 KiB | -28% |
| **Native ELF binary** (stripped release) | 221.3 KiB | 487.7 KiB | -55% |
| **Release build time** (cold) | 2.4s | 15.0s | 6.3× faster Blood build |
| **WASM32 speed** (Node V8, 0 host imports) | 0.360 ms/call | 0.606 ms/call | **Blood 1.68× faster** |
| **WASM32 `speed` size** (raw / `gzip -9 -n`) | 92.6 KiB / **47.9 KiB** | 854.9 KiB / 654.9 KiB | -93% gzip |
| **WASM32 `size + wasm-opt -Oz`** (raw / gz) | 70.0 KiB / **42.4 KiB** | 813.2 KiB / 650.3 KiB | -93% gzip |
| **Native LLVM test suite** (`--engine native`) | `ok listed=0 picked=28 executed=28 passed=28 failed=0 skipped=0 refused=0` (1.07s) | — | 0 failed, 0 refused |

> **Honest note:** **Blood is 1.73× faster natively** (`0.234 ms` vs `0.405 ms`) and **Blood is 1.68× faster in WASM32** (-93% `Oz` gz), with `0 unsafe`, `caps: []`, -55% native ELF, and -28% Peak RSS.
<!-- blood-libs:benchmarks:end -->

<!-- blood-libs:sponsor:start -->
## Sponsor

<p align="center">
  <a href="https://nerdofertas.com/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/sponsor-strip-dark.svg">
      <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/sponsor-strip-light.svg">
      <img alt="Maintained and sponsored by Nerd Ofertas (nerdofertas.com)" src="https://raw.githubusercontent.com/Blood-Libs/.github/main/assets/sponsor-strip-light.svg" width="100%">
    </picture>
  </a>
</p>

Maintained and sponsored by [Nerd Ofertas](https://nerdofertas.com/).
<!-- blood-libs:sponsor:end -->

## Credits & License

Licensed under the **MIT License** (see [LICENSE](LICENSE) and [NOTICE.md](NOTICE.md)).
Independent clean-room Blood implementation referencing the Apache Kafka Binary Protocol
specification and `tychedelia/kafka-protocol-rs` (`0.19.0`, commit
`1313b160c6ff980d9de2aec77e255d468b3a2309`, dual-licensed `MIT OR Apache-2.0`).
